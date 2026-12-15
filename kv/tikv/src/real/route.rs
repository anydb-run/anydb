//! Region routing, KV call plumbing, response decoding and per-store windows.

use std::{cell::RefCell, rc::Rc, time::Instant};

use anydb_base::{FlowError, TimeoutBudget, precheck, with_budget};
use anydb_kv_proto::{errorpb, kvrpcpb, tikvpb};
use anydb_tuple::encode_memcmp;
use ihash::{HashMap, HashMapExt};
use prost::Message;

use super::{
  RegionGroupLi, RegionKeyLi, RegionKeyMap, RegionMutationLi, TiKvClient,
  batch_route::{DecodedRoute, decode_route},
  clamp_region_end,
  retry_mode::{
    RegionAttemptError, RegionErrorView, RetryTarget, region_attempt_error, run_region_retry_mode,
  },
  route_refresh::{
    RefreshOutcome, RouteDiagEvent, classify_refresh_error, map_flow_error, wait_retry_step,
  },
};
use crate::{
  backend::{Route, push_route_li},
  error::{KvError, KvResult},
  lock::ResolvedLockCache,
  region::RegionMeta,
  retry::RetryClass,
  txn::{MutOp, MutationEntry, ReadMode},
};

/// Region and read timestamp of one KV retry.
#[derive(Debug, Clone, Copy)]
pub(super) struct KvRoute<'a> {
  /// Region serving the request.
  meta: &'a RegionMeta,
  /// Snapshot timestamp of the read; zero for write RPCs.
  pub(super) read_ts: u64,
  /// Read routing mode.
  pub(super) mode: ReadMode,
  /// Whether this is a cleanup request that may run on an almost-full store.
  cleanup: bool,
  /// Whether a split or epoch mismatch exits early so the caller regroups.
  regroup: bool,
  /// Key actually requested, used to resolve the correct sibling after a split.
  retry_key: Option<&'a [u8]>,
}

impl<'a> KvRoute<'a> {
  /// Builds an ordinary, non-cleanup route.
  #[inline]
  pub(super) const fn new(meta: &'a RegionMeta, read_ts: u64, mode: ReadMode) -> Self {
    Self {
      meta,
      read_ts,
      mode,
      cleanup: false,
      regroup: false,
      retry_key: None,
    }
  }

  /// Records the key actually requested by this route.
  #[inline]
  pub(super) const fn at(self, key: &'a [u8]) -> Self {
    Self {
      retry_key: Some(key),
      ..self
    }
  }

  /// Marks the route as a cleanup request.
  #[inline]
  pub(super) const fn cleanup(self) -> Self {
    Self {
      cleanup: true,
      ..self
    }
  }

  /// Exits inner retry on `EpochNotMatch`/`KeyNotInRegion` so multi-key callers regroup.
  #[inline]
  pub(super) const fn regroup(self) -> Self {
    Self {
      regroup: true,
      ..self
    }
  }
}

/// Routing inputs of one context rebuild.
#[derive(Debug, Clone, Copy)]
pub(super) struct ReadRoute {
  /// Read routing mode.
  pub(super) mode: ReadMode,
  /// Transaction source marker.
  pub(super) txn_source: u64,
  /// Snapshot timestamp of the read; zero for write RPCs.
  pub(super) read_ts: u64,
  /// Whether a cleanup request may proceed on an almost-full store.
  pub(super) disk_full_allowed: bool,
  /// Whether this attempt retries an earlier request.
  pub(super) is_retry_request: bool,
}

impl ReadRoute {
  /// Builds the context inputs of an ordinary first attempt.
  #[inline]
  pub(super) const fn read(mode: ReadMode, read_ts: u64) -> Self {
    Self {
      mode,
      txn_source: 0,
      read_ts,
      disk_full_allowed: false,
      is_retry_request: false,
    }
  }
}

impl TiKvClient {
  /// Sends one KV command through the target store's `BatchCmdMux`.
  ///
  /// Falls back to a unary call on the pooled channel when the multiplexed
  /// stream is unavailable, so a mocked or single-endpoint deployment still
  /// works without opening a second socket.
  pub(super) async fn kv_call<Resp, Pick>(
    &self,
    store_id: u64,
    cmd: tikvpb::batch_req::Cmd,
    pick: Pick,
    budget: TimeoutBudget,
  ) -> KvResult<Resp>
  where
    Resp: Message + Default,
    Pick: Fn(tikvpb::batch_resp::Cmd) -> Result<Resp, KvError>,
  {
    self.transport.kv_call(store_id, cmd, pick, budget).await
  }

  /// Sends one KV command with region-error recovery and bounded retries.
  ///
  /// `build` rebuilds the request from a freshly built context on every
  /// attempt, so `resolved_lock_li` / `committed_lock_li` reflect locks the
  /// previous attempt just resolved.
  pub(super) async fn kv_retry<Resp, Build, Pick>(
    &self,
    route: KvRoute<'_>,
    budget: TimeoutBudget,
    mut build: Build,
    pick: Pick,
    lock_cache: &RefCell<ResolvedLockCache>,
  ) -> KvResult<Resp>
  where
    Resp: Message + Default + RegionErrorView,
    Build: FnMut(kvrpcpb::Context) -> tikvpb::batch_req::Cmd,
    Pick: Fn(tikvpb::batch_resp::Cmd) -> Result<Resp, KvError>,
  {
    let pick_ref = &pick;
    let mut attempt_no = 0_u32;
    run_region_retry_mode(
      self.transport.cache(),
      RetryTarget {
        meta: route.meta,
        budget,
        regroup_on_split: route.regroup,
        retry_key: route.retry_key,
        cfg: self.retry_cfg,
      },
      Some(self.abort()),
      |meta_now| {
        let retry = attempt_no != 0;
        attempt_no = attempt_no.saturating_add(1);
        // Budget expiry and `max_execution_duration_ms` must reflect this
        // attempt, not the moment the caller entered the retry loop.
        let now = Instant::now();
        let prepared = match self.context(
          &meta_now,
          budget,
          now,
          ReadRoute {
            mode: route.mode,
            txn_source: 0,
            read_ts: route.read_ts,
            disk_full_allowed: route.cleanup,
            is_retry_request: retry,
          },
          lock_cache,
        ) {
          Ok(ctx) => {
            let store_id = ctx.peer.map_or(meta_now.store_id, |peer| peer.store_id);
            Ok((store_id, build(ctx)))
          }
          Err(error) => Err(error),
        };
        async move {
          let (target_store_id, cmd) = match prepared {
            Ok(pair) => pair,
            Err(error) => return Err(RegionAttemptError::Fatal(error)),
          };
          let idempotent = matches!(
            &cmd,
            tikvpb::batch_req::Cmd::Get(_)
              | tikvpb::batch_req::Cmd::BatchGet(_)
              | tikvpb::batch_req::Cmd::Scan(_)
              | tikvpb::batch_req::Cmd::ScanLock(_)
              | tikvpb::batch_req::Cmd::BufferBatchGet(_)
          );
          let resp = match self.kv_call(target_store_id, cmd, pick_ref, budget).await {
            Ok(resp) => resp,
            Err(error) => return Err(region_attempt_error(idempotent, error)),
          };
          match resp.region_error_ref().cloned() {
            Some(error) => {
              let class = classify_region_error(&error);
              // An undetermined write must reach the caller's
              // `CheckTxnStatus` verification, never be replayed blindly.
              if class == RetryClass::UndeterminedResult {
                return Ok(resp);
              }
              // A follower that is not ready keeps its requested routing mode
              // and surfaces the failure; it is never retried on the same peer
              // or silently downgraded to the leader.
              if class == RetryClass::DataIsNotReady {
                return Err(RegionAttemptError::Fatal(KvError::DataNotReady));
              }
              // A store that is full rejects ordinary writes for good; only a
              // cleanup request may keep going on an almost-full store, so a
              // non-cleanup write fails on the first report instead of burning
              // its whole budget on retries.
              if matches!(class, RetryClass::DiskFull { .. }) && !route.cleanup {
                return Err(RegionAttemptError::Fatal(
                  self.region_error(&meta_now, error),
                ));
              }
              Err(RegionAttemptError::Region(Box::new(error)))
            }
            None => Ok(resp),
          }
        }
      },
      |key, round| {
        let this = self;
        async move {
          let outcome = this.single_flight_refresh_once(&key, round, budget).await?;
          match &outcome {
            RefreshOutcome::Leaderless { region_id, version } => {
              this.emit_route_diag(RouteDiagEvent {
                event: "retry_refresh_leaderless",
                key: Some(&key),
                region_id: *region_id,
                version: *version,
                has_leader: false,
                attempt: round,
              });
            }
            RefreshOutcome::Uncovered => {
              this.emit_route_diag(RouteDiagEvent {
                event: "retry_refresh_uncovered",
                key: Some(&key),
                region_id: 0,
                version: 0,
                has_leader: false,
                attempt: round,
              });
            }
            RefreshOutcome::Ready(_) => {}
          }
          Ok(outcome)
        }
      },
    )
    .await
  }

  /// Groups physical keys by their region under `budget`.
  pub(super) async fn group_by_region_with(
    &self,
    key_li: Vec<Vec<u8>>,
    budget: TimeoutBudget,
  ) -> KvResult<RegionKeyMap> {
    let route_li = self.resolve_batch_with(&key_li, budget).await?;
    let mut out: RegionKeyMap = HashMap::new();
    for (key, meta) in key_li.into_iter().zip(route_li) {
      let meta = meta?;
      out
        .entry(meta.id)
        .or_insert_with(|| (meta, Vec::new()))
        .1
        .push(key);
    }
    Ok(out)
  }

  /// Groups physical keys by region in input first-appearance order under `budget`.
  pub(super) async fn group_by_region_li_with(
    &self,
    key_li: Vec<Vec<u8>>,
    budget: TimeoutBudget,
  ) -> KvResult<RegionKeyLi> {
    let route_li = self.resolve_batch_with(&key_li, budget).await?;
    let mut index_map: HashMap<u64, usize> = HashMap::new();
    let mut out: RegionKeyLi = Vec::new();
    for (key, meta) in key_li.into_iter().zip(route_li) {
      push_region_item(&mut index_map, &mut out, meta?, key);
    }
    Ok(out)
  }

  /// Groups mutations by region in input order reusing already-packed physical keys.
  pub(super) async fn group_mutation_li_with(
    &self,
    mutation_li: &[MutationEntry],
    key_li: &[Vec<u8>],
    budget: TimeoutBudget,
  ) -> KvResult<RegionMutationLi> {
    let route_li = self.resolve_batch_with(key_li, budget).await?;
    let mut index_map: HashMap<u64, usize> = HashMap::new();
    let mut out: RegionMutationLi = Vec::new();
    for ((entry, key), meta) in mutation_li.iter().zip(key_li).zip(route_li) {
      let mutation = kvrpcpb::Mutation {
        op: match entry.op {
          MutOp::Put => kvrpcpb::Op::Put as i32,
          MutOp::Delete => kvrpcpb::Op::Del as i32,
          MutOp::Lock => kvrpcpb::Op::Lock as i32,
          MutOp::SharedLock => kvrpcpb::Op::SharedLock as i32,
        },
        key: key.clone(),
        value: entry.value.clone(),
        assertion: entry.assertion.map_or(0, |assertion| assertion as i32),
      };
      push_region_item(&mut index_map, &mut out, meta?, mutation);
    }
    Ok(out)
  }

  /// Resolves the region holding keys below `upper`.
  pub(super) async fn region_before_async(
    &self,
    upper: &[u8],
    lower: &[u8],
  ) -> KvResult<Option<Rc<RegionMeta>>> {
    self
      .region_before_async_with(upper, lower, TimeoutBudget::empty())
      .await
  }

  /// Resolves the region holding keys below `upper` under `budget`.
  ///
  /// A resident region answers immediately. Otherwise PD resolves the region
  /// containing `upper`; when `upper` is exactly a region start, PD's
  /// predecessor lookup returns the region below it. Both are single RPCs, so
  /// a descending scan over an arbitrarily large keyspace locates its next
  /// region in O(1) instead of the previous bounded backward walk, which
  /// silently returned zero rows once the range spanned more regions than the
  /// warm limit.
  pub(super) async fn region_before_async_with(
    &self,
    upper: &[u8],
    _lower: &[u8],
    budget: TimeoutBudget,
  ) -> KvResult<Option<Rc<RegionMeta>>> {
    if let Some(meta) = self
      .transport
      .cache()
      .borrow()
      .find_before(upper)
      .filter(|meta| meta.has_leader())
    {
      return Ok(Some(meta));
    }
    // An exclusive upper bound outside the keyspace has no containing region
    // here, so the predecessor lookup below is the only valid path for it.
    if upper < self.keyspace.end_key() {
      let covering = self.region_for_async_with(upper, budget).await?;
      // The region containing `upper` also holds every key below it, which is
      // the common case for a cursor inside a region.
      if covering.start_key.as_slice() < upper {
        return Ok(Some(covering));
      }
    }
    if self.retry_cfg.max_attempt == 0 {
      return Err(KvError::Flow(FlowError::RetryExhausted));
    }
    let mut bound = Vec::with_capacity(upper.len() + 16);
    encode_memcmp(upper, &mut bound);
    let pd = self.transport.pd();
    let mut attempt = 0_u32;
    loop {
      precheck(budget, Instant::now(), Some(&self.abort)).map_err(map_flow_error)?;
      let entry_res = with_budget(
        pd.get_prev_region(&bound),
        budget,
        Instant::now(),
        Some(&self.abort),
      )
      .await
      .map_err(map_flow_error)?;
      let entry = match entry_res {
        Ok(Some(entry)) => entry,
        Ok(None) => return Ok(None),
        Err(error) => {
          attempt = attempt.saturating_add(1);
          let class = classify_refresh_error(&error);
          wait_retry_step(self.retry_cfg, class, attempt, budget, &self.abort, error).await?;
          continue;
        }
      };
      match decode_route(entry)? {
        DecodedRoute::Ready(meta) => {
          // A predecessor that stops below `upper` leaves an uncached interval
          // between them; report the miss instead of skipping that interval.
          if !meta.end_key.is_empty() && meta.end_key.as_slice() < upper {
            return Ok(None);
          }
          let _ = self.transport.cache().borrow_mut().insert_route(meta);
          if let Some(found) = self
            .transport
            .cache()
            .borrow()
            .find_before(upper)
            .filter(|found| found.has_leader())
          {
            return Ok(Some(found));
          }
          attempt = attempt.saturating_add(1);
          wait_retry_step(
            self.retry_cfg,
            RetryClass::RegionStale,
            attempt,
            budget,
            &self.abort,
            KvError::RegionError("predecessor did not cover upper bound"),
          )
          .await?;
        }
        DecodedRoute::Leaderless(meta) => {
          attempt = attempt.saturating_add(1);
          self.emit_route_diag(RouteDiagEvent {
            event: "predecessor_leaderless",
            key: Some(upper),
            region_id: meta.id,
            version: meta.epoch.version,
            has_leader: false,
            attempt,
          });
          wait_retry_step(
            self.retry_cfg,
            RetryClass::LeaderChanged,
            attempt,
            budget,
            &self.abort,
            KvError::RegionError("predecessor has no leader"),
          )
          .await?;
        }
      }
    }
  }

  pub(super) fn route(&self, start: &[u8], end: &[u8]) -> Vec<Route> {
    let cache = self.transport.cache().borrow();
    let Some(split_li) = cache.split_range(start, end) else {
      return Vec::new();
    };
    let mut out = Vec::new();
    for (meta, begin, end) in split_li {
      push_route_li(&mut out, &meta, begin, end);
    }
    out
  }

  /// Routes the contiguous resident prefix of `[start, end)`.
  pub(super) fn route_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> Vec<Route> {
    let cache = self.transport.cache().borrow();
    let mut out = Vec::new();
    for (meta, begin, end) in cache.split_range_prefix(start, end, max_region) {
      push_route_li(&mut out, &meta, begin, end);
    }
    out
  }

  /// Routes the contiguous resident suffix of `[lower, upper)` in descending
  /// region order.
  pub(super) fn route_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> Vec<Route> {
    let cache = self.transport.cache().borrow();
    let mut out = Vec::new();
    for (meta, begin, end) in cache.split_range_suffix(lower, upper, max_region) {
      let mark = out.len();
      push_route_li(&mut out, &meta, begin, end);
      // The suffix is consumed from the highest key downward, so each region's
      // bucket pieces must be reversed too.
      out[mark..].reverse();
    }
    out
  }
}

/// Appends one key or mutation into an order-preserving region bucket list.
fn push_region_item<T>(
  index_map: &mut HashMap<u64, usize>,
  out: &mut RegionGroupLi<T>,
  meta: Rc<RegionMeta>,
  item: T,
) {
  if let Some(&pos) = index_map.get(&meta.id)
    && let Some((_, bucket)) = out.get_mut(pos)
  {
    bucket.push(item);
    return;
  }
  let pos = out.len();
  index_map.insert(meta.id, pos);
  out.push((meta, vec![item]));
}

/// Rejects a multiplexed response of the wrong kind.
fn wrong_cmd<T>(_got: &'static str) -> KvResult<T> {
  Err(KvError::RegionError("unexpected batch command response"))
}

/// Extracts a `Get` response.
pub(super) fn pick_get(cmd: tikvpb::batch_resp::Cmd) -> KvResult<kvrpcpb::GetResponse> {
  match cmd {
    tikvpb::batch_resp::Cmd::Get(resp) => Ok(resp),
    _ => wrong_cmd("get"),
  }
}

/// Extracts a `BatchGet` response.
pub(super) fn pick_batch_get(cmd: tikvpb::batch_resp::Cmd) -> KvResult<kvrpcpb::BatchGetResponse> {
  match cmd {
    tikvpb::batch_resp::Cmd::BatchGet(resp) => Ok(resp),
    _ => wrong_cmd("batch get"),
  }
}

/// Extracts a `Scan` response.
pub(super) fn pick_scan(cmd: tikvpb::batch_resp::Cmd) -> KvResult<kvrpcpb::ScanResponse> {
  match cmd {
    tikvpb::batch_resp::Cmd::Scan(resp) => Ok(resp),
    _ => wrong_cmd("scan"),
  }
}

/// Extracts a `ScanLock` response.
pub(super) fn pick_scan_lock(cmd: tikvpb::batch_resp::Cmd) -> KvResult<kvrpcpb::ScanLockResponse> {
  match cmd {
    tikvpb::batch_resp::Cmd::ScanLock(resp) => Ok(resp),
    _ => wrong_cmd("scan lock"),
  }
}

/// Extracts a `Prewrite` response.
pub(super) fn pick_prewrite(cmd: tikvpb::batch_resp::Cmd) -> KvResult<kvrpcpb::PrewriteResponse> {
  match cmd {
    tikvpb::batch_resp::Cmd::Prewrite(resp) => Ok(resp),
    _ => wrong_cmd("prewrite"),
  }
}

/// Extracts a `Commit` response.
pub(super) fn pick_commit(cmd: tikvpb::batch_resp::Cmd) -> KvResult<kvrpcpb::CommitResponse> {
  match cmd {
    tikvpb::batch_resp::Cmd::Commit(resp) => Ok(resp),
    _ => wrong_cmd("commit"),
  }
}

/// Extracts a `BatchRollback` response.
pub(super) fn pick_batch_rollback(
  cmd: tikvpb::batch_resp::Cmd,
) -> KvResult<kvrpcpb::BatchRollbackResponse> {
  match cmd {
    tikvpb::batch_resp::Cmd::BatchRollback(resp) => Ok(resp),
    _ => wrong_cmd("batch rollback"),
  }
}

/// Extracts a `PessimisticLock` response.
pub(super) fn pick_pessimistic_lock(
  cmd: tikvpb::batch_resp::Cmd,
) -> KvResult<kvrpcpb::PessimisticLockResponse> {
  match cmd {
    tikvpb::batch_resp::Cmd::PessimisticLock(resp) => Ok(resp),
    _ => wrong_cmd("pessimistic lock"),
  }
}

/// Extracts a `PessimisticRollback` response.
pub(super) fn pick_pessimistic_rollback(
  cmd: tikvpb::batch_resp::Cmd,
) -> KvResult<kvrpcpb::PessimisticRollbackResponse> {
  match cmd {
    tikvpb::batch_resp::Cmd::PessimisticRollback(resp) => Ok(resp),
    _ => wrong_cmd("pessimistic rollback"),
  }
}

/// Extracts a `TxnHeartBeat` response.
pub(super) fn pick_txn_heartbeat(
  cmd: tikvpb::batch_resp::Cmd,
) -> KvResult<kvrpcpb::TxnHeartBeatResponse> {
  match cmd {
    tikvpb::batch_resp::Cmd::TxnHeartBeat(resp) => Ok(resp),
    _ => wrong_cmd("txn heartbeat"),
  }
}

/// Extracts a `Flush` response.
pub(super) fn pick_flush(cmd: tikvpb::batch_resp::Cmd) -> KvResult<kvrpcpb::FlushResponse> {
  match cmd {
    tikvpb::batch_resp::Cmd::Flush(resp) => Ok(resp),
    _ => wrong_cmd("flush"),
  }
}

/// Extracts a `BufferBatchGet` response.
pub(super) fn pick_buffer_batch_get(
  cmd: tikvpb::batch_resp::Cmd,
) -> KvResult<kvrpcpb::BufferBatchGetResponse> {
  match cmd {
    tikvpb::batch_resp::Cmd::BufferBatchGet(resp) => Ok(resp),
    _ => wrong_cmd("buffer batch get"),
  }
}

/// Extracts a `CheckTxnStatus` response.
pub(super) fn pick_check_txn_status(
  cmd: tikvpb::batch_resp::Cmd,
) -> KvResult<kvrpcpb::CheckTxnStatusResponse> {
  match cmd {
    tikvpb::batch_resp::Cmd::CheckTxnStatus(resp) => Ok(resp),
    _ => wrong_cmd("check txn status"),
  }
}

/// Extracts a `CheckSecondaryLocks` response.
pub(super) fn pick_check_secondary_lock(
  cmd: tikvpb::batch_resp::Cmd,
) -> KvResult<kvrpcpb::CheckSecondaryLocksResponse> {
  match cmd {
    tikvpb::batch_resp::Cmd::CheckSecondaryLocks(resp) => Ok(resp),
    _ => wrong_cmd("check secondary locks"),
  }
}

/// Extracts a `ResolveLock` response.
pub(super) fn pick_resolve_lock(
  cmd: tikvpb::batch_resp::Cmd,
) -> KvResult<kvrpcpb::ResolveLockResponse> {
  match cmd {
    tikvpb::batch_resp::Cmd::ResolveLock(resp) => Ok(resp),
    _ => wrong_cmd("resolve lock"),
  }
}

/// Takes ownership of a routing context and applies the request's metrics label.
///
/// `kv_retry` hands the freshly built context to the request builder, so the
/// label is applied in place instead of cloning the whole context.
pub(super) fn with_source(mut ctx: kvrpcpb::Context, source: Option<&str>) -> kvrpcpb::Context {
  if let Some(source) = source {
    ctx.request_source = source.to_owned();
  }
  ctx
}

/// Classifies one region error into the shared retry matrix.
pub(super) fn classify_region_error(error: &errorpb::Error) -> RetryClass {
  // A protocol incompatibility is decided by the store's build, so replaying
  // the same request can never make progress.
  if error.incompatible_request.is_some() {
    return RetryClass::Fatal;
  }
  if let Some(busy) = error.server_is_busy.as_ref() {
    let wait = if busy.estimated_wait_ms != 0 {
      u64::from(busy.estimated_wait_ms)
    } else {
      busy.backoff_ms
    };
    return RetryClass::ServerIsBusy { backoff_ms: wait };
  }
  if error.max_timestamp_not_synced.is_some() {
    return RetryClass::MaxTimestampNotSynced;
  }
  if error.read_index_not_ready.is_some() {
    return RetryClass::ReadIndexNotReady;
  }
  if error.data_is_not_ready.is_some() {
    return RetryClass::DataIsNotReady;
  }
  if let Some(disk) = error.disk_full.as_ref() {
    return RetryClass::DiskFull {
      allowed_on_almost_full: !disk.store_id_li.is_empty(),
    };
  }
  if error.undetermined_result.is_some() {
    return RetryClass::UndeterminedResult;
  }
  if error.not_leader.is_some() || error.epoch_not_match.is_some() {
    return RetryClass::LeaderChanged;
  }
  RetryClass::RegionStale
}

impl TiKvClient {
  /// Walks the regions covering `[start, end)` without relying on a cache-wide
  /// split, so an un-splittable remainder is still covered region by region.
  pub(super) async fn copr_piece_li(
    &self,
    start: &[u8],
    end: &[u8],
  ) -> KvResult<Vec<(Rc<RegionMeta>, Vec<u8>, Vec<u8>)>> {
    let end_bound = if end.is_empty() {
      self.keyspace.end_key().to_vec()
    } else {
      end.to_vec()
    };
    let mut piece_li = Vec::new();
    let mut cursor = start.to_vec();
    while cursor.as_slice() < end_bound.as_slice() {
      let meta = self.region_for_async(&cursor).await?;
      let piece_end = clamp_region_end(&meta.end_key, &end_bound);
      // A containing region always advances past the cursor; a non-advancing
      // bound is the only termination case, so no walk cap can truncate.
      if piece_end.as_slice() <= cursor.as_slice() {
        break;
      }
      piece_li.push((meta, cursor.clone(), piece_end.clone()));
      cursor = piece_end;
    }
    Ok(piece_li)
  }
}

//! Region routing, KV call plumbing, response decoding and per-store windows.

use std::{rc::Rc, time::Instant};

use anydb_base::TimeoutBudget;
use anydb_flow::RetryClass;
use anydb_kv_proto::{errorpb, kvrpcpb, tikvpb};
use ihash::{HashMap, HashMapExt};
use prost::Message;

use super::{
  REGION_WARM_MAX, RegionKeyMap, RegionMutationMap, TiKvClient, clamp_region_end,
  retry::{
    RegionAttemptError, RegionErrorView, RetryTarget, region_attempt_error, run_region_retry_mode,
  },
};
use crate::{
  backend::Route,
  error::{KvError, KvResult},
  region::RegionMeta,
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
    now: Instant,
    mut build: Build,
    pick: Pick,
  ) -> KvResult<Resp>
  where
    Resp: Message + Default + RegionErrorView,
    Build: FnMut(&kvrpcpb::Context) -> tikvpb::batch_req::Cmd,
    Pick: Fn(tikvpb::batch_resp::Cmd) -> Result<Resp, KvError>,
  {
    let pick_ref = &pick;
    let mut attempt_no = 0_u32;
    run_region_retry_mode(
      self.transport.cache(),
      RetryTarget {
        meta: route.meta,
        budget,
        now,
        regroup_on_split: route.regroup,
        retry_key: route.retry_key,
      },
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
        ) {
          Ok(ctx) => {
            let store_id = ctx.peer.map_or(meta_now.store_id, |peer| peer.store_id);
            Ok((store_id, build(&ctx)))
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
              // A follower that is not ready must fall back to the leader via
              // the caller's read-mode retry, not be retried on the same peer.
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
      |key| {
        let this = self;
        async move { this.refresh_region(&key).await.map(|meta| (*meta).clone()) }
      },
    )
    .await
  }

  /// Groups physical keys by their region.
  pub(super) fn group_by_region(&self, key_li: &[Vec<u8>]) -> KvResult<RegionKeyMap> {
    let cache = self.transport.cache().borrow();
    let mut out: RegionKeyMap = HashMap::new();
    for key in key_li {
      let meta = cache
        .find(key)
        .ok_or(KvError::RegionError("region cache miss"))?;
      out
        .entry(meta.id)
        .or_insert_with(|| (Rc::clone(&meta), Vec::new()))
        .1
        .push(key.clone());
    }
    Ok(out)
  }

  /// Groups mutations by their region, packing each logical key once.
  pub(super) fn group_mutation(
    &self,
    mutation_li: &[MutationEntry],
  ) -> KvResult<RegionMutationMap> {
    let key_li: Vec<Vec<u8>> = mutation_li
      .iter()
      .map(|entry| self.keyspace.pack_key(&entry.key))
      .collect();
    self.group_mutation_packed(mutation_li, &key_li)
  }

  /// Groups mutations by region reusing already-packed physical keys.
  pub(super) fn group_mutation_packed(
    &self,
    mutation_li: &[MutationEntry],
    key_li: &[Vec<u8>],
  ) -> KvResult<RegionMutationMap> {
    let cache = self.transport.cache().borrow();
    let mut out: RegionMutationMap = HashMap::new();
    for (entry, key) in mutation_li.iter().zip(key_li) {
      let meta = cache
        .find(key)
        .ok_or(KvError::RegionError("region cache miss"))?;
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
      out
        .entry(meta.id)
        .or_insert_with(|| (Rc::clone(&meta), Vec::new()))
        .1
        .push(mutation);
    }
    Ok(out)
  }

  /// Resolves the region holding keys below `upper`, walking forward one
  /// region at a time only when the cache does not already know it.
  pub(super) async fn region_before_async(
    &self,
    upper: &[u8],
    lower: &[u8],
  ) -> KvResult<Option<Rc<RegionMeta>>> {
    let mut attempt = 0_u32;
    loop {
      let (found, hole_start) = {
        let cache = self.transport.cache().borrow();
        (
          cache.find_before(upper),
          cache.nearest_before(upper).map(|meta| meta.end_key.clone()),
        )
      };
      if let Some(meta) = found {
        return Ok(Some(meta));
      }
      // The resident coverage stops below `upper`, so `[end_key, upper)` is a
      // cache hole. Refresh from that end: a descending scan that skipped this
      // interval would silently miss every key in it.
      let probe = hole_start
        .filter(|end| !end.is_empty())
        .unwrap_or_else(|| lower.to_vec());
      if probe.as_slice() >= upper || attempt >= REGION_WARM_MAX {
        return Ok(None);
      }
      attempt = attempt.saturating_add(1);
      let meta = self.region_for_async(&probe).await?;
      // A resident region that cannot advance the probe would spin forever;
      // report the interval as uncached instead.
      if !meta.end_key.is_empty() && meta.end_key.as_slice() <= probe.as_slice() {
        return Ok(None);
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
      push_routes(&mut out, &meta, begin, end);
    }
    out
  }

  /// Routes the contiguous resident prefix of `[start, end)`.
  pub(super) fn route_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> Vec<Route> {
    let cache = self.transport.cache().borrow();
    let mut out = Vec::new();
    for (meta, begin, end) in cache.split_range_prefix(start, end, max_region) {
      push_routes(&mut out, &meta, begin, end);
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
      push_routes(&mut out, &meta, begin, end);
      // The suffix is consumed from the highest key downward, so each region's
      // bucket pieces must be reversed too.
      out[mark..].reverse();
    }
    out
  }
}

/// Appends the routes of one region piece, split at its bucket boundaries.
///
/// Large regions are split at their bucket boundaries so each coprocessor task
/// stays small and can be scheduled independently.
fn push_routes(out: &mut Vec<Route>, meta: &RegionMeta, begin: Vec<u8>, end: Vec<u8>) {
  match meta.bucket.as_ref() {
    Some(bucket) if !bucket.key_li.is_empty() => {
      for (start, end) in bucket.sub_range_li(&begin, &end) {
        out.push(Route {
          start,
          end,
          region_id: meta.id,
          store_id: meta.store_id,
        });
      }
    }
    _ => out.push(Route {
      start: begin,
      end,
      region_id: meta.id,
      store_id: meta.store_id,
    }),
  }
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

/// Clones a routing context and applies the request's metrics label.
pub(super) fn with_source(ctx: &kvrpcpb::Context, source: Option<&str>) -> kvrpcpb::Context {
  let mut ctx = ctx.clone();
  if let Some(source) = source {
    ctx.request_source = source.to_owned();
  }
  ctx
}

/// Classifies one region error into the shared retry matrix.
pub(super) fn classify_region_error(error: &errorpb::Error) -> RetryClass {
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

//! Region routing, KV call plumbing, response decoding and per-store windows.

use std::{rc::Rc, time::Instant};

use anydb_base::TimeoutBudget;
use anydb_flow::{RetryBackoff, RetryCfg, RetryClass};
use anydb_grpc::GrpcError;
use anydb_kv_proto::{coprocessor, errorpb, kvrpcpb, path, tikvpb};
use hio::time::sleep;
use ihash::{HashMap, HashMapExt};
use prost::Message;

use super::{
  REGION_WARM_MAX, RegionKeyMap, RegionMutationMap, TiKvClient, clamp_region_end,
  copr::StoreBatchEntry,
  retry::{
    RegionAttemptError, RegionErrorView, RetryTarget, region_attempt_error, run_region_retry_mode,
  },
};
use crate::{
  backend::{CoprReq, Route},
  error::{KvError, KvResult},
  region::RegionMeta,
  transport::is_conn_gone,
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

  /// Retries one coprocessor call across transient region errors.
  ///
  /// `NotLeader` and `EpochNotMatch` update the cache inline, and the retry is
  /// re-routed to the new store without a PD round trip.
  pub(super) async fn retry_copr(
    &self,
    meta: &RegionMeta,
    call: &coprocessor::Request,
    route: ReadRoute,
    budget: TimeoutBudget,
    now: Instant,
  ) -> KvResult<(coprocessor::Response, RegionMeta)> {
    let cfg = RetryCfg::default();
    let backoff = RetryBackoff::new(cfg);
    let request_start = call
      .range_li
      .first()
      .map_or_else(Vec::new, |range| range.start.clone());
    let mut current = meta.clone();
    let mut attempt = 0u32;
    let mut skipped_bucket = false;
    let mut mode = route.mode;
    let _ = now;
    loop {
      // A split may have moved `request_start` out of the region we were
      // routed to. Report the updated metadata so the caller advances its
      // cursor instead of silently dropping the right half of the range.
      if !current.contains(&request_start) {
        return Ok((coprocessor::Response::default(), current));
      }
      let at = Instant::now();
      // Rebuild the routing context from the current metadata so an inline
      // recovery (leader, epoch or bucket change) reaches the retried call.
      let mut request = call.clone();
      // Clamp the range to the current region: a split between attempts can
      // shrink it, and an over-wide range would be rejected by the sibling.
      if let Some(range) = request.range_li.first_mut()
        && !current.end_key.is_empty()
        && (range.end.is_empty() || current.end_key.as_slice() < range.end.as_slice())
      {
        range.end = current.end_key.clone();
      }
      let mut route_cfg = ReadRoute::read(mode, route.read_ts);
      route_cfg.is_retry_request = attempt != 0 || skipped_bucket;
      let mut ctx = self.context(&current, budget, at, route_cfg)?;
      let target_store_id = ctx.peer.map_or(current.store_id, |peer| peer.store_id);
      let conn = self.transport.store_conn(target_store_id).await?;
      // The rebuilt context must keep the caller's metrics label and routing
      // hints; otherwise every retry would fall back to "external" and lose
      // the follower-read / cache hints set by the coprocessor caller.
      carry_copr_route(&mut ctx, call.context.as_ref());
      request.context = Some(ctx);
      let resp: coprocessor::Response = match conn
        .channel
        .unary(path::tikv::COPROCESSOR, &request, budget, at)
        .await
      {
        Ok(resp) => resp,
        Err(error) => {
          if is_conn_gone(&error) {
            self.transport.evict_store(target_store_id);
          }
          let retryable = matches!(
            error,
            GrpcError::Closed | GrpcError::Unavailable | GrpcError::Io(_)
          );
          if retryable && attempt + 1 < cfg.max_attempt {
            attempt = attempt.saturating_add(1);
            if let Some(delay) = backoff.delay(
              RetryClass::TransientIo,
              attempt,
              budget.remaining_dur(Instant::now()),
            ) {
              sleep(delay).await;
              continue;
            }
          }
          return Err(error.into());
        }
      };
      if let Some(error) = resp.region_error.as_ref() {
        let class = Self::classify_region_error(error);
        let mapped = self.region_error(&current, error.clone());
        if class == RetryClass::DataIsNotReady && mode != ReadMode::Leader {
          // A follower that has not applied the read timestamp is retried on
          // the leader instead of backing off.
          mode = ReadMode::Leader;
          continue;
        }
        if !class.is_retryable() {
          return Err(mapped);
        }
        attempt = attempt.saturating_add(1);
        if attempt >= cfg.max_attempt {
          return Err(mapped);
        }
        let Some(delay) = backoff.delay(class, attempt, budget.remaining_dur(Instant::now()))
        else {
          return Err(mapped);
        };
        sleep(delay).await;
        // Resolve by the key actually requested, never by `meta.start_key`: the
        // target key may have moved to the right half of a split region.
        let cached = {
          let cache = self.transport.cache().borrow();
          cache
            .by_id(current.id)
            .filter(|meta| meta.contains(&request_start))
            .or_else(|| cache.find(&request_start))
        };
        current = match cached {
          Some(next) => (*next).clone(),
          None => (*self.region_for_async(&request_start).await?).clone(),
        };
        continue;
      }
      if resp.other_error.contains("Request range exceeds bound") {
        // The bucket boundaries are stale; drop them and retry bucket-less
        // exactly once so a persistent server error cannot spin forever.
        if !skipped_bucket {
          skipped_bucket = true;
          self.transport.cache().borrow_mut().clear_bucket(current.id);
          current.bucket = None;
          continue;
        }
        return Err(KvError::Coprocessor("tikv rejected the request range"));
      }
      return Ok((resp, current));
    }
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
      // Large regions are split at their bucket boundaries so each coprocessor
      // task stays small and can be scheduled independently.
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
    out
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

/// Carries the caller's label and routing hints onto a rebuilt context.
#[doc(hidden)]
pub(crate) fn carry_copr_route(target: &mut kvrpcpb::Context, base: Option<&kvrpcpb::Context>) {
  let Some(base) = base else {
    return;
  };
  target.request_source.clone_from(&base.request_source);
  target.busy_threshold_ms = base.busy_threshold_ms;
  target.not_fill_cache = base.not_fill_cache;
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

  /// Executes one per-store batch request over the store pool with eviction on close.
  ///
  /// Task 0 travels in the main request (`context` + `range_li`) and tasks
  /// `1..N` in `task_li`, matching the TiDB wire shape; an empty main range
  /// would make TiKV acquire a redundant snapshot and run an empty DAG.
  pub(super) async fn exec_one_store_batch(
    &self,
    store_id: u64,
    entry_li: Vec<StoreBatchEntry>,
    req: &CoprReq,
    route: ReadRoute,
  ) -> (u64, Vec<StoreBatchEntry>, KvResult<coprocessor::Response>) {
    let Some((head_meta, head_peer, head_range, _)) = entry_li.first() else {
      return (store_id, entry_li, Ok(coprocessor::Response::default()));
    };
    let task_li: Vec<coprocessor::StoreBatchTask> = entry_li
      .iter()
      .enumerate()
      .skip(1)
      .map(
        |(index, (task_meta, peer, range, _))| coprocessor::StoreBatchTask {
          region_id: task_meta.id,
          region_epoch: Some(task_meta.epoch),
          peer: *peer,
          range_li: vec![range.clone()],
          task_id: u64::try_from(index).unwrap_or(u64::MAX),
        },
      )
      .collect();
    let window = self.window(store_id);
    let at = Instant::now();
    let _permit = match window.acquire_permit(req.budget, at, None).await {
      Ok(permit) => permit,
      Err(err) => return (store_id, entry_li, Err(KvError::from(err))),
    };
    let mut ctx = match self.context(head_meta, req.budget, at, route) {
      Ok(ctx) => ctx,
      Err(err) => return (store_id, entry_li, Err(err)),
    };
    ctx.busy_threshold_ms = req.busy_threshold_ms;
    ctx.not_fill_cache = req.not_fill_cache;
    ctx.request_source = req.request_source.to_string();
    if let Some(peer) = head_peer {
      ctx.peer = Some(*peer);
    }
    let request = coprocessor::Request {
      context: Some(ctx),
      tp: req.req_type,
      data: req.dag_data.clone(),
      range_li: vec![head_range.clone()],
      is_cache_enabled: req.is_cache_enabled,
      cache_if_match_version: req.cache_if_match_version,
      start_ts: req.start_ts,
      schema_ver: 0,
      is_trace_enabled: false,
      paging_size: 0,
      task_li,
      connection_id: 0,
      connection_alias: String::new(),
    };
    let conn = match self.transport.store_conn(store_id).await {
      Ok(conn) => conn,
      Err(err) => return (store_id, entry_li, Err(err)),
    };
    let result = match conn
      .channel
      .unary(path::tikv::COPROCESSOR, &request, req.budget, at)
      .await
    {
      Ok(resp) => Ok(resp),
      Err(error) => {
        if is_conn_gone(&error) {
          self.transport.evict_store(store_id);
        }
        Err(error.into())
      }
    };
    (store_id, entry_li, result)
  }
}

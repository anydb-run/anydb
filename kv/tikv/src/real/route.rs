//! Region routing, KV call plumbing, response decoding and per-store windows.

use core::{
  future::Future,
  pin::Pin,
  task::{Context as TaskContext, Poll},
};
use std::{cell::RefCell, rc::Rc, time::Instant};

use anydb_base::{FlowError, TimeoutBudget, precheck, with_budget};
use anydb_grpc::GrpcError;
use anydb_kv_proto::{errorpb, kvrpcpb, metapb, tikvpb};
use anydb_tuple::encode_memcmp;
use ihash::{HashMap, HashMapExt};
use prost::Message;

use super::{
  RegionGroupLi, RegionKeyLi, RegionKeyMap, RegionMutationLi, TiKvClient,
  batch_route::{DecodedRoute, decode_route},
  clamp_region_end,
  retry_mode::{
    RegionAttemptError, RegionErrorView, RegionRouteMeta, RetryTarget, region_attempt_error,
    run_region_retry_mode,
  },
  route_refresh::{
    RefreshOutcome, RouteDiagEvent, classify_refresh_error, map_flow_error, wait_retry_step,
  },
  support::{run_stale_hedge, select_stale_peer_pair, stale_hedge_delay},
};
use crate::{
  backend::{Route, push_route_li},
  error::{KvError, KvResult},
  lock::ResolvedLockCache,
  region::RegionMeta,
  retry::RetryClass,
  transport::is_conn_gone,
  txn::{MutOp, MutationEntry, ReadMode},
};

mod walk;

/// Region and read timestamp of one KV retry.
#[derive(Clone)]
pub(super) struct KvRoute<'a> {
  /// Region serving the request.
  meta: RegionRouteMeta<'a>,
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
  /// Optional follower/stale hedge threshold in milliseconds (`0` uses default).
  busy_threshold_ms: u32,
  /// Metrics label of the request, applied directly during context assembly.
  request_source: Option<&'a str>,
}

impl<'a> KvRoute<'a> {
  /// Builds an ordinary, non-cleanup route.
  #[inline]
  pub(super) fn new(meta: impl Into<RegionRouteMeta<'a>>, read_ts: u64, mode: ReadMode) -> Self {
    Self {
      meta: meta.into(),
      read_ts,
      mode,
      cleanup: false,
      regroup: false,
      retry_key: None,
      busy_threshold_ms: 0,
      request_source: None,
    }
  }

  /// Records the key actually requested by this route.
  #[inline]
  pub(super) fn at(self, key: &'a [u8]) -> Self {
    Self {
      retry_key: Some(key),
      ..self
    }
  }

  /// Marks the route as a cleanup request.
  #[inline]
  pub(super) fn cleanup(self) -> Self {
    Self {
      cleanup: true,
      ..self
    }
  }

  /// Exits inner retry on `EpochNotMatch`/`KeyNotInRegion` so multi-key callers regroup.
  #[inline]
  pub(super) fn regroup(self) -> Self {
    Self {
      regroup: true,
      ..self
    }
  }

  /// Overrides the stale-read hedge threshold in milliseconds.
  #[inline]
  pub(super) fn busy_threshold_ms(self, busy_threshold_ms: u32) -> Self {
    Self {
      busy_threshold_ms,
      ..self
    }
  }

  /// Sets the metrics label of the request context.
  #[inline]
  pub(super) fn source(self, request_source: Option<&'a str>) -> Self {
    Self {
      request_source,
      ..self
    }
  }
}

/// Routing inputs of one context rebuild.
#[derive(Debug, Clone, Copy)]
pub(super) struct ReadRoute<'a> {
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
  /// Optional resource control group override.
  pub(super) resource_group: Option<&'a str>,
  /// Optional explicit target peer override.
  pub(super) peer: Option<metapb::Peer>,
  /// Metrics label of the request.
  pub(super) request_source: Option<&'a str>,
}

impl<'a> ReadRoute<'a> {
  /// Builds the context inputs of an ordinary first attempt.
  #[inline]
  pub(super) const fn read(mode: ReadMode, read_ts: u64) -> Self {
    Self {
      mode,
      txn_source: 0,
      read_ts,
      disk_full_allowed: false,
      is_retry_request: false,
      resource_group: None,
      peer: None,
      request_source: None,
    }
  }
}

impl TiKvClient {
  /// Sends several KV commands to one store in a single multiplexed batch.
  ///
  /// Every command future is polled on the calling task before yielding, so
  /// the store mux coalesces them into one `BatchCommands` frame while each
  /// command keeps its own response and error.
  pub(super) async fn kv_call_multi<Resp, Pick>(
    &self,
    store_id: u64,
    cmd_li: Vec<tikvpb::batch_req::Cmd>,
    pick: Pick,
    budget: TimeoutBudget,
  ) -> KvResult<Vec<KvResult<Resp>>>
  where
    Resp: Message + Default,
    Pick: Fn(tikvpb::batch_resp::Cmd) -> Result<Resp, KvError> + Copy,
  {
    if cmd_li.is_empty() {
      return Ok(Vec::new());
    }
    let now = Instant::now();
    if let Some(kind) = budget.expired_kind(now) {
      return Err(KvError::Timeout(kind));
    }
    let conn = self.transport.store_conn_within(store_id, budget).await?;
    if !conn.mux.is_usable() {
      let mut out_li = Vec::with_capacity(cmd_li.len());
      for cmd in cmd_li {
        out_li.push(self.kv_call(store_id, cmd, pick, budget).await);
      }
      return Ok(out_li);
    }
    let mux = Rc::clone(&conn.mux);
    let client = self.clone();
    let fut_li = cmd_li.into_iter().map(|cmd| {
      let mux = Rc::clone(&mux);
      let client = client.clone();
      async move {
        let batch = tikvpb::BatchReq { cmd: Some(cmd) };
        match mux.submit(batch, budget, now).await {
          Ok(resp) => match resp.cmd {
            Some(cmd) => pick(cmd),
            None => Err(KvError::RegionError("empty batch command response")),
          },
          Err(GrpcError::Timeout(kind)) => Err(KvError::Timeout(kind)),
          Err(error) => {
            if is_conn_gone(&error) {
              client.transport.evict_store(store_id);
            }
            Err(error.into())
          }
        }
      }
    });
    Ok(JoinAll::new(fut_li).await)
  }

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
  pub(super) fn kv_retry<Resp, Build, Pick>(
    &self,
    route: KvRoute<'_>,
    budget: TimeoutBudget,
    build: Build,
    pick: Pick,
    lock_cache: &RefCell<ResolvedLockCache>,
  ) -> impl Future<Output = KvResult<Resp>>
  where
    Resp: Message + Default + RegionErrorView,
    Build: FnMut(kvrpcpb::Context) -> tikvpb::batch_req::Cmd,
    Pick: Fn(tikvpb::batch_resp::Cmd) -> Result<Resp, KvError>,
  {
    let build_cell = RefCell::new(build);
    self.kv_retry_prepared(
      route,
      budget,
      move |client, meta_now, now, read_route| {
        let ctx = client.context(meta_now, budget, now, read_route, lock_cache)?;
        let store_id = ctx.peer.map_or(meta_now.store_id, |peer| peer.store_id);
        let cmd = (build_cell.borrow_mut())(ctx);
        Ok((store_id, cmd))
      },
      pick,
    )
  }

  /// Sends one point `Get` using the region's cached preencoded leader context.
  pub(super) fn kv_retry_get<Resp, Pick>(
    &self,
    route: KvRoute<'_>,
    budget: TimeoutBudget,
    key: Vec<u8>,
    pick: Pick,
    lock_cache: &RefCell<ResolvedLockCache>,
  ) -> impl Future<Output = KvResult<Resp>>
  where
    Resp: Message + Default + RegionErrorView,
    Pick: Fn(tikvpb::batch_resp::Cmd) -> Result<Resp, KvError>,
  {
    let version = route.read_ts;
    let key_cell = RefCell::new(key);
    self.kv_retry_prepared(
      route,
      budget,
      move |client, meta_now, now, read_route| {
        let (wire, max_execution_duration_ms) =
          client.context_wire(meta_now, budget, now, read_route, lock_cache)?;
        let store_id = read_route
          .peer
          .map_or(meta_now.store_id, |peer| peer.store_id);
        let attempt = kvrpcpb::GetRequest {
          context: None,
          preencoded_context: Some(wire),
          preencoded_max_execution_duration_ms: max_execution_duration_ms,
          key: key_cell.borrow().clone(),
          version,
        };
        Ok((store_id, tikvpb::batch_req::Cmd::Get(attempt)))
      },
      pick,
    )
  }

  async fn kv_retry_prepared<Resp, Make, Pick>(
    &self,
    route: KvRoute<'_>,
    budget: TimeoutBudget,
    make: Make,
    pick: Pick,
  ) -> KvResult<Resp>
  where
    Resp: Message + Default + RegionErrorView,
    Make: FnMut(
      &TiKvClient,
      &RegionMeta,
      Instant,
      ReadRoute<'_>,
    ) -> KvResult<(u64, tikvpb::batch_req::Cmd)>,
    Pick: Fn(tikvpb::batch_resp::Cmd) -> Result<Resp, KvError>,
  {
    let pick_ref = &pick;
    let make_cell = RefCell::new(make);
    let make_ref = &make_cell;
    let mode = route.mode;
    let read_ts = route.read_ts;
    let cleanup = route.cleanup;
    let regroup = route.regroup;
    let retry_key = route.retry_key;
    let busy_threshold_ms = route.busy_threshold_ms;
    let request_source = route.request_source;
    let mut attempt_no = 0_u32;
    run_region_retry_mode(
      self.transport.cache(),
      RetryTarget {
        meta: route.meta,
        budget,
        regroup_on_split: regroup,
        retry_key,
        cfg: self.retry_cfg,
      },
      Some(self.abort()),
      |meta_now: Rc<RegionMeta>| {
        let retry = attempt_no != 0;
        attempt_no = attempt_no.saturating_add(1);
        async move {
          // Budget expiry and `max_execution_duration_ms` must reflect this
          // attempt, not the moment the caller entered the retry loop.
          let now = Instant::now();
          let (primary_peer, backup_peer) = if mode.is_stale() {
            select_stale_peer_pair(
              &self.transport,
              meta_now.as_ref(),
              self.transport.next_peer_cursor(),
            )
          } else {
            (
              meta_now
                .as_ref()
                .select_peer(mode, self.transport.next_peer_cursor())
                .copied(),
              None,
            )
          };
          let read_route = ReadRoute {
            mode,
            txn_source: 0,
            read_ts,
            disk_full_allowed: cleanup,
            is_retry_request: retry,
            resource_group: None,
            peer: primary_peer,
            request_source,
          };
          let (primary_store_id, primary_cmd) = {
            let mut make = make_ref.borrow_mut();
            make(self, meta_now.as_ref(), now, read_route).map_err(RegionAttemptError::Fatal)?
          };
          let idempotent = matches!(
            &primary_cmd,
            tikvpb::batch_req::Cmd::Get(_)
              | tikvpb::batch_req::Cmd::BatchGet(_)
              | tikvpb::batch_req::Cmd::Scan(_)
              | tikvpb::batch_req::Cmd::ScanLock(_)
              | tikvpb::batch_req::Cmd::BufferBatchGet(_)
          );
          let meta_ref = meta_now.as_ref();
          let send_attempt = |target_store_id: u64, cmd: tikvpb::batch_req::Cmd| async move {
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
                if matches!(class, RetryClass::DiskFull { .. }) && !cleanup {
                  return Err(RegionAttemptError::Fatal(
                    self.region_error(meta_ref, error),
                  ));
                }
                Err(RegionAttemptError::Region(Box::new(error)))
              }
              None => Ok(resp),
            }
          };
          if !mode.is_stale() || !idempotent {
            return send_attempt(primary_store_id, primary_cmd).await;
          }
          let make_backup = backup_peer.map(|peer| {
            move || async move {
              let backup_route = ReadRoute {
                is_retry_request: true,
                peer: Some(peer),
                ..read_route
              };
              let (backup_store_id, backup_cmd) = {
                let mut make = make_ref.borrow_mut();
                make(self, meta_ref, Instant::now(), backup_route)
                  .map_err(RegionAttemptError::Fatal)?
              };
              send_attempt(backup_store_id, backup_cmd).await
            }
          });
          run_stale_hedge(
            stale_hedge_delay(busy_threshold_ms),
            budget,
            Some(self.abort()),
            send_attempt(primary_store_id, primary_cmd),
            make_backup,
            is_kv_hedge_fallback,
          )
          .await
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
}

/// Whether a failed `StaleRead` attempt should fall back to a backup replica.
fn is_kv_hedge_fallback(err: &RegionAttemptError) -> bool {
  match err {
    RegionAttemptError::Transient(_) => true,
    RegionAttemptError::Fatal(KvError::DataNotReady) => true,
    RegionAttemptError::Region(error) => matches!(
      classify_region_error(error),
      RetryClass::ServerIsBusy { .. }
        | RetryClass::MaxTimestampNotSynced
        | RetryClass::ReadIndexNotReady
    ),
    RegionAttemptError::Fatal(_) => false,
  }
}

/// Rejects a multiplexed response of the wrong kind.
fn wrong_cmd<T>(_got: &'static str) -> KvResult<T> {
  Err(KvError::RegionError("unexpected batch command response"))
}

/// Slot state for one future driven by [`JoinAll`].
enum JoinSlot<F: Future> {
  Pending(Pin<Box<F>>),
  Ready(Box<F::Output>),
}

/// Polls every future on the calling task before yielding.
///
/// Polling all operands inside one task lets the store mux observe every
/// command of a batch before its flush task sends the frame.
struct JoinAll<F: Future> {
  slot_li: Vec<JoinSlot<F>>,
}

impl<F: Future> JoinAll<F> {
  fn new(fut_li: impl IntoIterator<Item = F>) -> Self {
    let slot_li = fut_li
      .into_iter()
      .map(|fut| JoinSlot::Pending(Box::pin(fut)))
      .collect();
    Self { slot_li }
  }
}

impl<F: Future> Future for JoinAll<F> {
  type Output = Vec<F::Output>;

  fn poll(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    let mut ready = true;
    for slot in &mut this.slot_li {
      let JoinSlot::Pending(fut) = slot else {
        continue;
      };
      match fut.as_mut().poll(cx) {
        Poll::Ready(out) => *slot = JoinSlot::Ready(Box::new(out)),
        Poll::Pending => ready = false,
      }
    }
    if !ready {
      return Poll::Pending;
    }
    // Every slot was observed as `JoinSlot::Ready` above.
    let out_li = this
      .slot_li
      .drain(..)
      .filter_map(|slot| match slot {
        JoinSlot::Ready(out) => Some(*out),
        JoinSlot::Pending(_) => None,
      })
      .collect();
    Poll::Ready(out_li)
  }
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
  if let Some(source) = source
    && ctx.request_source != source
  {
    ctx.request_source.clear();
    ctx.request_source.push_str(source);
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
    budget: TimeoutBudget,
  ) -> KvResult<Vec<(Rc<RegionMeta>, Vec<u8>, Vec<u8>)>> {
    let end_bound = if end.is_empty() {
      self.keyspace.end_key().to_vec()
    } else {
      end.to_vec()
    };
    let mut piece_li = Vec::new();
    let mut cursor = start.to_vec();
    while cursor.as_slice() < end_bound.as_slice() {
      precheck(budget, Instant::now(), Some(self.abort())).map_err(map_flow_error)?;
      let meta = self.region_for_async_with(&cursor, budget).await?;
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

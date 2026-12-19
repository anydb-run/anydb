//! Real TiKV 9 client over the single-core gRPC channel.
//!
//! Region routing, retry policy, read and write paths, and coprocessor
//! scheduling live in sibling modules; this module owns the client state and
//! the shared context, usage and error plumbing.

mod batch_route;
mod copr;
mod copr_retry;
mod destroy;
mod fanout;
mod pessimistic;
mod read;
mod retry;
mod retry_mode;
mod route;
mod route_refresh;
mod scan_byte;
mod scan_lock;
mod store_batch;
mod support;
mod txn_rpc;
mod write;

use core::borrow::Borrow;
use std::{
  cell::{Cell, RefCell},
  rc::Rc,
  time::Instant,
};

use anydb_base::{AdaptiveWindow, FlowError, KeyspaceId, KeyspaceSlot, TimeoutBudget, precheck};
use anydb_grpc::{GrpcChannel, H2Cfg, sched::OLTP_GROUP};
use anydb_kv_proto::{errorpb, kvrpcpb};
use hio::sync::{AbortSource, AbortToken};
use hipstr::LocalHipStr;
use ihash::{HashMap, HashSet, HashSetExt};
pub(super) use support::{copr_wire_range_li, decode_region_bound, empty_copr_batch};

use self::{retry::verify_primary_with, route::ReadRoute, route_refresh::map_flow_error};
use crate::{
  backend::{
    CheckTxnStatusResp, CoprReq, DestroyReq, GetReq, KeyLi, KeyPage, KvClient, KvIdentity, PairLi,
    Route, ScanLockReq, ScanLockResp, ScanReq, ValueLi, boxed_fut,
  },
  cdc::GrpcCdcSource,
  copr::{CoprBatch, CoprCache, CoprCacheCfg},
  error::{KvError, KvResult, LockedKey},
  join::{FanoutCfg, FanoutCtx},
  keyspace::{ContextCfg, DEFAULT_RESOURCE_GROUP, KeyspaceCodec},
  lock::{ResolveCtx, ResolveOutcome, ResolvedLockCache, TxnStatusCache, resolve_with_cache},
  region::{LocalRegionCache, RegionMeta, RegionRecovery, recover_region_error},
  retry::RetryCfg,
  transport::TiKvTransport,
  txn::{TiKvTxn, TxnCfg},
  usage::RpcUsage,
};

thread_local! {
  /// One heartbeat hub per core, created on the first pessimistic lock.
  static HEARTBEAT_HUB: RefCell<Option<Rc<super::txn::TxnHeartbeatHub<TiKvClient>>>> =
    const { RefCell::new(None) };
}

/// Upper bound of regions resolved by one cold-cache warm walk.
pub(super) const REGION_WARM_MAX: u32 = 1024;

/// Upper bound of regrouping rounds after a region split.
pub(super) const REGION_REGROUP_MAX: u32 = 8;
/// Largest number of regions one `BatchGet` keeps in flight at once.
///
/// The bound applies before any local task is spawned, so a multi-key read
/// spread over a very wide range cannot grow the executor queue without limit.
pub(super) const BATCH_GET_REGION_CONCURRENCY: usize = 8;

/// Physical keys grouped by region.
pub(super) type RegionKeyMap = HashMap<u64, (Rc<RegionMeta>, Vec<Vec<u8>>)>;

/// Items grouped by region in input appearance order.
pub(super) type RegionGroupLi<T> = Vec<(Rc<RegionMeta>, Vec<T>)>;

/// Physical keys grouped by region in input appearance order.
pub(super) type RegionKeyLi = RegionGroupLi<Vec<u8>>;

/// Mutations grouped by region in input appearance order.
pub(super) type RegionMutationLi = RegionGroupLi<kvrpcpb::Mutation>;

/// Maps a region split/epoch retry error up to [`REGION_REGROUP_MAX`] rounds.
pub(super) fn step_regroup(error: KvError, regrouped: &mut u32) -> KvResult<()> {
  if matches!(error, KvError::RegionError(_)) && *regrouped < REGION_REGROUP_MAX {
    *regrouped = regrouped.saturating_add(1);
    Ok(())
  } else {
    Err(error)
  }
}

/// Clamps an optional upper bound key to the current region end.
pub(super) fn clamp_region_end(meta_end: &[u8], task_end: &[u8]) -> Vec<u8> {
  if meta_end.is_empty() {
    task_end.to_vec()
  } else if task_end.is_empty() || meta_end < task_end {
    meta_end.to_vec()
  } else {
    task_end.to_vec()
  }
}

/// gRPC-backed TiKV client bound to one core and one keyspace.
#[derive(Clone)]
pub struct TiKvClient {
  transport: TiKvTransport,
  keyspace: KeyspaceCodec,
  slot: Option<KeyspaceSlot>,
  usage: Rc<Cell<RpcUsage>>,
  /// Core-wide transaction status cache shared by every request.
  status_cache: Rc<RefCell<TxnStatusCache>>,
  /// Cooperative cancellation raced against every retry sleep and RPC.
  abort: AbortToken,
  /// Failures observed while releasing locks of a cancelled pessimistic lock.
  lock_cleanup_fail_cnt: Rc<Cell<u64>>,
  /// Retry policy forwarded to every store batch, region retry and coprocessor.
  retry_cfg: RetryCfg,
  /// Concurrency and in-flight byte budget for write/cleanup region fan-out.
  fanout_cfg: FanoutCfg,
  /// Optional sink receiving sanitized route-refresh diagnostic lines.
  route_diag: Option<Rc<RefCell<Vec<String>>>>,
  /// TiKV resource control group attached to every outbound request context.
  resource_group: LocalHipStr<'static>,
  /// Client-side coprocessor response cache, shared by every clone of this view.
  copr_cache: Option<Rc<RefCell<CoprCache>>>,
}

impl TiKvClient {
  /// Default maximum concurrent region tasks per write or cleanup fan-out.
  pub const WRITE_REGION_CONCURRENCY: usize = 8;
  /// Default maximum in-flight key/value payload bytes per write or cleanup fan-out.
  pub const WRITE_INFLIGHT_BYTE_LIMIT: usize = 4 * 1024 * 1024;

  /// Wraps a shared [`TiKvTransport`] for one API v2 `keyspace`.
  pub fn from_transport(transport: TiKvTransport, keyspace: KeyspaceCodec) -> Self {
    let copr_cache_cfg = transport.copr_cache_cfg();
    Self {
      transport,
      keyspace,
      slot: None,
      usage: Rc::new(Cell::new(RpcUsage::default())),
      status_cache: Rc::new(RefCell::new(TxnStatusCache::new())),
      abort: AbortSource::new().token(),
      lock_cleanup_fail_cnt: Rc::new(Cell::new(0)),
      retry_cfg: RetryCfg::default(),
      fanout_cfg: FanoutCfg::new(
        Self::WRITE_REGION_CONCURRENCY,
        Self::WRITE_INFLIGHT_BYTE_LIMIT,
      ),
      route_diag: None,
      resource_group: LocalHipStr::from(DEFAULT_RESOURCE_GROUP),
      copr_cache: copr_cache_cfg
        .is_active()
        .then(|| Rc::new(RefCell::new(CoprCache::new(copr_cache_cfg)))),
    }
  }

  /// Replaces the client-side coprocessor cache configuration of this view.
  #[must_use]
  pub fn with_copr_cache_cfg(mut self, cfg: CoprCacheCfg) -> Self {
    self.copr_cache = cfg
      .is_active()
      .then(|| Rc::new(RefCell::new(CoprCache::new(cfg))));
    self
  }

  /// Whether this client has a usable coprocessor cache.
  #[inline]
  pub fn has_copr_cache(&self) -> bool {
    self
      .copr_cache
      .as_ref()
      .is_some_and(|cache| RefCell::borrow(cache).is_active())
  }

  /// Coprocessor cache configuration active on this client, when enabled.
  #[inline]
  pub fn copr_cache_cfg(&self) -> Option<CoprCacheCfg> {
    self
      .copr_cache
      .as_ref()
      .map(|cache| RefCell::borrow(cache).cfg())
  }

  /// Configures the TiKV resource control group attached to requests from this client.
  ///
  /// Empty or whitespace-only names fall back to [`DEFAULT_RESOURCE_GROUP`].
  #[must_use]
  pub fn with_resource_group(mut self, resource_group: &str) -> Self {
    let trimmed = resource_group.trim();
    self.resource_group = LocalHipStr::from(if trimmed.is_empty() {
      DEFAULT_RESOURCE_GROUP
    } else {
      trimmed
    });
    self
  }

  /// TiKV resource control group name attached to requests from this client.
  #[inline]
  pub fn resource_group(&self) -> &str {
    self.resource_group.as_str()
  }

  /// Attaches a sink capturing sanitized route-refresh diagnostic lines.
  #[doc(hidden)]
  #[must_use]
  pub fn with_route_diag(mut self, diag: Rc<RefCell<Vec<String>>>) -> Self {
    self.route_diag = Some(diag);
    self
  }

  /// Configures the concurrency and in-flight byte bounds of write and cleanup fan-out.
  #[must_use]
  pub fn with_write_fanout(mut self, max_inflight: usize, max_inflight_byte: usize) -> Self {
    self.fanout_cfg = FanoutCfg::new(max_inflight, max_inflight_byte);
    self
  }

  /// Caps spawned tasks per fan-out round (for exercising spawn failure paths).
  #[doc(hidden)]
  #[must_use]
  pub fn with_write_spawn_cap(mut self, max_spawn: usize) -> Self {
    self.fanout_cfg = self.fanout_cfg.with_max_spawn(max_spawn);
    self
  }

  /// Builds the bounded fan-out context for foreground write/cleanup operations.
  #[inline]
  pub(super) fn fanout_ctx(&self) -> FanoutCtx<'_> {
    FanoutCtx {
      cfg: self.fanout_cfg,
      group: OLTP_GROUP,
      abort: Some(&self.abort),
    }
  }

  /// Attaches the cooperative cancellation observed by every retry loop.
  ///
  /// The token is raced against each retry sleep and each in-flight RPC, so a
  /// cancelled statement stops burning its remaining budget.
  #[must_use]
  pub fn with_abort(mut self, abort: Option<AbortToken>) -> Self {
    // A client without an attached statement still needs a token so every
    // retry pause can observe cancellation without a branch of its own.
    self.abort = abort.unwrap_or_else(|| AbortSource::new().token());
    self
  }

  /// Replaces the retry policy inherited from the transport defaults.
  #[must_use]
  pub fn with_retry_cfg(mut self, retry_cfg: RetryCfg) -> Self {
    self.retry_cfg = retry_cfg;
    self
  }

  /// Cancellation token attached to this handle.
  #[inline]
  pub(super) fn abort(&self) -> &AbortToken {
    &self.abort
  }

  /// Counts cancellation cleanups that failed to spawn or complete rollback.
  #[inline]
  pub fn lock_cleanup_fail_cnt(&self) -> u64 {
    self.lock_cleanup_fail_cnt.get()
  }

  /// Records one failed cancellation cleanup so it is never silently dropped.
  #[inline]
  pub(super) fn record_lock_cleanup_fail(&self) {
    self
      .lock_cleanup_fail_cnt
      .set(self.lock_cleanup_fail_cnt.get().saturating_add(1));
  }

  /// Binds this client to one logical keyspace slot.
  #[inline]
  pub fn with_slot(mut self, slot: Option<KeyspaceSlot>) -> Self {
    self.slot = slot;
    self
  }

  /// Logical engine/system slot bound to this client, when registered.
  #[inline]
  pub const fn slot(&self) -> Option<KeyspaceSlot> {
    self.slot
  }

  /// Shared single-core transport backing this client.
  #[inline]
  pub const fn transport(&self) -> &TiKvTransport {
    &self.transport
  }

  /// API v2 keyspace identifier bound to this client.
  #[inline]
  pub const fn keyspace_id(&self) -> KeyspaceId {
    self.keyspace.id()
  }

  /// Billing counters accumulated since the client was created.
  #[inline]
  pub fn usage(&self) -> RpcUsage {
    self.usage.get()
  }

  /// Billing counters since the previous call, resetting them.
  #[inline]
  pub fn take_usage(&self) -> RpcUsage {
    self.usage.take()
  }

  /// Folds one response's execution details into the client counters.
  fn record_usage(&self, request_source: Option<&str>, detail: Option<&kvrpcpb::ExecDetailsV2>) {
    let mut usage = self.usage.get();
    usage.accumulate(request_source, detail);
    self.usage.set(usage);
  }

  /// Folds response details and written payload bytes into the counters.
  fn record_write(&self, request_source: Option<&str>, detail: Option<&kvrpcpb::ExecDetailsV2>) {
    self.record_usage(request_source, detail);
  }

  /// Records value bytes of one write request.
  ///
  /// Background work labelled `internal_*` never contributes to an org bill.
  fn record_write_byte(&self, request_source: Option<&str>, byte_cnt: usize) {
    let mut usage = self.usage.get();
    usage.add_billed_write_byte(request_source, byte_cnt);
    self.usage.set(usage);
  }

  /// Merges a completed batch's usage into the client counters.
  fn add_usage(&self, usage: RpcUsage) {
    if usage.is_zero() {
      return;
    }
    let mut current = self.usage.get();
    current.add(usage);
    self.usage.set(current);
  }

  /// HTTP/2 configuration reused for every lazily opened store channel.
  #[inline]
  pub fn h2_cfg(&self) -> H2Cfg {
    self.transport.h2_cfg()
  }

  /// Primary gRPC channel opened for this client.
  #[inline]
  pub fn grpc_channel(&self) -> Rc<GrpcChannel> {
    self.transport.grpc_channel()
  }

  /// Cluster identifier reported by PD.
  #[inline]
  pub fn cluster_id(&self) -> u64 {
    self.transport.cluster_id()
  }

  /// Starts a transaction bound to this client's keyspace.
  pub async fn begin_txn(&self, cfg: TxnCfg, budget: TimeoutBudget) -> KvResult<TiKvTxn> {
    TiKvTxn::begin(self.clone(), cfg, budget).await
  }

  /// Starts a transaction bound to this client's keyspace at an explicit `start_ts`.
  pub async fn begin_txn_at(
    &self,
    cfg: TxnCfg,
    budget: TimeoutBudget,
    start_ts: u64,
  ) -> KvResult<TiKvTxn> {
    TiKvTxn::begin_at(self.clone(), cfg, budget, start_ts).await
  }

  /// Opens a multiplexed `EventFeedV2` source over this client's shared transport.
  ///
  /// Every engine keyspace (`_sys`, `_pg`, `_mariadb`, `_oracle`, `_valkey`)
  /// reuses the same HTTP/2 channel and PD cluster identity, so subscribing to
  /// five keyspaces costs one connection instead of five.
  pub fn cdc_source(&self) -> GrpcCdcSource {
    GrpcCdcSource::new(self.grpc_channel(), self.cluster_id()).with_kv(self.clone())
  }

  /// Local region cache.
  #[inline]
  pub fn cache(&self) -> &RefCell<LocalRegionCache> {
    self.transport.cache()
  }

  /// Number of regions the mutations touch, or `None` on a cache miss.
  pub fn region_cnt(&self, key_li: &[&[u8]]) -> Option<usize> {
    let cache = self.transport.cache().borrow();
    let mut id_li = HashSet::new();
    for key in key_li {
      let key = self.keyspace.pack_key(key);
      let meta = cache.find(&key)?;
      id_li.insert(meta.id);
    }
    Some(id_li.len().max(1))
  }

  /// Warms every mutation key and reports the number of touched regions.
  ///
  /// 1PC selection must not run against a cold cache, because a miss reports
  /// `None` and would disable the fast path on the first transaction. The warm
  /// walk resolves each key exactly once and reuses the metadata it just
  /// fetched instead of walking the cache a second time.
  pub async fn warm_region_cnt(&self, key_li: &[&[u8]]) -> KvResult<usize> {
    let physical: Vec<_> = key_li
      .iter()
      .map(|key| self.keyspace.pack_key(key))
      .collect();
    let mut id_set = HashSet::new();
    for meta in self.resolve_batch(&physical).await? {
      id_set.insert(meta?.id);
    }
    Ok(id_set.len().max(1))
  }

  /// Resolves the region serving one physical key under the caller's budget.
  pub(super) async fn region_for_async_with(
    &self,
    key: &[u8],
    budget: TimeoutBudget,
  ) -> KvResult<Rc<RegionMeta>> {
    self
      .region_for_async_bounded(key, budget, self.retry_cfg.max_attempt)
      .await
  }

  /// Warms at most `max_region` contiguous regions from `start`.
  ///
  /// A cold cache or a split leaves a hole in a sync [`KvClient::route`]
  /// result, so the coprocessor path resolves the missing regions from PD
  /// before it dispatches. Only one bounded chunk is warmed per call, so a
  /// range spanning more regions than the cache can hold is still routed.
  pub async fn warm_prefix_async(
    &self,
    start: &[u8],
    end: &[u8],
    max_region: usize,
    budget: TimeoutBudget,
  ) -> KvResult<()> {
    let end_key = if end.is_empty() {
      self.keyspace.end_key().to_vec()
    } else {
      end.to_vec()
    };
    let limit = max_region.clamp(1, REGION_WARM_MAX as usize);
    let mut cursor = start.to_vec();
    let mut walked = 0_usize;
    while cursor.as_slice() < end_key.as_slice() && walked < limit {
      precheck(budget, Instant::now(), Some(&self.abort)).map_err(map_flow_error)?;
      let meta = self.region_for_async_with(&cursor, budget).await?;
      let next = if meta.end_key.is_empty() {
        end_key.clone()
      } else {
        meta.end_key.clone()
      };
      if next.as_slice() <= cursor.as_slice() {
        break;
      }
      cursor = next;
      walked = walked.saturating_add(1);
    }
    Ok(())
  }

  /// Warms at most `max_region` contiguous regions ending at `upper`.
  ///
  /// The descending walk resolves each region from its exclusive upper bound,
  /// so the same bounded-chunk contract holds for reverse scans.
  pub async fn warm_suffix_async(
    &self,
    lower: &[u8],
    upper: &[u8],
    max_region: usize,
    budget: TimeoutBudget,
  ) -> KvResult<()> {
    let upper_key = if upper.is_empty() {
      self.keyspace.end_key().to_vec()
    } else {
      upper.to_vec()
    };
    let limit = max_region.clamp(1, REGION_WARM_MAX as usize);
    let mut cursor = upper_key;
    let mut walked = 0_usize;
    while lower < cursor.as_slice() && walked < limit {
      precheck(budget, Instant::now(), Some(&self.abort)).map_err(map_flow_error)?;
      let meta = self
        .region_before_async_with(&cursor, lower, budget)
        .await?;
      let next = if meta.start_key.is_empty() {
        lower.to_vec()
      } else {
        meta.start_key.clone()
      };
      if next.as_slice() >= cursor.as_slice() {
        break;
      }
      cursor = next;
      walked = walked.saturating_add(1);
    }
    Ok(())
  }

  /// Builds one routing context for a region.
  ///
  /// Resolved-lock hints are scoped to the active request: an uncontended read
  /// builds a context with both lists empty and never scans a core-wide cache.
  fn context(
    &self,
    meta: &RegionMeta,
    budget: TimeoutBudget,
    now: Instant,
    route: ReadRoute<'_>,
    lock_cache: &RefCell<ResolvedLockCache>,
  ) -> KvResult<kvrpcpb::Context> {
    let cache = lock_cache.borrow();
    cache.set_read_ts(route.read_ts);
    let resolved_lock_li = cache.bypass_start_li(route.read_ts);
    let committed_lock_li = cache.access_start_li(route.read_ts);
    let resource_group = route
      .resource_group
      .map(str::trim)
      .filter(|name| !name.is_empty())
      .unwrap_or_else(|| self.resource_group());
    let mut ctx = self.keyspace.build_context(ContextCfg {
      cluster_id: self.transport.cluster_id(),
      budget,
      now,
      read_mode: route.mode,
      txn_source: route.txn_source,
      resource_group,
      bucket_version: meta.bucket.as_ref().map_or(0, |bucket| bucket.version),
      disk_full_allowed: route.disk_full_allowed,
      is_retry_request: route.is_retry_request,
      resolved_lock_li,
      committed_lock_li,
      ..ContextCfg::default()
    })?;
    drop(cache);
    ctx.region_id = meta.id;
    ctx.region_epoch = Some(meta.epoch);
    ctx.peer = route.peer.or_else(|| {
      meta
        .select_peer(route.mode, self.transport.next_peer_cursor())
        .copied()
    });
    ctx.term = meta.term;
    Ok(ctx)
  }

  /// Resolves one blocking lock into the active request's cache.
  async fn resolve_locked(
    &self,
    lock_cache: &RefCell<ResolvedLockCache>,
    lock: &LockedKey,
    budget: TimeoutBudget,
    now: Instant,
  ) -> KvResult<ResolveOutcome> {
    let caller_read_ts = lock_cache.borrow().read_ts();
    let ctx = ResolveCtx {
      cache: lock_cache,
      status: &self.status_cache,
      caller_read_ts,
      budget,
      now,
      abort: Some(self.abort()),
    };
    boxed_fut(|| resolve_with_cache(self, &ctx, lock)).await
  }

  /// Verifies an undetermined write through `CheckTxnStatus` on the primary.
  ///
  /// A lost `Prewrite`/`Commit` reply must never be replayed blindly; the
  /// primary status decides whether the transaction is still alive, committed
  /// or rolled back.
  async fn verify_primary(
    &self,
    primary: Vec<u8>,
    lock_ts: u64,
    budget: TimeoutBudget,
    now: Instant,
  ) -> KvResult<CheckTxnStatusResp> {
    verify_primary_with(self, primary, lock_ts, budget, now).await
  }

  /// Returns the adaptive window of one store.
  fn window(&self, store_id: u64) -> Rc<AdaptiveWindow> {
    self.transport.window(store_id)
  }

  /// Converts one key error into the client error space.
  #[doc(hidden)]
  pub fn key_error(error: impl Borrow<kvrpcpb::KeyError>) -> KvError {
    let error = error.borrow();
    if let Some(lock) = error.locked.as_ref() {
      return KvError::KeyLocked(Box::new(LockedKey::from_info(lock)));
    }
    // A structured conflict carries the commit timestamp of the conflicting
    // writer. It wins over the compatible retryable text so the pessimistic
    // path can advance past that commit without a fresh timestamp. Only the
    // pessimistic-retry reason describes a lock attempt this client may retry.
    if let Some(conflict) = error.conflict.as_ref()
      && conflict.reason == kvrpcpb::WriteConflictReason::PessimisticRetry as i32
      && conflict.conflict_commit_ts != 0
    {
      return KvError::WriteConflict {
        conflict_ts: conflict.conflict_commit_ts,
      };
    }
    if !error.retryable.is_empty() {
      return KvError::Conflict;
    }
    if !error.abort.is_empty() {
      return KvError::RegionError("tikv aborted the request");
    }
    if error.deadlock.is_some() {
      return KvError::Deadlock;
    }
    if error.commit_ts_expired.is_some() {
      return KvError::CommitTsExpired;
    }
    if error.txn_not_found.is_some() {
      return KvError::TxnNotFound;
    }
    if error.txn_lock_not_found.is_some() {
      return KvError::TxnLockNotFound;
    }
    if error.primary_mismatch.is_some() {
      return KvError::PrimaryMismatch;
    }
    if error.lock_upgrade_conflict.is_some() {
      return KvError::LockUpgradeConflict;
    }
    if error.shared_lock_lost.is_some() {
      return KvError::SharedLockLost;
    }
    // A failed `NotExist` assertion is a unique constraint violation, not a
    // retryable write conflict: replaying the same write would fail again.
    if error.already_exist.is_some() {
      return KvError::AlreadyExist;
    }
    // A conflict without a usable pessimistic-retry commit timestamp keeps the
    // bounded plain retry instead of guessing from another field.
    if error.conflict.is_some()
      || error.assertion_failed.is_some()
      || error.commit_ts_too_large.is_some()
    {
      return KvError::Conflict;
    }
    KvError::RegionError("key error from tikv")
  }

  /// Recovers the routing cache inline and maps a region error.
  ///
  /// `NotLeader` and `EpochNotMatch` update the cache without a PD round trip;
  /// only an error without recovery data evicts the stale entry.
  fn region_error(&self, meta: &RegionMeta, error: impl Borrow<errorpb::Error>) -> KvError {
    let error = error.borrow();
    // A protocol rejection is terminal: following the leader or refreshing the
    // region cache cannot make a store accept a version it does not implement.
    if let Some(incompatible) = error.incompatible_request.as_ref() {
      return KvError::incompatible(incompatible);
    }
    let recovery = match recover_region_error(&mut self.transport.cache().borrow_mut(), meta, error)
    {
      Ok(recovery) => recovery,
      Err(error) => return error,
    };
    match recovery {
      RegionRecovery::DataNotReady => KvError::DataNotReady,
      // Overload rejection keeps the route intact and is not a topology
      // failure, so outer regroup loops must not replay it as a stale region.
      RegionRecovery::Overloaded => KvError::Flow(FlowError::RetryExhausted),
      RegionRecovery::LeaderChanged => KvError::RegionError("region leader changed"),
      RegionRecovery::EpochChanged => KvError::RegionError("region epoch changed"),
      RegionRecovery::BucketChanged => KvError::RegionError("region bucket version changed"),
      RegionRecovery::Invalidated | RegionRecovery::Unrecovered => {
        KvError::RegionError("tikv region error")
      }
    }
  }
}

impl KvIdentity for TiKvClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    &self.keyspace
  }

  fn cluster_id(&self) -> u64 {
    self.transport.cluster_id()
  }
}

impl KvClient for TiKvClient {
  async fn tso(&self) -> KvResult<u64> {
    self.transport.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<ValueLi> {
    TiKvClient::get(self, req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<PairLi> {
    TiKvClient::scan(self, req).await
  }

  async fn scan_multi(&self, req_li: Vec<ScanReq>) -> KvResult<Vec<PairLi>> {
    TiKvClient::scan_multi(self, req_li).await
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<PairLi> {
    TiKvClient::scan_reverse(self, req).await
  }

  async fn scan_key(&self, req: ScanReq) -> KvResult<KeyLi> {
    TiKvClient::scan_key(self, req).await
  }

  async fn scan_key_reverse(&self, req: ScanReq) -> KvResult<KeyLi> {
    TiKvClient::scan_key_reverse(self, req).await
  }

  async fn scan_key_byte(&self, req: ScanReq, byte_max: usize) -> KvResult<KeyPage> {
    TiKvClient::scan_key_byte(self, req, byte_max).await
  }

  async fn scan_byte(&self, req: ScanReq, byte_max: usize) -> KvResult<PairLi> {
    TiKvClient::scan_byte(self, req, byte_max).await
  }

  async fn scan_lock(&self, req: ScanLockReq) -> KvResult<ScanLockResp> {
    self.scan_lock_impl(req).await
  }

  async fn get_store_safe_ts(
    &self,
    store_id: u64,
    start: &[u8],
    end: &[u8],
    budget: TimeoutBudget,
    now: Instant,
  ) -> KvResult<u64> {
    TiKvClient::get_store_safe_ts(self, store_id, start, end, budget, now).await
  }

  async fn coprocessor(&self, req: CoprReq) -> KvResult<CoprBatch> {
    TiKvClient::coprocessor(self, req).await
  }

  async fn destroy_range(&self, req: DestroyReq) -> KvResult<()> {
    self.destroy_range_impl(req).await
  }

  fn route(&self, start: &[u8], end: &[u8]) -> Vec<Route> {
    TiKvClient::route(self, start, end)
  }

  fn route_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> Vec<Route> {
    TiKvClient::route_prefix(self, start, end, max_region)
  }

  fn route_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> Vec<Route> {
    TiKvClient::route_suffix(self, lower, upper, max_region)
  }

  async fn warm_prefix(
    &self,
    start: &[u8],
    end: &[u8],
    max_region: usize,
    budget: TimeoutBudget,
  ) -> KvResult<()> {
    self.warm_prefix_async(start, end, max_region, budget).await
  }

  async fn warm_suffix(
    &self,
    lower: &[u8],
    upper: &[u8],
    max_region: usize,
    budget: TimeoutBudget,
  ) -> KvResult<()> {
    self
      .warm_suffix_async(lower, upper, max_region, budget)
      .await
  }

  fn region_cnt(&self, key_li: &[&[u8]]) -> Option<usize> {
    TiKvClient::region_cnt(self, key_li)
  }

  async fn warm_region_cnt(&self, key_li: &[&[u8]]) -> KvResult<usize> {
    TiKvClient::warm_region_cnt(self, key_li).await
  }

  fn window(&self, store_id: u64) -> Rc<AdaptiveWindow> {
    self.transport.window(store_id)
  }

  fn copr_cache_enabled(&self) -> bool {
    self.has_copr_cache()
  }

  fn heartbeat_hub(&self) -> Option<Rc<super::txn::TxnHeartbeatHub<Self>>> {
    Some(HEARTBEAT_HUB.with(|cell| {
      let mut slot = cell.borrow_mut();
      slot
        .get_or_insert_with(|| super::txn::TxnHeartbeatHub::spawn(self.clone()))
        .clone()
    }))
  }
}

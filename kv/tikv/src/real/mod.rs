//! Real TiKV 9 client over the single-core gRPC channel.
//!
//! Region routing, retry policy, read and write paths, and coprocessor
//! scheduling live in sibling modules; this module owns the client state and
//! the shared context, usage and error plumbing.

mod batch_route;
mod context;
mod copr;
mod copr_cache_mesh;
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

use std::{
  cell::{Cell, RefCell},
  rc::Rc,
  time::Instant,
};

use anydb_base::{AdaptiveWindow, KeyspaceId, KeyspaceSlot, TimeoutBudget, precheck, with_budget};
use anydb_grpc::{GrpcChannel, H2Cfg, sched::OLTP_GROUP};
use anydb_kv_proto::{coprocessor, kvrpcpb};
use hio::sync::{AbortSource, AbortToken};
use anydb_tuple::encode_memcmp;
use hipstr::LocalHipStr;
use ihash::{HashMap, HashSet, HashSetExt};
pub(super) use support::{copr_wire_range_li, decode_region_bound, empty_copr_batch};

use self::{
  copr_cache_mesh::{CoprCacheHandle, build_copr_cache_mesh, clear_sharded_cache, current_sharded_cache},
  route_refresh::map_flow_error,
};
use crate::{
  backend::{
    CoprReq, DestroyReq, GetReq, KeyLi, KeyPage, KvClient, KvIdentity, PairLi, Route, ScanLockReq,
    ScanLockResp, ScanReq, ValueLi,
  },
  cdc::GrpcCdcSource,
  copr::{CoprBatch, CoprCache, CoprCacheCfg, CoprCacheProbe, CoprCacheStat},
  error::{KvError, KvResult},
  join::{FanoutCfg, FanoutCtx},
  keyspace::{DEFAULT_RESOURCE_GROUP, KeyspaceCodec},
  lock::TxnStatusCache,
  region::{LocalRegionCache, RegionMeta},
  retry::RetryCfg,
  transport::TiKvTransport,
  txn::{TiKvTxn, TxnCfg},
  usage::{RpcUsage, is_internal},
};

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
  copr_cache: Option<CoprCacheHandle>,
}

impl TiKvClient {
  /// Default maximum concurrent region tasks per write or cleanup fan-out.
  pub const WRITE_REGION_CONCURRENCY: usize = 8;
  /// Default maximum in-flight key/value payload bytes per write or cleanup fan-out.
  pub const WRITE_INFLIGHT_BYTE_LIMIT: usize = 4 * 1024 * 1024;

  /// Builds one installer closure per SQL worker core for the lock-free sharded coprocessor cache.
  ///
  /// Calling the returned closure inside each worker core's `hio` runtime installs
  /// its `!Send` shard (`total_budget / worker_cnt`) and starts the local `Mux`
  /// service task for remote SPSC ring lookups and fills.
  pub fn build_copr_cache_mesh(
    cfg: CoprCacheCfg,
    worker_cnt: usize,
  ) -> KvResult<Vec<impl FnOnce() + Send + 'static>> {
    build_copr_cache_mesh(cfg, worker_cnt)
  }

  /// Stops and removes the sharded coprocessor cache installed on the calling core.
  pub fn clear_copr_cache_shard() {
    clear_sharded_cache();
  }

  /// Wraps a shared [`TiKvTransport`] for one API v2 `keyspace`.
  pub fn from_transport(transport: TiKvTransport, keyspace: KeyspaceCodec) -> Self {
    let copr_cache_cfg = transport.copr_cache_cfg();
    let copr_cache = copr_cache_cfg.is_active().then(|| {
      match current_sharded_cache(copr_cache_cfg) {
        Some(sharded) => CoprCacheHandle::Sharded(sharded),
        None => CoprCacheHandle::Local(Rc::new(RefCell::new(CoprCache::new(copr_cache_cfg)))),
      }
    });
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
      copr_cache,
    }
  }

  /// Builds a clean client view for background heartbeats with a fresh
  /// uncancelled [`AbortToken`], matching `keyspace`, and no coprocessor cache.
  pub(crate) fn from_transport_clean(
    transport: TiKvTransport,
    keyspace: KeyspaceCodec,
    slot: Option<KeyspaceSlot>,
  ) -> Self {
    Self {
      transport,
      keyspace,
      slot,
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
      copr_cache: None,
    }
  }

  /// Replaces the client-side coprocessor cache configuration of this view.
  #[must_use]
  pub fn with_copr_cache_cfg(mut self, cfg: CoprCacheCfg) -> Self {
    self.copr_cache = cfg
      .is_active()
      .then(|| CoprCacheHandle::Local(Rc::new(RefCell::new(CoprCache::new(cfg)))));
    self
  }

  /// Whether this client has a usable coprocessor cache.
  #[inline]
  pub fn has_copr_cache(&self) -> bool {
    self.copr_cache.as_ref().is_some_and(CoprCacheHandle::is_active)
  }

  /// Coprocessor cache configuration active on this client, when enabled.
  #[inline]
  pub fn copr_cache_cfg(&self) -> Option<CoprCacheCfg> {
    self.copr_cache.as_ref().map(CoprCacheHandle::cfg)
  }

  /// Per-shard coprocessor cache configuration active on this core, when enabled.
  #[inline]
  pub fn copr_cache_shard_cfg(&self) -> Option<CoprCacheCfg> {
    self.copr_cache.as_ref().map(CoprCacheHandle::shard_cfg)
  }

  /// Cumulative coprocessor cache counters observed on this client's shard handle.
  #[inline]
  pub fn copr_cache_stat(&self) -> CoprCacheStat {
    self
      .copr_cache
      .as_ref()
      .map_or_else(CoprCacheStat::default, CoprCacheHandle::stat)
  }

  /// Number of coprocessor cache entries resident on this core's local shard.
  #[inline]
  pub fn copr_cache_local_len(&self) -> usize {
    self
      .copr_cache
      .as_ref()
      .map_or(0, CoprCacheHandle::local_len)
  }

  /// Prepares one coprocessor cache probe (test hook for multi-core shard tests).
  #[doc(hidden)]
  pub async fn probe_copr_cache(
    &self,
    req: &mut coprocessor::Request,
    region_id: u64,
  ) -> CoprCacheProbe {
    self.prepare_copr_cache_async(req, region_id).await
  }

  /// Finishes one coprocessor cache probe (test hook for multi-core shard tests).
  #[doc(hidden)]
  pub async fn complete_copr_cache(
    &self,
    probe: &CoprCacheProbe,
    region_id: u64,
    resp: &mut coprocessor::Response,
  ) -> KvResult<CoprCacheStat> {
    self.finish_copr_cache_async(probe, region_id, resp).await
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

  /// Billing read rows accumulated by this client since creation.
  #[inline]
  pub fn read_row_cnt(&self) -> u64 {
    self.usage.get().read_row_cnt
  }

  /// Billing read rows since the previous call, preserving other counters.
  #[inline]
  pub fn take_read_row_cnt(&self) -> u64 {
    let mut usage = self.usage.get();
    let rows = usage.read_row_cnt;
    if rows != 0 {
      usage.read_row_cnt = 0;
      self.usage.set(usage);
    }
    rows
  }

  /// Adds read rows not represented by `ExecDetailsV2`, such as scan pair
  /// fallbacks or coprocessor cache hits, to this client's response accumulator.
  pub(crate) fn record_extra_read_rows(
    &self,
    request_source: Option<&str>,
    detail: Option<&kvrpcpb::ExecDetailsV2>,
    cache_keys_read: u64,
    fallback_rows: u64,
  ) {
    if is_internal(request_source) {
      return;
    }
    let has_scan_detail = detail.is_some_and(|detail| detail.scan_detail_v2.is_some());
    let rows = if has_scan_detail {
      cache_keys_read
    } else {
      fallback_rows.saturating_add(cache_keys_read)
    };
    if rows == 0 {
      return;
    }
    let mut usage = self.usage.get();
    usage.add_read_rows(rows);
    self.usage.set(usage);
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
    if key_li.is_empty() {
      return Some(0);
    }
    let cache = self.transport.cache().borrow();
    if let [key] = key_li {
      let key = self.keyspace.pack_key(key);
      cache.find(&key)?;
      return Some(1);
    }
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
    if start >= end_key.as_slice() {
      return Ok(());
    }
    precheck(budget, Instant::now(), Some(&self.abort)).map_err(map_flow_error)?;
    let (mce_start, mce_end) = self.keyspace.mce_bound();
    let range_start = if start.is_empty() {
      mce_start.clone()
    } else {
      let mut bound = Vec::with_capacity(start.len() + 16);
      encode_memcmp(start, &mut bound);
      if bound.as_slice() < mce_start.as_slice() {
        mce_start
      } else {
        bound
      }
    };
    let range_end = if end.is_empty() {
      mce_end
    } else {
      let mut bound = Vec::with_capacity(end_key.len() + 16);
      encode_memcmp(&end_key, &mut bound);
      bound
    };
    if range_start.as_slice() >= range_end.as_slice() {
      return Ok(());
    }
    let pd = self.transport.pd();
    let limit_i32 = i32::try_from(limit).unwrap_or(i32::MAX);
    let request = pd.scan_region(&range_start, &range_end, limit_i32);
    let mut entry_li = with_budget(request, budget, Instant::now(), Some(&self.abort)).await.map_err(map_flow_error)??;
    if entry_li.is_empty() {
      return Err(KvError::RegionError("region refresh did not cover the key"));
    }
    entry_li.truncate(limit);
    let _ = self.apply_refresh_entries(start, entry_li, 0)?;
    if self.find_ready_cached(start).is_some() {
      Ok(())
    } else {
      Err(KvError::RegionError("region refresh did not cover the key"))
    }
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
    Some(self.transport.heartbeat_hub(&self.keyspace, self.slot))
  }
}

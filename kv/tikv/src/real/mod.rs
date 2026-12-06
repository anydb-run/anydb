//! Real TiKV 9 client over the single-core gRPC channel.
//!
//! Region routing, retry policy, read and write paths, and coprocessor
//! scheduling live in sibling modules; this module owns the client state and
//! the shared context, usage and error plumbing.

mod copr;
mod read;
mod retry;
mod route;
mod write;

use core::borrow::Borrow;
use std::{
  cell::{Cell, RefCell},
  rc::Rc,
  time::Instant,
};

use anydb_base::{KeyspaceId, KeyspaceSlot, TimeoutBudget};
use anydb_flow::{AdaptiveWindow, RetryClass};
use anydb_grpc::{GrpcChannel, H2Cfg};
use anydb_kv_proto::{errorpb, kvrpcpb, metapb, path};
use anydb_tuple::{decode_memcmp, encode_memcmp};
use ihash::{HashMap, HashSet, HashSetExt};

use self::{
  retry::verify_primary_with,
  route::{ReadRoute, classify_region_error},
};
use crate::{
  backend::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, CoprReq, DestroyReq, FlushReq, GetReq, HeartbeatReq, KvClient,
    KvIdentity, PairLi, PessimisticReq, PessimisticResp, PrewriteReq, PrewriteResp, ResolveLockReq,
    RollbackReq, Route, ScanReq, ValueLi,
  },
  cdc::GrpcCdcSource,
  copr::CoprBatch,
  error::{KvError, KvResult, LockedKey},
  keyspace::{ContextCfg, KeyspaceCodec, MIN_PHYSICAL_TABLE_ID},
  lock::{ResolveOutcome, resolve_with_cache},
  pd::{PdClient, TsoBatcher},
  region::{
    BucketMeta, LocalRegionCache, PREFETCH_REGION_CNT, RegionMeta, RegionRecovery,
    recover_region_error,
  },
  transport::{TiKvTransport, is_conn_gone},
  txn::{MutationEntry, ReadMode, TiKvTxn, TxnCfg},
  usage::RpcUsage,
};

/// Upper bound of regions resolved by one cold-cache warm walk.
pub(super) const REGION_WARM_MAX: u32 = 1024;

/// Upper bound of regrouping rounds after a region split.
pub(super) const REGION_REGROUP_MAX: u32 = 8;

/// Transaction protocol version advertised when a TiKV 9 feature needs it.
///
/// TiKV 9 reads this field from `kvrpcpb::Context` (proto tag 39) and rejects
/// shared locks and other new-protocol mutations from clients that do not
/// advertise at least this baseline.
pub const TXN_PROTOCOL_VERSION: u32 = 1;

/// Physical keys grouped by region.
pub(super) type RegionKeyMap = HashMap<u64, (Rc<RegionMeta>, Vec<Vec<u8>>)>;

/// Mutations grouped by region.
pub(super) type RegionMutationMap = HashMap<u64, (Rc<RegionMeta>, Vec<kvrpcpb::Mutation>)>;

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
}

impl TiKvClient {
  /// Wraps one connected channel.
  pub fn new(channel: GrpcChannel, keyspace: KeyspaceCodec, cluster_id: u64) -> Self {
    Self::from_transport(TiKvTransport::new(channel, cluster_id), keyspace)
  }

  /// Wraps a shared [`TiKvTransport`] for one API v2 `keyspace`.
  pub fn from_transport(transport: TiKvTransport, keyspace: KeyspaceCodec) -> Self {
    Self {
      transport,
      keyspace,
      slot: None,
      usage: Rc::new(Cell::new(RpcUsage::default())),
    }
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
  /// Background work labelled `internal_*` never contributes to a tenant bill.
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

  /// Connects to one TiKV store.
  pub async fn connect(
    addr: &str,
    keyspace: KeyspaceCodec,
    cluster_id: u64,
    cfg: H2Cfg,
  ) -> KvResult<Self> {
    let transport = TiKvTransport::connect(addr, cluster_id, cfg).await?;
    Ok(Self::from_transport(transport, keyspace))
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

  /// Installs the PD TSO batcher owned by the same core.
  pub fn with_tso_batcher(self, batcher: TsoBatcher<Rc<PdClient>>) -> Self {
    let transport = self.transport.with_tso_batcher(batcher);
    Self { transport, ..self }
  }

  /// Installs the PD client used to refresh region metadata on a cache miss.
  pub fn with_pd(self, pd: Rc<PdClient>) -> Self {
    let transport = self.transport.with_pd(pd);
    Self { transport, ..self }
  }

  /// Installs the live store list used by range destruction.
  pub fn with_store_li(self, store_li: Vec<metapb::Store>) -> Self {
    let transport = self.transport.with_store_li(store_li);
    Self { transport, ..self }
  }

  /// Local region cache.
  #[inline]
  pub fn cache(&self) -> &RefCell<LocalRegionCache> {
    self.transport.cache()
  }

  /// Number of regions the mutations touch.
  pub fn region_cnt(&self, mutation_li: &[MutationEntry]) -> usize {
    let cache = self.transport.cache().borrow();
    let mut id_li = HashSet::new();
    for entry in mutation_li {
      let key = self.keyspace.pack_key(&entry.key);
      match cache.find(&key) {
        Some(meta) => {
          id_li.insert(meta.id);
        }
        None => return usize::MAX,
      }
    }
    id_li.len().max(1)
  }

  /// Warms every mutation key and reports the number of touched regions.
  ///
  /// 1PC selection must not run against a cold cache, because a miss reports
  /// `usize::MAX` and would disable the fast path on the first transaction.
  /// The warm walk resolves each key exactly once and reuses the metadata it
  /// just fetched instead of walking the cache a second time.
  pub async fn warm_region_cnt(&self, mutation_li: &[MutationEntry]) -> KvResult<usize> {
    let mut id_set = HashSet::new();
    for entry in mutation_li {
      let key = self.keyspace.pack_key(&entry.key);
      let meta = self.region_for_async(&key).await?;
      id_set.insert(meta.id);
    }
    Ok(id_set.len().max(1))
  }

  /// Resolves the region serving one physical key, refreshing from PD on a miss.
  async fn region_for_async(&self, key: &[u8]) -> KvResult<Rc<RegionMeta>> {
    if let Some(meta) = self.transport.cache().borrow().find(key) {
      return Ok(meta);
    }
    if let Some(receiver) = self.transport.flight().wait(key) {
      return match receiver.await {
        Ok(Ok(meta)) => Ok(meta),
        _ => Err(KvError::RegionError("region refresh failed")),
      };
    }
    let mut guard = FlightGuard {
      transport: self.transport.clone(),
      key: key.to_vec(),
      armed: true,
    };
    let result = self.refresh_region(key).await;
    guard.armed = false;
    let payload = match &result {
      Ok(meta) => Ok(Rc::clone(meta)),
      Err(_) => Err("region refresh failed"),
    };
    self.transport.flight().complete(key, payload);
    result
  }

  /// Fetches up to [`PREFETCH_REGION_CNT`] adjacent regions from PD.
  async fn refresh_region(&self, key: &[u8]) -> KvResult<Rc<RegionMeta>> {
    let pd = self
      .transport
      .pd()
      .ok_or(KvError::RegionError("region cache miss without PD"))?;
    let (mce_start, mce_end) = self.keyspace.mce_bound();
    let mut key_bound = Vec::with_capacity(key.len() + 16);
    encode_memcmp(key, &mut key_bound);
    let mut scan_start = if key_bound.as_slice() < mce_start.as_slice() {
      mce_start.clone()
    } else {
      key_bound
    };
    if scan_start.as_slice() >= mce_end.as_slice() {
      scan_start = mce_start.clone();
    }
    let region_li = pd
      .scan_region(&scan_start, &mce_end, PREFETCH_REGION_CNT)
      .await?;
    let mut insert_li = Vec::with_capacity(region_li.len());
    for entry in region_li {
      let Some(region) = entry.region else {
        continue;
      };
      let mut meta = RegionMeta::from_pd(&region, entry.leader.as_ref());
      meta.start_key = decode_region_bound(&region.start_key)?;
      meta.end_key = decode_region_bound(&region.end_key)?;
      meta.bucket = entry.bucket.as_ref().map(BucketMeta::from_pd);
      insert_li.push(meta);
    }
    self.transport.cache().borrow_mut().insert_li(insert_li);
    self
      .transport
      .cache()
      .borrow()
      .find(key)
      .ok_or(KvError::RegionError("region refresh did not cover the key"))
  }

  /// Ensures every physical key has resident routing metadata.
  async fn warm_key_li(&self, key_li: &[Vec<u8>]) -> KvResult<()> {
    for key in key_li {
      self.region_for_async(key).await?;
    }
    Ok(())
  }

  /// Warms every region covering `[start, end)`.
  ///
  /// A cold cache or a split leaves a hole in a sync [`KvClient::route`]
  /// result, so the coprocessor path resolves the missing regions from PD
  /// before it dispatches. The walk follows each resident region's end key and
  /// stops at the requested bound or the walk guard.
  pub async fn warm_range_async(&self, start: &[u8], end: &[u8]) -> KvResult<()> {
    let end_key = if end.is_empty() {
      self.keyspace.end_key().to_vec()
    } else {
      end.to_vec()
    };
    let mut cursor = start.to_vec();
    let mut walked = 0_u32;
    while cursor.as_slice() < end_key.as_slice() {
      self.region_for_async(&cursor).await?;
      let Some(meta) = self.transport.cache().borrow().find(&cursor) else {
        break;
      };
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
      if walked >= REGION_WARM_MAX {
        break;
      }
    }
    Ok(())
  }

  /// Builds one routing context for a region.
  fn context(
    &self,
    meta: &RegionMeta,
    budget: TimeoutBudget,
    now: Instant,
    route: ReadRoute,
  ) -> KvResult<kvrpcpb::Context> {
    let (resolved_lock_li, committed_lock_li) = {
      let cache = self.transport.resolved_cache().borrow();
      (
        cache.bypass_start_li(route.read_ts),
        cache.access_start_li(route.read_ts),
      )
    };
    let mut ctx = self.keyspace.build_context(ContextCfg {
      cluster_id: self.transport.cluster_id(),
      budget,
      now,
      read_mode: route.mode,
      txn_source: route.txn_source,
      resource_group: "default",
      bucket_version: meta.bucket.as_ref().map_or(0, |bucket| bucket.version),
      disk_full_allowed: route.disk_full_allowed,
      is_retry_request: route.is_retry_request,
      resolved_lock_li: &resolved_lock_li,
      committed_lock_li: &committed_lock_li,
      ..ContextCfg::default()
    })?;
    ctx.region_id = meta.id;
    ctx.region_epoch = Some(meta.epoch);
    ctx.peer = meta
      .select_peer(route.mode, self.transport.next_peer_cursor())
      .copied();
    ctx.term = meta.term;
    Ok(ctx)
  }

  /// Resolves one blocking lock and caches the outcome for the next retry.
  async fn resolve_locked(
    &self,
    lock: &LockedKey,
    budget: TimeoutBudget,
    now: Instant,
  ) -> KvResult<ResolveOutcome> {
    resolve_with_cache(self, self.transport.resolved_cache(), lock, budget, now).await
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
    if error.conflict.is_some()
      || error.already_exist.is_some()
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
    match recover_region_error(&mut self.transport.cache().borrow_mut(), meta, error) {
      RegionRecovery::DataNotReady => KvError::DataNotReady,
      RegionRecovery::LeaderChanged => KvError::RegionError("region leader changed"),
      RegionRecovery::EpochChanged => KvError::RegionError("region epoch changed"),
      RegionRecovery::BucketChanged => KvError::RegionError("region bucket version changed"),
      RegionRecovery::Invalidated | RegionRecovery::Unrecovered => {
        KvError::RegionError("tikv region error")
      }
    }
  }

  /// Classifies one region error into the shared retry matrix.
  fn classify_region_error(error: &errorpb::Error) -> RetryClass {
    classify_region_error(error)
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
    match self.transport.tso_batcher() {
      Some(batcher) => batcher.tso().await,
      None => Err(KvError::RegionError("tikv client has no PD tso batcher")),
    }
  }

  async fn get(&self, req: GetReq) -> KvResult<ValueLi> {
    TiKvClient::get(self, req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<PairLi> {
    TiKvClient::scan(self, req).await
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<PairLi> {
    TiKvClient::scan_reverse(self, req).await
  }

  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    TiKvClient::prewrite(self, req).await
  }

  async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
    TiKvClient::commit(self, req).await
  }

  async fn rollback(&self, req: RollbackReq) -> KvResult<()> {
    TiKvClient::rollback(self, req).await
  }

  async fn pessimistic_lock(&self, req: PessimisticReq) -> KvResult<PessimisticResp> {
    TiKvClient::pessimistic_lock(self, req).await
  }

  async fn pessimistic_rollback(&self, req: RollbackReq) -> KvResult<()> {
    TiKvClient::pessimistic_rollback(self, req).await
  }

  async fn check_secondary_lock(&self, req: CheckSecondaryReq) -> KvResult<CheckSecondaryResp> {
    TiKvClient::check_secondary_lock(self, req).await
  }

  async fn check_txn_status(&self, req: CheckTxnStatusReq) -> KvResult<CheckTxnStatusResp> {
    TiKvClient::check_txn_status(self, req).await
  }

  async fn resolve_lock(&self, req: ResolveLockReq) -> KvResult<()> {
    TiKvClient::resolve_lock(self, req).await
  }

  async fn heartbeat(&self, req: HeartbeatReq) -> KvResult<u64> {
    TiKvClient::heartbeat(self, req).await
  }

  async fn flush(&self, req: FlushReq) -> KvResult<()> {
    TiKvClient::flush(self, req).await
  }

  async fn buffer_get(&self, req: BufferGetReq) -> KvResult<ValueLi> {
    TiKvClient::buffer_get(self, req).await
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
    self
      .keyspace
      .validate_unsafe_destroy_range(req.start(), req.end(), MIN_PHYSICAL_TABLE_ID)?;
    let store_li = match self.transport.pd() {
      Some(pd) => pd.get_all_store().await?,
      None => self.transport.store_li_snapshot(),
    };
    if store_li.is_empty() {
      return Err(KvError::RegionError("no live store addresses for destroy"));
    }
    let cluster_id = self.transport.cluster_id();
    for store in store_li {
      if store.state != metapb::StoreState::Up as i32 {
        continue;
      }
      let conn = self.transport.store_conn(store.id).await?;
      let channel = conn.channel.as_ref();
      let ctx = self.keyspace.build_context(ContextCfg {
        cluster_id,
        budget: req.budget(),
        now: req.now(),
        read_mode: ReadMode::Leader,
        txn_source: 0,
        resource_group: "default",
        not_fill_cache: true,
        ..ContextCfg::default()
      })?;
      let call = kvrpcpb::UnsafeDestroyRangeRequest {
        context: Some(ctx),
        start_key: req.start().to_vec(),
        end_key: req.end().to_vec(),
      };
      let resp: kvrpcpb::UnsafeDestroyRangeResponse = match channel
        .unary(
          path::tikv::UNSAFE_DESTROY_RANGE,
          &call,
          req.budget(),
          req.now(),
        )
        .await
      {
        Ok(resp) => resp,
        Err(error) => {
          if is_conn_gone(&error) {
            self.transport.evict_store(store.id);
          }
          return Err(error.into());
        }
      };
      if resp.region_error.is_some() {
        return Err(KvError::RegionError("destroy range region error"));
      }
      if !resp.error.is_empty() {
        return Err(KvError::RegionError("destroy range rejected by store"));
      }
    }
    Ok(())
  }

  async fn warm_range(&self, start: &[u8], end: &[u8]) -> KvResult<()> {
    self.warm_range_async(start, end).await
  }

  fn route(&self, start: &[u8], end: &[u8]) -> Vec<Route> {
    TiKvClient::route(self, start, end)
  }

  fn region_cnt(&self, route_li: &[MutationEntry]) -> usize {
    TiKvClient::region_cnt(self, route_li)
  }

  async fn warm_region_cnt(&self, route_li: &[MutationEntry]) -> KvResult<usize> {
    TiKvClient::warm_region_cnt(self, route_li).await
  }

  fn window(&self, store_id: u64) -> Rc<AdaptiveWindow> {
    self.transport.window(store_id)
  }
}

/// Completes a pending single-flight key if the leader future is cancelled.
struct FlightGuard {
  transport: TiKvTransport,
  key: Vec<u8>,
  armed: bool,
}

impl Drop for FlightGuard {
  fn drop(&mut self) {
    if self.armed {
      self
        .transport
        .flight()
        .complete(&self.key, Err("region refresh cancelled"));
    }
  }
}

/// Decodes one PD region bound, requiring a whole memcmp-encoded key.
///
/// An empty bound is the unbounded end of the last region. Anything else must
/// be one complete memcmp group: a partial or plain key would silently shift
/// the routing cache onto the wrong interval.
fn decode_region_bound(raw: &[u8]) -> KvResult<Vec<u8>> {
  if raw.is_empty() {
    return Ok(Vec::new());
  }
  let (decoded, consumed) =
    decode_memcmp(raw).map_err(|_| KvError::RegionError("malformed region bound key"))?;
  if consumed != raw.len() {
    return Err(KvError::RegionError("trailing bytes in region bound key"));
  }
  Ok(decoded)
}

/// Builds the empty accumulator of one coprocessor dispatch.
fn empty_copr_batch(req: &CoprReq) -> CoprBatch {
  CoprBatch {
    row_li: Vec::new(),
    raw_li: Vec::new(),
    region_cnt: req.task_li.len(),
    is_cache_hit: false,
    cache_last_version: 0,
    paging_size: req.paging_size,
    slow_score: 1,
    rtt_us: 0,
    usage: RpcUsage::default(),
    next_range: None,
  }
}

/// Merges one store result into the accumulator.
fn merge_copr_batch(out: &mut CoprBatch, batch: CoprBatch) {
  out.row_li.extend(batch.row_li);
  out.raw_li.extend(batch.raw_li);
  out.is_cache_hit |= batch.is_cache_hit;
  out.cache_last_version = out.cache_last_version.max(batch.cache_last_version);
  out.slow_score = out.slow_score.max(batch.slow_score);
  out.rtt_us = out.rtt_us.max(batch.rtt_us);
  out.usage.add(batch.usage);
  if batch.next_range.is_some() {
    out.next_range = batch.next_range;
  }
}

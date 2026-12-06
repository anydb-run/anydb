//! Real TiKV 9 client over the single-core gRPC channel.

use core::{borrow::Borrow, future::Future};
use std::{
  cell::{Cell, RefCell},
  rc::Rc,
  time::Instant,
};

use anydb_base::{KeyspaceId, KeyspaceSlot, TimeoutBudget};
use anydb_flow::{
  AdaptiveWindow, FlowError, RetryBackoff, RetryCfg, RetryClass, RetryFailure, run_with_retry,
};
use anydb_grpc::{GrpcChannel, GrpcError, H2Cfg, sched::OLTP_GROUP};
use anydb_kv_proto::{coprocessor, errorpb, kvrpcpb, metapb, path, tikvpb};
use anydb_tuple::{decode_memcmp, encode_memcmp};
use hio::{time::sleep, try_spawn_local_in};
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};
use prost::Message;

use crate::{
  backend::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, CoprReq, CoprTask, DestroyReq, FlushReq, ForceLockResult, GetReq,
    HeartbeatReq, KvClient, KvIdentity, PairLi, PessimisticReq, PessimisticResp, PrewriteReq,
    PrewriteResp, ResolveLockReq, RollbackReq, Route, ScanReq, ValueLi,
  },
  cdc::GrpcCdcSource,
  copr::{CoprBatch, MAX_PAGING_SIZE, PagingRamp, REQ_TYPE_ANALYZE, decode_select},
  error::{KvError, KvResult, LockedKey},
  keyspace::{ContextCfg, KeyspaceCodec, MIN_PHYSICAL_TABLE_ID},
  lock::{ResolveOutcome, resolve_with_cache},
  pd::{PdClient, TsoBatcher},
  region::{
    BucketMeta, LocalRegionCache, PREFETCH_REGION_CNT, RegionMeta, RegionRecovery,
    recover_region_error,
  },
  sched::copr_class,
  transport::{TiKvTransport, is_conn_gone},
  txn::{MutOp, MutationEntry, ReadMode, TiKvTxn, TxnCfg},
  usage::RpcUsage,
};

/// Upper bound of regions resolved by one cold-cache warm walk.
const REGION_WARM_MAX: u32 = 1024;

/// Upper bound of regrouping rounds after a region split.
const REGION_REGROUP_MAX: u32 = 8;

/// Transaction protocol version advertised when a TiKV 9 feature needs it.
///
/// TiKV 9 reads this field from `kvrpcpb::Context` (proto tag 39) and rejects
/// shared locks and other new-protocol mutations from clients that do not
/// advertise at least this baseline.
pub const TXN_PROTOCOL_VERSION: u32 = 1;

/// Protocol version one prewrite must advertise for its mutation set.
///
/// Only TiKV 9 shared-lock mutations require the new-protocol handshake; an
/// ordinary put/delete/lock prewrite keeps the field at zero.
pub(crate) fn prewrite_protocol_version(mutation_li: &[MutationEntry]) -> u32 {
  if mutation_li
    .iter()
    .any(|entry| entry.op == MutOp::SharedLock)
  {
    TXN_PROTOCOL_VERSION
  } else {
    0
  }
}

/// Physical keys grouped by region.
type RegionKeyMap = HashMap<u64, (Rc<RegionMeta>, Vec<Vec<u8>>)>;

/// Mutations grouped by region.
type RegionMutationMap = HashMap<u64, (Rc<RegionMeta>, Vec<kvrpcpb::Mutation>)>;

/// One concurrent region read of a multi-region `BatchGet`.
#[derive(Clone)]
struct BatchGetTask {
  /// Region serving the keys.
  meta: Rc<RegionMeta>,
  /// Physical keys of the region.
  key_li: Vec<Vec<u8>>,
  /// Snapshot timestamp.
  ts: u64,
  /// Read routing mode.
  mode: ReadMode,
  /// Remaining statement budget.
  budget: TimeoutBudget,
  /// Monotonic reading of the budget.
  now: Instant,
  /// Metrics label of the request source.
  request_source: Option<LocalHipStr<'static>>,
}

/// Maps a region split/epoch retry error up to [`REGION_REGROUP_MAX`] rounds.
fn step_regroup(error: KvError, regrouped: &mut u32) -> KvResult<()> {
  if matches!(error, KvError::RegionError(_)) && *regrouped < REGION_REGROUP_MAX {
    *regrouped = regrouped.saturating_add(1);
    Ok(())
  } else {
    Err(error)
  }
}

/// Clamps an optional upper bound key to the current region end.
fn clamp_region_end(meta_end: &[u8], task_end: &[u8]) -> Vec<u8> {
  if meta_end.is_empty() {
    task_end.to_vec()
  } else if task_end.is_empty() || meta_end < task_end {
    meta_end.to_vec()
  } else {
    task_end.to_vec()
  }
}

type StoreBatchEntry = (Rc<RegionMeta>, Option<metapb::Peer>, coprocessor::KeyRange);
type StoreBatchMap = HashMap<u64, Vec<StoreBatchEntry>>;

/// Inputs defining how `run_region_retry_mode` bounds and routes retries.
struct RetryTarget<'a> {
  meta: &'a RegionMeta,
  budget: TimeoutBudget,
  now: Instant,
  regroup_on_split: bool,
  /// Key actually requested; a split retry must resolve by this key rather than
  /// by the stale region start key.
  retry_key: Option<&'a [u8]>,
}

/// Shared inputs of one per-region prewrite.
struct PrewriteShared {
  /// Per-key pessimistic action overrides.
  action_map: HashMap<Vec<u8>, i32>,
  /// Per-key `for_update_ts` constraints.
  constraint_map: HashMap<Vec<u8>, u64>,
  /// Physical async-commit secondary keys.
  secondary_li: Vec<Vec<u8>>,
  /// Physical primary key.
  primary: Vec<u8>,
  /// Default pessimistic action.
  default_action: i32,
  /// Whether any mutation carries a value assertion.
  has_assertion: bool,
  /// Transaction protocol version advertised by this prewrite.
  txn_protocol_version: u32,
  /// Caller request.
  req: PrewriteReq,
}

/// Outcome of one per-region prewrite.
enum PrewriteRegionOutcome {
  /// The region accepted the prewrite.
  Done {
    /// Minimum commit timestamp reported by the region.
    min_commit_ts: u64,
    /// One-phase commit timestamp, or zero.
    one_pc_commit_ts: u64,
  },
  /// The transaction already committed at this timestamp.
  AlreadyCommitted(u64),
}

/// Routing inputs of one context rebuild.
#[derive(Debug, Clone, Copy)]
struct ReadRoute {
  /// Read routing mode.
  mode: ReadMode,
  /// Transaction source marker.
  txn_source: u64,
  /// Snapshot timestamp of the read; zero for write RPCs.
  read_ts: u64,
  /// Whether a cleanup request may proceed on an almost-full store.
  disk_full_allowed: bool,
  /// Whether this attempt retries an earlier request.
  is_retry_request: bool,
}

impl ReadRoute {
  /// Builds the context inputs of an ordinary first attempt.
  #[inline]
  const fn read(mode: ReadMode, read_ts: u64) -> Self {
    Self {
      mode,
      txn_source: 0,
      read_ts,
      disk_full_allowed: false,
      is_retry_request: false,
    }
  }
}

/// Region and read timestamp of one KV retry.
#[derive(Debug, Clone, Copy)]
struct KvRoute<'a> {
  /// Region serving the request.
  meta: &'a RegionMeta,
  /// Snapshot timestamp of the read; zero for write RPCs.
  read_ts: u64,
  /// Read routing mode.
  mode: ReadMode,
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
  const fn new(meta: &'a RegionMeta, read_ts: u64, mode: ReadMode) -> Self {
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
  const fn at(self, key: &'a [u8]) -> Self {
    Self {
      retry_key: Some(key),
      ..self
    }
  }

  /// Marks the route as a cleanup request.
  #[inline]
  const fn cleanup(self) -> Self {
    Self {
      cleanup: true,
      ..self
    }
  }

  /// Exits inner retry on `EpochNotMatch`/`KeyNotInRegion` so multi-key callers regroup.
  #[inline]
  const fn regroup(self) -> Self {
    Self {
      regroup: true,
      ..self
    }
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
  fn record_usage(&self, request_source: Option<&str>, details: Option<&kvrpcpb::ExecDetailsV2>) {
    let mut usage = self.usage.get();
    usage.accumulate(request_source, details);
    self.usage.set(usage);
  }

  /// Folds response details and written payload bytes into the counters.
  fn record_write(&self, request_source: Option<&str>, details: Option<&kvrpcpb::ExecDetailsV2>) {
    self.record_usage(request_source, details);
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

  /// Sends one KV command through the target store's `BatchCmdMux`.
  ///
  /// Falls back to a unary call on the pooled channel when the multiplexed
  /// stream is unavailable, so a mocked or single-endpoint deployment still
  /// works without opening a second socket.
  async fn kv_call<Resp, Pick>(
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
  async fn kv_retry<Resp, Build, Pick>(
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
      meta.start_key = decode_region_key(&region.start_key);
      meta.end_key = decode_region_key(&region.end_key);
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

  /// Retries one coprocessor call across transient region errors.
  ///
  /// `NotLeader` and `EpochNotMatch` update the cache inline, and the retry is
  /// re-routed to the new store without a PD round trip.
  async fn retry_copr(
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
  fn group_by_region(&self, key_li: &[Vec<u8>]) -> KvResult<RegionKeyMap> {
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
  fn group_mutation(&self, mutation_li: &[MutationEntry]) -> KvResult<RegionMutationMap> {
    let key_li: Vec<Vec<u8>> = mutation_li
      .iter()
      .map(|entry| self.keyspace.pack_key(&entry.key))
      .collect();
    self.group_mutation_packed(mutation_li, &key_li)
  }

  /// Groups mutations by region reusing already-packed physical keys.
  fn group_mutation_packed(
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

  /// Reads one region's key batch, resolving blocking locks.
  async fn batch_get_region(&self, task: BatchGetTask) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    let BatchGetTask {
      meta,
      key_li,
      ts,
      mode,
      budget,
      now,
      request_source,
    } = task;
    loop {
      let resp: kvrpcpb::BatchGetResponse = self
        .kv_retry(
          KvRoute::new(&meta, ts, mode)
            .regroup()
            .at(key_li.first().map_or(&[][..], |k| k.as_slice())),
          budget,
          now,
          |ctx| {
            let req = kvrpcpb::BatchGetRequest {
              context: Some(with_source(ctx, request_source.as_deref())),
              key_li: key_li.clone(),
              version: ts,
            };
            tikvpb::batch_req::Cmd::BatchGet(req.clone())
          },
          pick_batch_get,
        )
        .await?;
      if let Some(error) = resp.region_error {
        return Err(self.region_error(&meta, error));
      }
      if let Some(error) = resp.error {
        match Self::key_error(error) {
          KvError::KeyLocked(lock) => {
            self.resolve_locked(&lock, budget, Instant::now()).await?;
            continue;
          }
          other => return Err(other),
        }
      }
      self.record_usage(request_source.as_deref(), resp.exec_details_v2.as_deref());
      let mut retry = false;
      let mut pair_li = Vec::with_capacity(resp.pair_li.len());
      for pair in resp.pair_li {
        if let Some(error) = pair.error {
          match Self::key_error(error) {
            KvError::KeyLocked(lock) => {
              self.resolve_locked(&lock, budget, Instant::now()).await?;
              retry = true;
              break;
            }
            other => return Err(other),
          }
        }
        pair_li.push((pair.key.to_vec(), pair.value.to_vec()));
      }
      if retry {
        continue;
      }
      return Ok(pair_li);
    }
  }

  /// Runs one read round with the requested routing mode.
  async fn get_mode(&self, req: &GetReq, mode: ReadMode) -> KvResult<ValueLi> {
    match req.key_li.as_slice() {
      [] => Ok(Vec::new()),
      [key] => Ok(vec![self.get_one(key, req, mode).await?]),
      key_li => self.get_many(key_li, req, mode).await,
    }
  }

  /// Reads one logical key without the batch bookkeeping of the multi-key path.
  ///
  /// A hot primary-key point read packs one physical key and sends one `Get`;
  /// the multi-key grouping map and the done set are never allocated.
  async fn get_one(
    &self,
    logical_key: &[u8],
    req: &GetReq,
    mode: ReadMode,
  ) -> KvResult<Option<Vec<u8>>> {
    let key = self.keyspace.pack_key(logical_key);
    let mut regrouped = 0_u32;
    'regroup: loop {
      let meta = self.region_for_async(&key).await?;
      loop {
        let resp: kvrpcpb::GetResponse = match self
          .kv_retry(
            KvRoute::new(&meta, req.ts, mode).regroup().at(&key),
            req.budget,
            req.now,
            |ctx| {
              let attempt = kvrpcpb::GetRequest {
                context: Some(with_source(ctx, req.request_source.as_deref())),
                key: key.clone(),
                version: req.ts,
              };
              tikvpb::batch_req::Cmd::Get(attempt.clone())
            },
            pick_get,
          )
          .await
        {
          Ok(resp) => resp,
          Err(error) => {
            step_regroup(error, &mut regrouped)?;
            continue 'regroup;
          }
        };
        if let Some(error) = resp.region_error {
          step_regroup(self.region_error(&meta, error), &mut regrouped)?;
          continue 'regroup;
        }
        if let Some(error) = resp.error {
          match Self::key_error(error) {
            KvError::KeyLocked(lock) => {
              self
                .resolve_locked(&lock, req.budget, Instant::now())
                .await?;
              continue;
            }
            other => return Err(other),
          }
        }
        self.record_usage(
          req.request_source.as_deref(),
          resp.exec_details_v2.as_deref(),
        );
        return Ok((!resp.not_found).then_some(resp.value));
      }
    }
  }

  /// Reads several logical keys, resolving every key once and fanning the
  /// resulting `BatchGet` requests out per region concurrently.
  async fn get_many(
    &self,
    logical_li: &[Vec<u8>],
    req: &GetReq,
    mode: ReadMode,
  ) -> KvResult<ValueLi> {
    let physical_li: Vec<Vec<u8>> = logical_li
      .iter()
      .map(|key| self.keyspace.pack_key(key))
      .collect();
    let mut value_by_key: HashMap<Vec<u8>, Vec<u8>> = HashMap::new();
    let mut done_set: HashSet<Vec<u8>> = HashSet::with_capacity(physical_li.len());
    let mut regrouped = 0_u32;
    'regroup: loop {
      let remaining: Vec<Vec<u8>> = physical_li
        .iter()
        .filter(|key| !done_set.contains(*key))
        .cloned()
        .collect();
      if remaining.is_empty() {
        break;
      }
      // Resolve every remaining key exactly once and group the metadata that
      // was already fetched; a second `group_by_region` walk is redundant.
      let mut region_map = RegionKeyMap::new();
      for key in remaining {
        let meta = self.region_for_async(&key).await?;
        region_map
          .entry(meta.id)
          .or_insert_with(|| (meta, Vec::new()))
          .1
          .push(key);
      }
      let mut handle_li = Vec::with_capacity(region_map.len());
      let mut result_li = Vec::with_capacity(region_map.len());
      for (_, (meta, key_li)) in region_map {
        let client = self.clone();
        let sent_li = key_li.clone();
        let task = BatchGetTask {
          meta,
          key_li,
          ts: req.ts,
          mode,
          budget: req.budget,
          now: req.now,
          request_source: req.request_source.clone(),
        };
        let spawn_client = client.clone();
        let spawn_task = task.clone();
        match try_spawn_local_in(OLTP_GROUP, async move {
          spawn_client.batch_get_region(spawn_task).await
        }) {
          Ok(handle) => handle_li.push((sent_li, handle)),
          // No local executor: run this region on the calling task.
          Err(_) => result_li.push((sent_li, client.batch_get_region(task).await)),
        }
      }
      for (sent_li, handle) in handle_li {
        let result = match handle.await {
          Ok(result) => result,
          Err(_) => Err(KvError::RegionError("batch get task failed")),
        };
        result_li.push((sent_li, result));
      }
      let mut region_err = None;
      for (sent_li, result) in result_li {
        match result {
          Ok(pair_li) => {
            for (key, value) in pair_li {
              value_by_key.insert(key, value);
            }
            done_set.extend(sent_li);
          }
          Err(error @ KvError::RegionError(_)) if region_err.is_none() => {
            region_err = Some(error);
          }
          Err(error) => return Err(error),
        }
      }
      if let Some(error) = region_err {
        step_regroup(error, &mut regrouped)?;
        continue 'regroup;
      }
      break;
    }
    Ok(
      physical_li
        .iter()
        .map(|key| value_by_key.get(key).cloned())
        .collect(),
    )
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
    match self.get_mode(&req, req.mode).await {
      Err(KvError::DataNotReady) if req.mode != ReadMode::Leader => {
        let leader = GetReq {
          mode: ReadMode::Leader,
          ..req
        };
        self.get_mode(&leader, ReadMode::Leader).await
      }
      other => other,
    }
  }

  async fn scan(&self, req: ScanReq) -> KvResult<PairLi> {
    match self.scan_mode(&req, req.mode).await {
      Err(KvError::DataNotReady) if req.mode != ReadMode::Leader => {
        let leader = ScanReq {
          mode: ReadMode::Leader,
          ..req
        };
        self.scan_mode(&leader, ReadMode::Leader).await
      }
      other => other,
    }
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<PairLi> {
    match self.scan_mode_reverse(&req, req.mode).await {
      Err(KvError::DataNotReady) if req.mode != ReadMode::Leader => {
        let leader = ScanReq {
          mode: ReadMode::Leader,
          ..req
        };
        self.scan_mode_reverse(&leader, ReadMode::Leader).await
      }
      other => other,
    }
  }

  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    let physical_li: Vec<Vec<u8>> = req
      .mutation_li
      .iter()
      .map(|entry| self.keyspace.pack_key(&entry.key))
      .collect();
    let secondary_li: Vec<Vec<u8>> = req
      .secondary_li
      .iter()
      .map(|key| self.keyspace.pack_key(key))
      .collect();
    let primary = self.keyspace.pack_key(&req.primary);
    // Per-mutation actions: locked rows carry `DoPessimisticCheck` explicitly from
    // `TiKvTxn::commit`, while unlocked rows default to skipping pessimistic check.
    let default_action = kvrpcpb::PessimisticAction::SkipPessimisticCheck as i32;
    let mut action_map: HashMap<Vec<u8>, i32> = HashMap::new();
    let mut constraint_map: HashMap<Vec<u8>, u64> = HashMap::new();
    let mut has_assertion = false;
    for (entry, key) in req.mutation_li.iter().zip(&physical_li) {
      if let Some(action) = entry.pessimistic_action {
        action_map.insert(key.clone(), action as i32);
      }
      if let Some(ts) = entry.for_update_ts_constraint {
        constraint_map.insert(key.clone(), ts);
      }
      has_assertion |= entry.assertion.is_some();
    }
    let txn_protocol_version = prewrite_protocol_version(&req.mutation_li);
    let shared = Rc::new(PrewriteShared {
      action_map,
      constraint_map,
      secondary_li,
      primary,
      default_action,
      has_assertion,
      txn_protocol_version,
      req,
    });
    let mut regrouped = 0_u32;
    loop {
      // Regroup the mutations on every round: a split between attempts would
      // otherwise replay a stale per-region batch forever.
      self.warm_key_li(&physical_li).await?;
      let group = self.group_mutation_packed(&shared.req.mutation_li, &physical_li)?;
      // Multi-region batches (including splits discovered after regrouping)
      // must use 2PC rather than trying 1PC on only one sub-region.
      let try_one_pc = shared.req.try_one_pc && group.len() == 1;
      let mut out = PrewriteResp::default();
      let mut resp_min_li = Vec::with_capacity(group.len());
      let mut failure = None;
      if group.len() <= 1 {
        for (_, (meta, mutation_li)) in group {
          match self
            .prewrite_region(&meta, mutation_li, &shared, try_one_pc)
            .await
          {
            Ok(PrewriteRegionOutcome::Done {
              min_commit_ts,
              one_pc_commit_ts,
            }) => {
              resp_min_li.push(min_commit_ts);
              if one_pc_commit_ts != 0 {
                out.one_pc_commit_ts = one_pc_commit_ts;
              }
              out.region_cnt += 1;
            }
            Ok(PrewriteRegionOutcome::AlreadyCommitted(commit_ts)) => {
              out.already_committed_ts = commit_ts;
              return Ok(out);
            }
            Err(error) => {
              failure = Some(error);
              break;
            }
          }
        }
      } else {
        type RegionMutationEntry = (Rc<RegionMeta>, Vec<kvrpcpb::Mutation>);
        let mut handle_li = Vec::with_capacity(group.len());
        let mut seq_fallback: Option<Vec<RegionMutationEntry>> = None;
        for (_, (meta, mutation_li)) in group {
          if let Some(rem) = seq_fallback.as_mut() {
            rem.push((meta, mutation_li));
            continue;
          }
          let client = self.clone();
          let shared_ref = Rc::clone(&shared);
          let meta_cloned = Rc::clone(&meta);
          let mut_copy = mutation_li.clone();
          match try_spawn_local_in(OLTP_GROUP, async move {
            client
              .prewrite_region(&meta_cloned, mut_copy, &shared_ref, false)
              .await
          }) {
            Ok(handle) => handle_li.push(handle),
            Err(_) => {
              seq_fallback = Some(vec![(meta, mutation_li)]);
            }
          }
        }
        for handle in handle_li {
          match handle.await {
            Ok(Ok(PrewriteRegionOutcome::Done {
              min_commit_ts,
              one_pc_commit_ts,
            })) => {
              resp_min_li.push(min_commit_ts);
              if one_pc_commit_ts != 0 {
                out.one_pc_commit_ts = one_pc_commit_ts;
              }
              out.region_cnt += 1;
            }
            Ok(Ok(PrewriteRegionOutcome::AlreadyCommitted(commit_ts))) => {
              out.already_committed_ts = commit_ts;
              return Ok(out);
            }
            Ok(Err(error)) if failure.is_none() => failure = Some(error),
            Ok(Err(_)) => {}
            Err(_) if failure.is_none() => {
              failure = Some(KvError::RegionError("prewrite task failed"));
            }
            Err(_) => {}
          }
        }
        if let Some(rem_li) = seq_fallback {
          for (meta, mutation_li) in rem_li {
            if failure.is_some() {
              break;
            }
            match self
              .prewrite_region(&meta, mutation_li, &shared, false)
              .await
            {
              Ok(PrewriteRegionOutcome::Done {
                min_commit_ts,
                one_pc_commit_ts,
              }) => {
                resp_min_li.push(min_commit_ts);
                if one_pc_commit_ts != 0 {
                  out.one_pc_commit_ts = one_pc_commit_ts;
                }
                out.region_cnt += 1;
              }
              Ok(PrewriteRegionOutcome::AlreadyCommitted(commit_ts)) => {
                out.already_committed_ts = commit_ts;
                return Ok(out);
              }
              Err(error) => failure = Some(error),
            }
          }
        }
      }
      let Some(error) = failure else {
        out.min_commit_ts = combined_min_commit_ts(&resp_min_li, shared.req.use_async_commit);
        return Ok(out);
      };
      // A one-phase region may already have committed, so regrouping would
      // replay an outcome that is no longer atomic; only a plain region error
      // before any 1PC commit is safe to retry.
      if matches!(error, KvError::RegionError(_))
        && out.one_pc_commit_ts == 0
        && regrouped < REGION_REGROUP_MAX
      {
        regrouped = regrouped.saturating_add(1);
        continue;
      }
      return Err(error);
    }
  }

  async fn commit(&self, mut req: CommitReq) -> KvResult<CommitResp> {
    let physical_li: Vec<Vec<u8>> = req
      .key_li
      .iter()
      .map(|key| self.keyspace.pack_key(key))
      .collect();
    let primary = self.keyspace.pack_key(&req.primary);
    let mut done_set: HashSet<Vec<u8>> = HashSet::with_capacity(physical_li.len());
    let mut primary_committed = false;
    let mut regrouped = 0_u32;
    let mut commit_ts_retry = 0_u32;
    loop {
      let remaining: Vec<Vec<u8>> = physical_li
        .iter()
        .filter(|key| !done_set.contains(*key))
        .cloned()
        .collect();
      if remaining.is_empty() {
        return Ok(CommitResp {
          commit_ts: req.commit_ts,
        });
      }
      // Rebuild per-region groups only for uncommitted keys so a secondary split
      // never re-commits the primary or already committed secondaries.
      self.warm_key_li(&remaining).await?;
      let group = self.group_by_region(&remaining)?;
      let mut primary_group = None;
      let mut secondary_group = Vec::new();
      for (_, (meta, key_li)) in group {
        if !primary_committed && primary_group.is_none() && meta.contains(&primary) {
          primary_group = Some((meta, key_li));
        } else {
          secondary_group.push((meta, key_li));
        }
      }
      // The primary region commits and confirms first before secondaries.
      if let Some((meta, key_li)) = primary_group {
        let sent_li = key_li.clone();
        if let Err(error) = self.commit_region(&meta, key_li, &req).await {
          // Readers may have pushed the minimum commit timestamp past ours;
          // allocate a fresh TSO and retry the primary before surfacing.
          if matches!(error, KvError::CommitTsExpired) && commit_ts_retry < 3 {
            commit_ts_retry = commit_ts_retry.saturating_add(1);
            req.commit_ts = self.tso().await?;
            continue;
          }
          step_regroup(error, &mut regrouped)?;
          continue;
        }
        primary_committed = true;
        done_set.extend(sent_li);
      }
      let failure = if secondary_group.len() <= 1 {
        let mut failure = None;
        for (meta, key_li) in secondary_group {
          let sent_li = key_li.clone();
          if let Err(error) = self.commit_region(&meta, key_li, &req).await {
            failure = Some(error);
            break;
          }
          done_set.extend(sent_li);
        }
        failure
      } else {
        let mut handle_li = Vec::with_capacity(secondary_group.len());
        let mut result_li = Vec::with_capacity(secondary_group.len());
        for (meta, key_li) in secondary_group {
          let client = self.clone();
          let task = req.clone();
          let sent_li = key_li.clone();
          let spawn_meta = Rc::clone(&meta);
          let spawn_key_li = key_li.clone();
          let spawn_task = task.clone();
          match try_spawn_local_in(OLTP_GROUP, async move {
            client
              .commit_region(&spawn_meta, spawn_key_li, &spawn_task)
              .await
          }) {
            Ok(handle) => handle_li.push((sent_li, handle)),
            Err(_) => {
              result_li.push((sent_li, self.commit_region(&meta, key_li, &req).await));
            }
          }
        }
        for (sent_li, handle) in handle_li {
          let result = match handle.await {
            Ok(result) => result,
            Err(_) => Err(KvError::RegionError("commit task failed")),
          };
          result_li.push((sent_li, result));
        }
        let mut failure = None;
        for (sent_li, result) in result_li {
          match result {
            Ok(()) if failure.is_none() => {
              done_set.extend(sent_li);
            }
            Ok(()) => {}
            Err(error) if failure.is_none() => failure = Some(error),
            Err(_) => {}
          }
        }
        failure
      };
      match failure {
        None => {
          return Ok(CommitResp {
            commit_ts: req.commit_ts,
          });
        }
        Some(error) => step_regroup(error, &mut regrouped)?,
      }
    }
  }

  async fn rollback(&self, req: RollbackReq) -> KvResult<()> {
    let physical_li: Vec<Vec<u8>> = req
      .key_li
      .iter()
      .map(|key| self.keyspace.pack_key(key))
      .collect();
    let mut done_set: HashSet<Vec<u8>> = HashSet::with_capacity(physical_li.len());
    let mut regrouped = 0_u32;
    'regroup: loop {
      let remaining: Vec<Vec<u8>> = physical_li
        .iter()
        .filter(|key| !done_set.contains(*key))
        .cloned()
        .collect();
      if remaining.is_empty() {
        return Ok(());
      }
      self.warm_key_li(&remaining).await?;
      let group = self.group_by_region(&remaining)?;
      for (_, (meta, key_li)) in group {
        let sent_li = key_li.clone();
        let call = kvrpcpb::BatchRollbackRequest {
          context: None,
          start_version: req.start_ts,
          key_li,
          is_txn_file: false,
        };
        let resp: kvrpcpb::BatchRollbackResponse = match self
          .kv_retry(
            KvRoute::new(&meta, 0, ReadMode::Leader).cleanup().regroup(),
            req.budget,
            req.now,
            |ctx| {
              let mut attempt = call.clone();
              attempt.context = Some(ctx.clone());
              tikvpb::batch_req::Cmd::BatchRollback(attempt.clone())
            },
            pick_batch_rollback,
          )
          .await
        {
          Ok(resp) => resp,
          Err(error) => {
            step_regroup(error, &mut regrouped)?;
            continue 'regroup;
          }
        };
        if let Some(error) = resp.region_error {
          step_regroup(self.region_error(&meta, error), &mut regrouped)?;
          continue 'regroup;
        }
        if let Some(error) = resp.error {
          return Err(Self::key_error(error));
        }
        done_set.extend(sent_li);
      }
      return Ok(());
    }
  }

  async fn pessimistic_lock(&self, req: PessimisticReq) -> KvResult<PessimisticResp> {
    let physical_li: Vec<Vec<u8>> = req
      .key_li
      .iter()
      .map(|key| self.keyspace.pack_key(key))
      .collect();
    let primary = self.keyspace.pack_key(&req.primary);
    let force_single = req.force_single && physical_li.len() == 1;
    let mut val_map: HashMap<Vec<u8>, Option<Vec<u8>>> = HashMap::with_capacity(physical_li.len());
    let mut force_li = Vec::new();
    let mut locked_li: Vec<Vec<u8>> = Vec::new();
    let mut done_set: HashSet<Vec<u8>> = HashSet::with_capacity(physical_li.len());
    let mut regrouped = 0_u32;
    'regroup: loop {
      let remaining: Vec<Vec<u8>> = physical_li
        .iter()
        .filter(|key| !done_set.contains(*key))
        .cloned()
        .collect();
      if remaining.is_empty() {
        break;
      }
      self.warm_key_li(&remaining).await?;
      let group = self.group_by_region(&remaining)?;
      for (_, (meta, key_li)) in group {
        let logical_li: Vec<Vec<u8>> = key_li
          .iter()
          .map(|key| self.keyspace.strip_key(key).map(<[u8]>::to_vec))
          .collect::<KvResult<_>>()?;
        let sent_li = key_li.clone();
        let region_byte_cnt: usize = key_li.iter().map(Vec::len).sum();
        let lock_op = if req.is_shared {
          kvrpcpb::Op::SharedLock as i32
        } else {
          kvrpcpb::Op::PessimisticLock as i32
        };
        let mutation_li: Vec<kvrpcpb::Mutation> = key_li
          .iter()
          .map(|key| kvrpcpb::Mutation {
            op: lock_op,
            key: key.clone(),
            value: Vec::new(),
            assertion: 0,
          })
          .collect();
        // Deadlock detection is only primed by the request that owns the
        // primary; sending `is_first_lock` on every region of a multi-region
        // batch disables it for the later regions.
        let is_first_lock = req.first_lock && key_li.contains(&primary);
        let call = kvrpcpb::PessimisticLockRequest {
          context: None,
          mutation_li,
          primary_lock: primary.clone(),
          start_version: req.start_ts,
          lock_ttl: req.lock_ttl,
          for_update_ts: req.for_update_ts,
          is_first_lock,
          wait_timeout: req.wait_timeout,
          return_value: req.return_value,
          min_commit_ts: 0,
          check_existence: false,
          lock_only_if_exists: false,
          wake_up_mode: if force_single {
            kvrpcpb::WakeUpMode::WakeUpModeForceLock as i32
          } else {
            kvrpcpb::WakeUpMode::WakeUpModeNormal as i32
          },
        };
        // A blocking lock is resolved through `LockResolver` and the request is
        // re-issued; NOWAIT or unresolvable failures abort keys locked so far.
        let resp: kvrpcpb::PessimisticLockResponse = loop {
          let resp = match self
            .kv_retry(
              KvRoute::new(&meta, 0, ReadMode::Leader)
                .regroup()
                .at(&primary),
              req.budget,
              req.now,
              |ctx| {
                let mut attempt = call.clone();
                let mut context = with_source(ctx, req.request_source.as_deref());
                if req.is_shared {
                  context.txn_protocol_version = TXN_PROTOCOL_VERSION;
                }
                attempt.context = Some(context);
                tikvpb::batch_req::Cmd::PessimisticLock(attempt.clone())
              },
              pick_pessimistic_lock,
            )
            .await
          {
            Ok(resp) => resp,
            Err(err @ KvError::RegionError(_)) => {
              if step_regroup(err, &mut regrouped).is_ok() {
                continue 'regroup;
              }
              return Err(
                self
                  .abort_lock(
                    KvError::RegionError("pessimistic lock region error"),
                    &locked_li,
                    req.start_ts,
                    req.for_update_ts,
                  )
                  .await,
              );
            }
            Err(err) => {
              return Err(
                self
                  .abort_lock(err, &locked_li, req.start_ts, req.for_update_ts)
                  .await,
              );
            }
          };
          if let Some(error) = resp.region_error {
            let mapped = self.region_error(&meta, error);
            if matches!(mapped, KvError::RegionError(_)) && regrouped < REGION_REGROUP_MAX {
              regrouped = regrouped.saturating_add(1);
              continue 'regroup;
            }
            return Err(
              self
                .abort_lock(mapped, &locked_li, req.start_ts, req.for_update_ts)
                .await,
            );
          }
          if let Some(error) = resp.error_li.first().cloned() {
            match Self::key_error(error) {
              KvError::KeyLocked(lock) => {
                if req.wait_timeout < 0 {
                  return Err(
                    self
                      .abort_lock(
                        KvError::KeyLocked(lock),
                        &locked_li,
                        req.start_ts,
                        req.for_update_ts,
                      )
                      .await,
                  );
                }
                if let Err(err) = self.resolve_locked(&lock, req.budget, Instant::now()).await {
                  return Err(
                    self
                      .abort_lock(err, &locked_li, req.start_ts, req.for_update_ts)
                      .await,
                  );
                }
                continue;
              }
              other => {
                return Err(
                  self
                    .abort_lock(other, &locked_li, req.start_ts, req.for_update_ts)
                    .await,
                );
              }
            }
          }
          break resp;
        };
        let mut failed = false;
        let not_found_li = resp.not_found_li;
        let raw_val_li = resp.value_li;
        let no_result = resp.result_li.is_empty();
        if !no_result && resp.result_li.len() != sent_li.len() {
          return Err(
            self
              .abort_lock(
                KvError::RegionError("pessimistic lock result length mismatch"),
                &locked_li,
                req.start_ts,
                req.for_update_ts,
              )
              .await,
          );
        }
        for (index, result) in resp.result_li.into_iter().enumerate() {
          let phys = sent_li[index].clone();
          let key = logical_li[index].clone();
          let is_missing = not_found_li
            .get(index)
            .copied()
            .unwrap_or(!result.existence);
          let Ok(kind) = kvrpcpb::PessimisticLockKeyResultType::try_from(result.r#type) else {
            return Err(
              self
                .abort_lock(
                  KvError::RegionError("unknown pessimistic lock key result type"),
                  &locked_li,
                  req.start_ts,
                  req.for_update_ts,
                )
                .await,
            );
          };
          match kind {
            kvrpcpb::PessimisticLockKeyResultType::LockResultFailed => {
              failed = true;
              break;
            }
            kvrpcpb::PessimisticLockKeyResultType::LockResultLockedWithConflict => {
              force_li.push(ForceLockResult {
                key,
                value: (!is_missing).then_some(result.value),
                conflict_ts: result.locked_with_conflict_ts,
              });
            }
            kvrpcpb::PessimisticLockKeyResultType::LockResultNormal => {
              val_map.insert(phys, (!is_missing).then_some(result.value));
            }
          }
        }
        if failed {
          return Err(
            self
              .abort_lock(
                KvError::Conflict,
                &locked_li,
                req.start_ts,
                req.for_update_ts,
              )
              .await,
          );
        }
        self.record_write_byte(req.request_source.as_deref(), region_byte_cnt);
        self.record_write(
          req.request_source.as_deref(),
          resp.exec_details_v2.as_deref(),
        );
        if no_result {
          if !raw_val_li.is_empty() && raw_val_li.len() != sent_li.len() {
            return Err(
              self
                .abort_lock(
                  KvError::RegionError("pessimistic lock value length mismatch"),
                  &locked_li,
                  req.start_ts,
                  req.for_update_ts,
                )
                .await,
            );
          }
          for (index, phys) in sent_li.iter().enumerate() {
            let value = raw_val_li.get(index).cloned().unwrap_or_default();
            let is_missing = not_found_li.get(index).copied().unwrap_or(value.is_empty());
            val_map.insert(phys.clone(), (!is_missing).then_some(value));
          }
        }
        locked_li.extend(logical_li);
        done_set.extend(sent_li);
      }
      break;
    }
    let value_li = physical_li
      .iter()
      .map(|phys| val_map.get(phys).cloned().unwrap_or(None))
      .collect();
    Ok(PessimisticResp {
      value_li,
      conflict_li: Vec::new(),
      force_li,
    })
  }

  async fn pessimistic_rollback(&self, req: RollbackReq) -> KvResult<()> {
    let physical_li: Vec<Vec<u8>> = req
      .key_li
      .iter()
      .map(|key| self.keyspace.pack_key(key))
      .collect();
    let mut done_set: HashSet<Vec<u8>> = HashSet::with_capacity(physical_li.len());
    let mut regrouped = 0_u32;
    'regroup: loop {
      let remaining: Vec<Vec<u8>> = physical_li
        .iter()
        .filter(|key| !done_set.contains(*key))
        .cloned()
        .collect();
      if remaining.is_empty() {
        return Ok(());
      }
      self.warm_key_li(&remaining).await?;
      let group = self.group_by_region(&remaining)?;
      for (_, (meta, key_li)) in group {
        let sent_li = key_li.clone();
        let call = kvrpcpb::PessimisticRollbackRequest {
          context: None,
          start_version: req.start_ts,
          for_update_ts: req.for_update_ts,
          key_li,
        };
        let resp: kvrpcpb::PessimisticRollbackResponse = match self
          .kv_retry(
            KvRoute::new(&meta, 0, ReadMode::Leader).cleanup().regroup(),
            req.budget,
            req.now,
            |ctx| {
              let mut attempt = call.clone();
              attempt.context = Some(ctx.clone());
              tikvpb::batch_req::Cmd::PessimisticRollback(attempt.clone())
            },
            pick_pessimistic_rollback,
          )
          .await
        {
          Ok(resp) => resp,
          Err(error) => {
            step_regroup(error, &mut regrouped)?;
            continue 'regroup;
          }
        };
        if let Some(error) = resp.region_error {
          step_regroup(self.region_error(&meta, error), &mut regrouped)?;
          continue 'regroup;
        }
        if let Some(error) = resp.error_li.into_iter().next() {
          return Err(Self::key_error(error));
        }
        done_set.extend(sent_li);
      }
      return Ok(());
    }
  }

  async fn check_secondary_lock(&self, req: CheckSecondaryReq) -> KvResult<CheckSecondaryResp> {
    let physical_li = req.key_li.clone();
    let mut out = CheckSecondaryResp::default();
    let mut done_set: HashSet<Vec<u8>> = HashSet::with_capacity(physical_li.len());
    let mut regrouped = 0_u32;
    'regroup: loop {
      let remaining: Vec<Vec<u8>> = physical_li
        .iter()
        .filter(|key| !done_set.contains(*key))
        .cloned()
        .collect();
      if remaining.is_empty() {
        return Ok(out);
      }
      self.warm_key_li(&remaining).await?;
      let group = self.group_by_region(&remaining)?;
      for (_, (meta, key_li)) in group {
        let sent_li = key_li.clone();
        let call = kvrpcpb::CheckSecondaryLocksRequest {
          context: None,
          key_li,
          start_version: req.start_ts,
        };
        let resp: kvrpcpb::CheckSecondaryLocksResponse = match self
          .kv_retry(
            KvRoute::new(&meta, 0, ReadMode::Leader)
              .cleanup()
              .regroup()
              .at(sent_li.first().map_or(&[][..], |k| k.as_slice())),
            req.budget,
            req.now,
            |ctx| {
              let mut attempt = call.clone();
              attempt.context = Some(ctx.clone());
              tikvpb::batch_req::Cmd::CheckSecondaryLocks(attempt.clone())
            },
            pick_check_secondary_locks,
          )
          .await
        {
          Ok(resp) => resp,
          Err(error) => {
            step_regroup(error, &mut regrouped)?;
            continue 'regroup;
          }
        };
        if let Some(error) = resp.region_error {
          step_regroup(self.region_error(&meta, error), &mut regrouped)?;
          continue 'regroup;
        }
        if let Some(error) = resp.error {
          return Err(Self::key_error(error));
        }
        for lock in resp.lock_li {
          out.lock_li.push(LockedKey::from_info(&lock));
        }
        out.commit_ts = out.commit_ts.max(resp.commit_ts);
        done_set.extend(sent_li);
      }
      return Ok(out);
    }
  }

  async fn check_txn_status(&self, req: CheckTxnStatusReq) -> KvResult<CheckTxnStatusResp> {
    let primary = req.primary.clone();
    let meta = self.region_for_async(&primary).await?;
    let call = kvrpcpb::CheckTxnStatusRequest {
      context: None,
      primary_key: primary,
      lock_ts: req.lock_ts,
      caller_start_ts: req.caller_start_ts,
      current_ts: req.current_ts,
      rollback_if_not_exist: req.rollback_if_not_exist,
      force_sync_commit: false,
      resolving_pessimistic_lock: req.resolving_pessimistic_lock,
      verify_is_primary: req.verify_is_primary,
      is_txn_file: false,
    };
    let resp: kvrpcpb::CheckTxnStatusResponse = self
      .kv_retry(
        KvRoute::new(&meta, 0, ReadMode::Leader)
          .cleanup()
          .at(&call.primary_key),
        req.budget,
        req.now,
        |ctx| {
          let mut attempt = call.clone();
          attempt.context = Some(ctx.clone());
          tikvpb::batch_req::Cmd::CheckTxnStatus(attempt.clone())
        },
        pick_check_txn_status,
      )
      .await?;
    if let Some(error) = resp.region_error {
      return Err(self.region_error(&meta, error));
    }
    if let Some(error) = resp.error {
      return Err(Self::key_error(error));
    }
    Ok(CheckTxnStatusResp {
      lock_ttl: resp.lock_ttl,
      commit_ts: resp.commit_version,
      action: resp.action,
      lock: resp.lock_info.as_ref().map(LockedKey::from_info),
    })
  }

  async fn resolve_lock(&self, req: ResolveLockReq) -> KvResult<()> {
    let lite = !req.key_li.is_empty();
    let mut physical_li = req.key_li.clone();
    if !lite {
      // A large transaction is resolved through the region that owns its
      // primary with `txn_info_li` instead of a per-key list, but the blocking
      // key's region must still be resolved explicitly: TiKV write RPCs never
      // bypass a lock from `Context.resolved_lock_li`, so a secondary lock in
      // another region would otherwise be retried forever.
      physical_li.push(req.primary.clone());
      if req.blocking_key != req.primary && !physical_li.contains(&req.blocking_key) {
        physical_li.push(req.blocking_key.clone());
      }
    }
    let mut done_set: HashSet<Vec<u8>> = HashSet::with_capacity(physical_li.len());
    let mut regrouped = 0_u32;
    'regroup: loop {
      let remaining: Vec<Vec<u8>> = physical_li
        .iter()
        .filter(|key| !done_set.contains(*key))
        .cloned()
        .collect();
      if remaining.is_empty() {
        return Ok(());
      }
      self.warm_key_li(&remaining).await?;
      let group = self.group_by_region(&remaining)?;
      for (_, (meta, key_li)) in group {
        let sent_li = key_li.clone();
        let resolve_primary = !lite && key_li.contains(&req.primary);
        let call = kvrpcpb::ResolveLockRequest {
          context: None,
          start_version: req.start_ts,
          commit_version: req.commit_ts,
          txn_info_li: if resolve_primary {
            vec![kvrpcpb::TxnInfo {
              txn: req.start_ts,
              status: req.commit_ts,
              is_txn_file: false,
            }]
          } else {
            Vec::new()
          },
          key_li: if resolve_primary { Vec::new() } else { key_li },
          is_txn_file: false,
        };
        let resp: kvrpcpb::ResolveLockResponse = match self
          .kv_retry(
            KvRoute::new(&meta, 0, ReadMode::Leader)
              .cleanup()
              .regroup()
              .at(&req.blocking_key),
            req.budget,
            req.now,
            |ctx| {
              let mut attempt = call.clone();
              attempt.context = Some(ctx.clone());
              tikvpb::batch_req::Cmd::ResolveLock(attempt.clone())
            },
            pick_resolve_lock,
          )
          .await
        {
          Ok(resp) => resp,
          Err(error) => {
            step_regroup(error, &mut regrouped)?;
            continue 'regroup;
          }
        };
        if let Some(error) = resp.region_error {
          step_regroup(self.region_error(&meta, error), &mut regrouped)?;
          continue 'regroup;
        }
        if let Some(error) = resp.error {
          return Err(Self::key_error(error));
        }
        done_set.extend(sent_li);
      }
      return Ok(());
    }
  }

  async fn heartbeat(&self, req: HeartbeatReq) -> KvResult<u64> {
    let primary = self.keyspace.pack_key(&req.primary);
    let meta = self.region_for_async(&primary).await?;
    let call = kvrpcpb::TxnHeartBeatRequest {
      context: None,
      primary_lock: primary,
      start_version: req.start_ts,
      advise_lock_ttl: req.ttl,
      min_commit_ts: 0,
      is_txn_file: false,
    };
    let resp: kvrpcpb::TxnHeartBeatResponse = self
      .kv_retry(
        KvRoute::new(&meta, 0, ReadMode::Leader).at(&call.primary_lock),
        req.budget,
        req.now,
        |ctx| {
          let mut attempt = call.clone();
          attempt.context = Some(ctx.clone());
          tikvpb::batch_req::Cmd::TxnHeartBeat(attempt.clone())
        },
        pick_txn_heartbeat,
      )
      .await?;
    if let Some(error) = resp.region_error {
      return Err(self.region_error(&meta, error));
    }
    if let Some(error) = resp.error {
      return Err(Self::key_error(error));
    }
    Ok(resp.lock_ttl)
  }

  async fn flush(&self, req: FlushReq) -> KvResult<()> {
    let primary = self.keyspace.pack_key(&req.primary);
    let packed_li: Vec<(Vec<u8>, &MutationEntry)> = req
      .mutation_li
      .iter()
      .map(|entry| (self.keyspace.pack_key(&entry.key), entry))
      .collect();
    let mut done_set: HashSet<Vec<u8>> = HashSet::with_capacity(packed_li.len());
    let mut regrouped = 0_u32;
    'regroup: loop {
      let mut remaining = Vec::new();
      let mut remaining_phys = Vec::new();
      for (phys, entry) in &packed_li {
        if !done_set.contains(phys) {
          remaining.push((*entry).clone());
          remaining_phys.push(phys.clone());
        }
      }
      if remaining.is_empty() {
        return Ok(());
      }
      self.warm_key_li(&remaining_phys).await?;
      let group = self.group_mutation(&remaining)?;
      for (_, (meta, mutation_li)) in group {
        let sent_li: Vec<Vec<u8>> = mutation_li.iter().map(|m| m.key.clone()).collect();
        let call = kvrpcpb::FlushRequest {
          context: None,
          mutation_li,
          primary_key: primary.clone(),
          start_ts: req.start_ts,
          min_commit_ts: req.min_commit_ts,
          generation: req.generation,
          lock_ttl: req.lock_ttl,
          assertion_level: 0,
        };
        loop {
          let resp: kvrpcpb::FlushResponse = match self
            .kv_retry(
              KvRoute::new(&meta, 0, ReadMode::Leader)
                .regroup()
                .at(&primary),
              req.budget,
              req.now,
              |ctx| {
                let mut attempt = call.clone();
                attempt.context = Some(ctx.clone());
                tikvpb::batch_req::Cmd::Flush(attempt.clone())
              },
              pick_flush,
            )
            .await
          {
            Ok(resp) => resp,
            Err(error) => {
              step_regroup(error, &mut regrouped)?;
              continue 'regroup;
            }
          };
          if let Some(error) = resp.region_error {
            step_regroup(self.region_error(&meta, error), &mut regrouped)?;
            continue 'regroup;
          }
          match resp.error_li.into_iter().next() {
            Some(error) => match Self::key_error(error) {
              // A pipelined flush hitting a secondary lock must resolve it and
              // reissue instead of failing the whole transaction.
              KvError::KeyLocked(lock) => {
                self
                  .resolve_locked(&lock, req.budget, Instant::now())
                  .await?;
                continue;
              }
              other => return Err(other),
            },
            None => break,
          }
        }
        done_set.extend(sent_li);
      }
      return Ok(());
    }
  }

  async fn buffer_get(&self, req: BufferGetReq) -> KvResult<ValueLi> {
    let physical_li: Vec<Vec<u8>> = req
      .key_li
      .iter()
      .map(|key| self.keyspace.pack_key(key))
      .collect();
    let mut value_by_key: HashMap<Vec<u8>, Vec<u8>> = HashMap::new();
    let mut done_set: HashSet<Vec<u8>> = HashSet::with_capacity(physical_li.len());
    let mut regrouped = 0_u32;
    'regroup: loop {
      let remaining: Vec<Vec<u8>> = physical_li
        .iter()
        .filter(|key| !done_set.contains(*key))
        .cloned()
        .collect();
      if remaining.is_empty() {
        break;
      }
      self.warm_key_li(&remaining).await?;
      let group = self.group_by_region(&remaining)?;
      for (_, (meta, key_li)) in group {
        let sent_li = key_li.clone();
        let call = kvrpcpb::BufferBatchGetRequest {
          context: None,
          key_li,
          version: req.start_ts,
        };
        let resp: kvrpcpb::BufferBatchGetResponse = match self
          .kv_retry(
            KvRoute::new(&meta, req.start_ts, ReadMode::Leader)
              .regroup()
              .at(sent_li.first().map_or(&[][..], |k| k.as_slice())),
            req.budget,
            req.now,
            |ctx| {
              let mut attempt = call.clone();
              attempt.context = Some(with_source(ctx, req.request_source.as_deref()));
              tikvpb::batch_req::Cmd::BufferBatchGet(attempt.clone())
            },
            pick_buffer_batch_get,
          )
          .await
        {
          Ok(resp) => resp,
          Err(error) => {
            step_regroup(error, &mut regrouped)?;
            continue 'regroup;
          }
        };
        if let Some(error) = resp.region_error {
          step_regroup(self.region_error(&meta, error), &mut regrouped)?;
          continue 'regroup;
        }
        if let Some(error) = resp.error {
          return Err(Self::key_error(error));
        }
        self.record_usage(
          req.request_source.as_deref(),
          resp.exec_details_v2.as_deref(),
        );
        for pair in resp.pair_li {
          if let Some(error) = pair.error {
            return Err(Self::key_error(error));
          }
          let logical = self.keyspace.strip_key(&pair.key)?;
          value_by_key.insert(logical.to_vec(), pair.value.to_vec());
        }
        done_set.extend(sent_li);
      }
      break;
    }
    Ok(
      req
        .key_li
        .iter()
        .map(|key| value_by_key.get(key).cloned())
        .collect(),
    )
  }

  async fn get_store_safe_ts(
    &self,
    store_id: u64,
    start: &[u8],
    end: &[u8],
    budget: TimeoutBudget,
    now: Instant,
  ) -> KvResult<u64> {
    let conn = self.transport.store_conn(store_id).await?;
    // Always scope the query to the caller's keyspace: an unbounded safe-ts
    // request would leak the cross-keyspace minimum into this handle.
    let packed = self.keyspace.pack_range(start, end);
    let range = Some(kvrpcpb::KeyRange {
      start_key: packed.start,
      end_key: packed.end,
    });
    let req = kvrpcpb::StoreSafeTsRequest { key_range: range };
    let resp: kvrpcpb::StoreSafeTsResponse = match conn
      .channel
      .unary(path::tikv::GET_STORE_SAFE_TS, &req, budget, now)
      .await
    {
      Ok(resp) => resp,
      Err(error) => {
        if is_conn_gone(&error) {
          self.transport.evict_store(store_id);
        }
        return Err(error.into());
      }
    };
    Ok(resp.safe_ts)
  }

  async fn coprocessor(&self, req: CoprReq) -> KvResult<CoprBatch> {
    if req.single_page {
      let [task] = req.task_li.as_slice() else {
        return Err(KvError::Coprocessor(
          "single-page coprocessor request requires exactly one task",
        ));
      };
      let mut out = empty_copr_batch(&req);
      self.run_single_page(&req, task, &mut out).await?;
      return Ok(out);
    }
    let batch = !req.single_region && req.task_li.len() > 1;
    if batch && req.paging_size > 0 {
      // Paged tasks must stay single-region: TiKV cannot page a batch task.
      let mut out = empty_copr_batch(&req);
      for task in &req.task_li {
        self.run_single_task(&req, task, &mut out).await?;
      }
      return Ok(out);
    }
    if batch {
      // Every region task belongs to one leader store. Group by store so one
      // `StoreBatchTask` request reaches each store, and run the stores on the
      // same core concurrently.
      let mut store_map: HashMap<u64, Vec<CoprTask>> = HashMap::new();
      for task in &req.task_li {
        store_map
          .entry(task.store_id)
          .or_default()
          .push(task.clone());
      }
      if store_map.len() <= 1 {
        return self.run_store_batch(&req).await;
      }
      let mut handle_li = Vec::with_capacity(store_map.len());
      let mut out = empty_copr_batch(&req);
      for (_, task_li) in store_map {
        let client = self.clone();
        let mut sub = req.clone();
        sub.task_li = task_li;
        let class = copr_class(
          req.req_type,
          req.not_fill_cache,
          req.request_source.as_str(),
        );
        let spawn_sub = sub.clone();
        match try_spawn_local_in(class.group(), async move {
          client.run_store_batch(&spawn_sub).await
        }) {
          Ok(handle) => handle_li.push(handle),
          // No local executor: run this store on the calling task.
          Err(_) => merge_copr_batch(&mut out, self.run_store_batch(&sub).await?),
        }
      }
      for handle in handle_li {
        let batch = match handle.await {
          Ok(result) => result?,
          Err(_) => {
            return Err(KvError::RegionError("store batch task failed"));
          }
        };
        merge_copr_batch(&mut out, batch);
      }
      return Ok(out);
    }
    let mut out = empty_copr_batch(&req);
    for task in &req.task_li {
      self.run_single_task(&req, task, &mut out).await?;
    }
    Ok(out)
  }

  async fn destroy_range(&self, req: DestroyReq) -> KvResult<()> {
    self
      .keyspace
      .validate_unsafe_destroy_range(req.start(), req.end(), MIN_PHYSICAL_TABLE_ID)?;
    // The startup snapshot may omit stores added after boot and still list
    // tombstoned ones; PD is authoritative for the live replica set.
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

impl TiKvClient {
  /// Prewrites one region's mutation list.
  async fn prewrite_region(
    &self,
    meta: &RegionMeta,
    mutation_li: Vec<kvrpcpb::Mutation>,
    ctx: &PrewriteShared,
    try_one_pc: bool,
  ) -> KvResult<PrewriteRegionOutcome> {
    let req = &ctx.req;
    let region_byte_cnt: usize = mutation_li
      .iter()
      .map(|mutation| mutation.key.len().saturating_add(mutation.value.len()))
      .sum();
    let pessimistic_action_li: Vec<i32> = mutation_li
      .iter()
      .map(|mutation| {
        ctx
          .action_map
          .get(&mutation.key)
          .copied()
          .unwrap_or(ctx.default_action)
      })
      .collect();
    let for_update_ts_constraint_li: Vec<kvrpcpb::ForUpdateTsConstraint> = mutation_li
      .iter()
      .enumerate()
      .filter_map(|(index, mutation)| {
        ctx
          .constraint_map
          .get(&mutation.key)
          .map(|ts| kvrpcpb::ForUpdateTsConstraint {
            index: u32::try_from(index).unwrap_or(u32::MAX),
            expected_for_update_ts: *ts,
          })
      })
      .collect();
    let call = kvrpcpb::PrewriteRequest {
      context: None,
      mutation_li,
      primary_lock: ctx.primary.to_vec(),
      start_version: req.start_ts,
      lock_ttl: req.lock_ttl,
      skip_constraint_check: false,
      pessimistic_action_li,
      txn_size: req.txn_size,
      for_update_ts: req.for_update_ts,
      min_commit_ts: req.min_commit_ts,
      use_async_commit: req.use_async_commit,
      // Only the primary region stores the async-commit secondary list; sending
      // the full list (up to 512 keys) to every region inflates each request.
      secondary_li: if meta.contains(&ctx.primary) {
        ctx.secondary_li.to_vec()
      } else {
        Vec::new()
      },
      try_one_pc,
      max_commit_ts: req.max_commit_ts,
      assertion_level: if ctx.has_assertion {
        kvrpcpb::AssertionLevel::Fast as i32
      } else {
        kvrpcpb::AssertionLevel::Off as i32
      },
      for_update_ts_constraint_li,
    };
    loop {
      let resp: kvrpcpb::PrewriteResponse = self
        .kv_retry(
          KvRoute::new(meta, 0, ReadMode::Leader)
            .regroup()
            .at(&ctx.primary),
          req.budget,
          req.now,
          |built| {
            let mut attempt = call.clone();
            let mut context = with_source(built, req.request_source.as_deref());
            context.txn_source = req.txn_source;
            context.txn_protocol_version = ctx.txn_protocol_version;
            attempt.context = Some(context);
            tikvpb::batch_req::Cmd::Prewrite(attempt.clone())
          },
          pick_prewrite,
        )
        .await?;
      if let Some(error) = resp.region_error {
        if error.undetermined_result.is_some() {
          let status = match self
            .verify_primary(ctx.primary.to_vec(), req.start_ts, req.budget, req.now)
            .await
          {
            Ok(status) => status,
            // A primary with no lock and no commit record is uncommitted; the
            // prewrite must surface as a conflict, never a region error.
            Err(KvError::TxnNotFound | KvError::TxnLockNotFound) => {
              return Err(KvError::Conflict);
            }
            Err(error) => return Err(error),
          };
          if status.commit_ts != 0 {
            return Ok(PrewriteRegionOutcome::AlreadyCommitted(status.commit_ts));
          }
          // Uncommitted undetermined prewrite must never trigger region regroup/replay.
          return Err(KvError::Conflict);
        }
        return Err(self.region_error(meta, error));
      }
      if let Some(error) = resp.error_li.into_iter().next() {
        match Self::key_error(error) {
          KvError::KeyLocked(lock) => {
            self
              .resolve_locked(&lock, req.budget, Instant::now())
              .await?;
            continue;
          }
          other => return Err(other),
        }
      }
      self.record_write_byte(req.request_source.as_deref(), region_byte_cnt);
      self.record_write(
        req.request_source.as_deref(),
        resp.exec_details_v2.as_deref(),
      );
      return Ok(PrewriteRegionOutcome::Done {
        min_commit_ts: resp.min_commit_ts,
        one_pc_commit_ts: resp.one_pc_commit_ts,
      });
    }
  }

  /// Commits one region's key list and verifies an undetermined reply.
  async fn commit_region(
    &self,
    meta: &RegionMeta,
    key_li: Vec<Vec<u8>>,
    req: &CommitReq,
  ) -> KvResult<()> {
    let region_byte_cnt: usize = key_li.iter().map(Vec::len).sum();
    let primary = self.keyspace.pack_key(&req.primary);
    let commit_role = if key_li.contains(&primary) || meta.contains(&primary) {
      kvrpcpb::CommitRole::Primary as i32
    } else {
      kvrpcpb::CommitRole::Secondary as i32
    };
    let call = kvrpcpb::CommitRequest {
      context: None,
      start_version: req.start_ts,
      key_li,
      commit_version: req.commit_ts,
      commit_role,
      primary_key: primary.clone(),
      is_txn_file: false,
    };
    let resp: kvrpcpb::CommitResponse = self
      .kv_retry(
        KvRoute::new(meta, 0, ReadMode::Leader)
          .regroup()
          .at(&primary),
        req.budget,
        req.now,
        |ctx| {
          let mut attempt = call.clone();
          attempt.context = Some(with_source(ctx, req.request_source.as_deref()));
          tikvpb::batch_req::Cmd::Commit(attempt.clone())
        },
        pick_commit,
      )
      .await?;
    if let Some(error) = resp.region_error {
      if error.undetermined_result.is_some() {
        let status = match self
          .verify_primary(primary, req.start_ts, req.budget, req.now)
          .await
        {
          Ok(status) => status,
          Err(KvError::TxnNotFound | KvError::TxnLockNotFound) => {
            return Err(KvError::Conflict);
          }
          Err(error) => return Err(error),
        };
        if status.commit_ts != 0 {
          // The primary proves this region's write is durable; committing the
          // remaining regions stays safe.
          return Ok(());
        }
        // Uncommitted undetermined commit must not trigger outer regroup/replay.
        return Err(KvError::Conflict);
      }
      return Err(self.region_error(meta, error));
    }
    if let Some(error) = resp.error {
      return Err(Self::key_error(error));
    }
    self.record_write_byte(req.request_source.as_deref(), region_byte_cnt);
    self.record_write(
      req.request_source.as_deref(),
      resp.exec_details_v2.as_deref(),
    );
    Ok(())
  }

  /// Rolls back locks acquired in earlier regions and returns the original error.
  async fn abort_lock(
    &self,
    err: KvError,
    locked_li: &[Vec<u8>],
    start_ts: u64,
    for_update_ts: u64,
  ) -> KvError {
    if !locked_li.is_empty() {
      let _ = self
        .pessimistic_rollback(RollbackReq {
          key_li: locked_li.to_vec(),
          start_ts,
          for_update_ts,
          budget: TimeoutBudget::empty(),
          now: Instant::now(),
        })
        .await;
    }
    err
  }

  /// Scans one range under an explicit routing mode.
  ///
  /// Regions are resolved one at a time from the cursor, so a range spanning
  /// more regions than the cache capacity still completes instead of failing
  /// the `split_range` whole-range check.
  async fn scan_mode(&self, req: &ScanReq, mode: ReadMode) -> KvResult<PairLi> {
    if req.limit == 0 {
      return Ok(Vec::new());
    }
    let range = self.keyspace.pack_range(&req.begin, &req.end);
    let mut out = Vec::new();
    let mut cursor = range.start.clone();
    let mut regrouped = 0_u32;
    'region: while cursor < range.end {
      if out.len() >= req.limit as usize {
        break;
      }
      let meta = self.region_for_async(&cursor).await?;
      let region_end = clamp_region_end(&meta.end_key, &range.end);
      if region_end <= cursor {
        break;
      }
      let mut region_cursor = cursor.clone();
      loop {
        let taken = u32::try_from(out.len()).unwrap_or(u32::MAX);
        let remaining_limit = req.limit.saturating_sub(taken);
        if remaining_limit == 0 {
          break 'region;
        }
        let resp: kvrpcpb::ScanResponse = match self
          .kv_retry(
            KvRoute::new(&meta, req.ts, mode)
              .regroup()
              .at(&region_cursor),
            req.budget,
            req.now,
            |ctx| {
              let mut ctx = ctx.clone();
              ctx.busy_threshold_ms = req.busy_threshold_ms;
              ctx.not_fill_cache = req.not_fill_cache;
              ctx.request_source = req.request_source.to_string();
              tikvpb::batch_req::Cmd::Scan(kvrpcpb::ScanRequest {
                context: Some(ctx),
                start_key: region_cursor.clone(),
                limit: remaining_limit,
                version: req.ts,
                key_only: false,
                reverse: false,
                end_key: region_end.clone(),
                sample_step: 0,
              })
            },
            pick_scan,
          )
          .await
        {
          Ok(resp) => resp,
          Err(error) => {
            step_regroup(error, &mut regrouped)?;
            continue 'region;
          }
        };
        if let Some(error) = resp.region_error {
          step_regroup(self.region_error(&meta, error), &mut regrouped)?;
          continue 'region;
        }
        if let Some(error) = resp.error {
          match Self::key_error(error) {
            KvError::KeyLocked(lock) => {
              self
                .resolve_locked(&lock, req.budget, Instant::now())
                .await?;
              continue;
            }
            other => return Err(other),
          }
        }
        self.record_usage(Some(req.request_source.as_str()), None);
        let mut retry = false;
        let pair_cnt = resp.pair_li.len();
        for pair in resp.pair_li {
          if let Some(error) = pair.error {
            match Self::key_error(error) {
              KvError::KeyLocked(lock) => {
                self
                  .resolve_locked(&lock, req.budget, Instant::now())
                  .await?;
                retry = true;
                break;
              }
              other => return Err(other),
            }
          }
          let mut next_phys = pair.key.to_vec();
          next_phys.push(0);
          region_cursor = next_phys;
          out.push((
            self.keyspace.strip_key(&pair.key)?.to_vec(),
            pair.value.to_vec(),
          ));
        }
        if retry {
          continue;
        }
        if out.len() >= req.limit as usize {
          break 'region;
        }
        if (pair_cnt as u32) < remaining_limit || region_cursor >= region_end {
          break;
        }
      }
      if region_end >= range.end {
        break;
      }
      cursor = region_end;
    }
    Ok(out)
  }

  /// Scans one range in descending key order under an explicit routing mode.
  ///
  /// The upper region is located through `find_before` and every following
  /// step walks one region down, keeping only one region resident at a time.
  async fn scan_mode_reverse(&self, req: &ScanReq, mode: ReadMode) -> KvResult<PairLi> {
    if req.limit == 0 {
      return Ok(Vec::new());
    }
    let range = self.keyspace.pack_range(&req.begin, &req.end);
    if range.start >= range.end {
      return Ok(Vec::new());
    }
    let mut upper = range.end.clone();
    let mut out = Vec::new();
    let mut regrouped = 0_u32;
    'region: while range.start < upper {
      if out.len() >= req.limit as usize {
        break;
      }
      let Some(meta) = self.region_before_async(&upper, &range.start).await? else {
        break;
      };
      let region_lower = meta.start_key.clone().max(range.start.clone());
      let effective_upper = if meta.end_key.is_empty() || upper <= meta.end_key {
        upper.clone()
      } else {
        meta.end_key.clone()
      };
      let mut region_upper = effective_upper.clone();
      if region_upper <= region_lower {
        break;
      }
      loop {
        let taken = u32::try_from(out.len()).unwrap_or(u32::MAX);
        let remaining_limit = req.limit.saturating_sub(taken);
        if remaining_limit == 0 {
          break 'region;
        }
        let resp: kvrpcpb::ScanResponse = match self
          .kv_retry(
            KvRoute::new(&meta, req.ts, mode)
              .regroup()
              .at(&region_upper),
            req.budget,
            req.now,
            |ctx| {
              let mut ctx = ctx.clone();
              ctx.busy_threshold_ms = req.busy_threshold_ms;
              ctx.not_fill_cache = req.not_fill_cache;
              ctx.request_source = req.request_source.to_string();
              tikvpb::batch_req::Cmd::Scan(kvrpcpb::ScanRequest {
                context: Some(ctx),
                start_key: region_upper.clone(),
                limit: remaining_limit,
                version: req.ts,
                key_only: false,
                reverse: true,
                end_key: region_lower.clone(),
                sample_step: 0,
              })
            },
            pick_scan,
          )
          .await
        {
          Ok(resp) => resp,
          Err(error) => {
            step_regroup(error, &mut regrouped)?;
            continue 'region;
          }
        };
        if let Some(error) = resp.region_error {
          step_regroup(self.region_error(&meta, error), &mut regrouped)?;
          continue 'region;
        }
        if let Some(error) = resp.error {
          match Self::key_error(error) {
            KvError::KeyLocked(lock) => {
              self
                .resolve_locked(&lock, req.budget, Instant::now())
                .await?;
              continue;
            }
            other => return Err(other),
          }
        }
        self.record_usage(Some(req.request_source.as_str()), None);
        let mut retry = false;
        let pair_cnt = resp.pair_li.len();
        for pair in resp.pair_li {
          if let Some(error) = pair.error {
            match Self::key_error(error) {
              KvError::KeyLocked(lock) => {
                self
                  .resolve_locked(&lock, req.budget, Instant::now())
                  .await?;
                retry = true;
                break;
              }
              other => return Err(other),
            }
          }
          region_upper = pair.key.to_vec();
          out.push((
            self.keyspace.strip_key(&pair.key)?.to_vec(),
            pair.value.to_vec(),
          ));
        }
        if retry {
          continue;
        }
        if out.len() >= req.limit as usize {
          break 'region;
        }
        if (pair_cnt as u32) < remaining_limit || region_upper <= region_lower {
          break;
        }
      }
      upper = region_lower;
    }
    Ok(out)
  }

  /// Resolves the region holding keys below `upper`, walking forward one
  /// region at a time only when the cache does not already know it.
  async fn region_before_async(
    &self,
    upper: &[u8],
    lower: &[u8],
  ) -> KvResult<Option<Rc<RegionMeta>>> {
    if let Some(meta) = self.transport.cache().borrow().find_before(upper) {
      return Ok(Some(meta));
    }
    let mut cursor = lower.to_vec();
    let mut previous = None;
    while cursor.as_slice() < upper {
      let meta = self.region_for_async(&cursor).await?;
      if meta.start_key.as_slice() < upper
        && (meta.end_key.is_empty() || upper <= meta.end_key.as_slice())
      {
        return Ok(Some(meta));
      }
      let next = if meta.end_key.is_empty() {
        None
      } else {
        Some(meta.end_key.clone())
      };
      previous = Some(meta);
      let Some(next) = next else {
        break;
      };
      if next <= cursor || next.as_slice() >= upper {
        break;
      }
      cursor = next;
    }
    Ok(previous)
  }

  /// Runs one single-region coprocessor task with paging.
  async fn run_single_task(
    &self,
    req: &CoprReq,
    task: &CoprTask,
    out: &mut CoprBatch,
  ) -> KvResult<()> {
    let mut cursor = task.range.start.clone();
    let mut ramp = PagingRamp::new(req.paging_size, MAX_PAGING_SIZE);
    loop {
      // A page boundary or region split may land in a new region, so resolve
      // routing from `cursor` and clamp the range end to `meta.end_key`.
      let meta = self.region_for_async(&cursor).await?;
      let region_end = clamp_region_end(&meta.end_key, &task.range.end);
      let window = self.window(meta.store_id);
      let at = Instant::now();
      let permit = window
        .acquire_permit(req.budget, at, None)
        .await
        .map_err(KvError::from)?;
      let mut ctx = self.context(
        &meta,
        req.budget,
        at,
        ReadRoute::read(req.read_mode, req.start_ts),
      )?;
      ctx.busy_threshold_ms = req.busy_threshold_ms;
      ctx.not_fill_cache = req.not_fill_cache;
      ctx.request_source = req.request_source.to_string();
      let call = coprocessor::Request {
        context: Some(ctx),
        tp: req.req_type,
        data: req.dag_data.clone(),
        range_li: vec![coprocessor::KeyRange {
          start: cursor.clone(),
          end: region_end.clone(),
        }],
        is_cache_enabled: req.is_cache_enabled,
        cache_if_match_version: req.cache_if_match_version,
        start_ts: req.start_ts,
        schema_ver: 0,
        is_trace_enabled: false,
        paging_size: ramp.size(),
        task_li: Vec::new(),
        connection_id: 0,
        connection_alias: String::new(),
      };
      let (resp, effective_meta) = self
        .retry_copr(
          &meta,
          &call,
          ReadRoute::read(req.read_mode, req.start_ts),
          req.budget,
          at,
        )
        .await?;
      if resp.latest_bucket_version != 0 {
        self
          .transport
          .cache()
          .borrow_mut()
          .set_bucket_version(effective_meta.id, resp.latest_bucket_version);
      }
      if let Some(locked) = resp.locked.as_ref() {
        let lock = LockedKey::from_info(locked);
        self
          .resolve_locked(&lock, req.budget, Instant::now())
          .await?;
        continue;
      }
      if !resp.other_error.is_empty() {
        return Err(KvError::Coprocessor("tikv coprocessor failed"));
      }
      out.is_cache_hit |= resp.is_cache_hit;
      out.cache_last_version = out.cache_last_version.max(resp.cache_last_version);
      self.record_usage(
        Some(req.request_source.as_str()),
        resp.exec_details_v2.as_deref(),
      );
      sample_detail(
        out,
        resp.exec_details_v2.as_deref(),
        Some(req.request_source.as_str()),
      );
      if req.req_type == REQ_TYPE_ANALYZE {
        if !resp.data.is_empty() {
          out.raw_li.push(resp.data);
        }
      } else {
        decode_select(&mut out.row_li, &resp.data, &req.out_field_li)?;
      }
      let health = self
        .transport
        .health_score(effective_meta.store_id)
        .unwrap_or(1);
      out.slow_score = out
        .slow_score
        .max(i32::try_from(health).unwrap_or(i32::MAX));
      record_window(&window, out);
      drop(permit);
      let has_more_regions = !effective_meta.end_key.is_empty()
        && (task.range.end.is_empty() || effective_meta.end_key < task.range.end);
      match resp.range {
        Some(range)
          if ramp.size() != 0
            && range.end > cursor
            && (task.range.end.is_empty() || range.end < task.range.end) =>
        {
          cursor = range.end;
          // Grow the page size geometrically so a long range converges in
          // `O(log n)` round trips instead of `O(n / min_size)`.
          ramp.grow();
        }
        _ if has_more_regions && effective_meta.end_key > cursor => {
          cursor = effective_meta.end_key.clone();
        }
        _ => break,
      }
    }
    Ok(())
  }

  /// Runs exactly one coprocessor page of one region.
  ///
  /// Region errors go through the full retry matrix and a blocking lock is
  /// resolved before the page is replayed, but the cursor never advances past
  /// one page. The covered range is reported through [`CoprBatch::next_range`]
  /// so a stream can continue the same region on demand.
  async fn run_single_page(
    &self,
    req: &CoprReq,
    task: &CoprTask,
    out: &mut CoprBatch,
  ) -> KvResult<()> {
    let cursor = task.range.start.clone();
    loop {
      let meta = self.region_for_async(&cursor).await?;
      let region_end = clamp_region_end(&meta.end_key, &task.range.end);
      let window = self.window(meta.store_id);
      let at = Instant::now();
      let permit = window
        .acquire_permit(req.budget, at, None)
        .await
        .map_err(KvError::from)?;
      let mut ctx = self.context(
        &meta,
        req.budget,
        at,
        ReadRoute::read(req.read_mode, req.start_ts),
      )?;
      ctx.busy_threshold_ms = req.busy_threshold_ms;
      ctx.not_fill_cache = req.not_fill_cache;
      ctx.request_source = req.request_source.to_string();
      let call = coprocessor::Request {
        context: Some(ctx),
        tp: req.req_type,
        data: req.dag_data.clone(),
        range_li: vec![coprocessor::KeyRange {
          start: cursor.clone(),
          end: region_end.clone(),
        }],
        is_cache_enabled: req.is_cache_enabled,
        cache_if_match_version: req.cache_if_match_version,
        start_ts: req.start_ts,
        schema_ver: 0,
        is_trace_enabled: false,
        paging_size: req.paging_size,
        task_li: Vec::new(),
        connection_id: 0,
        connection_alias: String::new(),
      };
      let (resp, effective_meta) = self
        .retry_copr(
          &meta,
          &call,
          ReadRoute::read(req.read_mode, req.start_ts),
          req.budget,
          at,
        )
        .await?;
      if resp.latest_bucket_version != 0 {
        self
          .transport
          .cache()
          .borrow_mut()
          .set_bucket_version(effective_meta.id, resp.latest_bucket_version);
      }
      // A split moved the cursor into the right sibling and the cache still
      // points at the stale left half; evict it and route the page again.
      if !effective_meta.contains(&cursor) {
        self
          .transport
          .cache()
          .borrow_mut()
          .invalidate(effective_meta.id);
        drop(permit);
        continue;
      }
      if let Some(locked) = resp.locked.as_ref() {
        let lock = LockedKey::from_info(locked);
        self
          .resolve_locked(&lock, req.budget, Instant::now())
          .await?;
        drop(permit);
        continue;
      }
      if !resp.other_error.is_empty() {
        return Err(KvError::Coprocessor("tikv coprocessor failed"));
      }
      out.is_cache_hit |= resp.is_cache_hit;
      out.cache_last_version = out.cache_last_version.max(resp.cache_last_version);
      self.record_usage(
        Some(req.request_source.as_str()),
        resp.exec_details_v2.as_deref(),
      );
      sample_detail(
        out,
        resp.exec_details_v2.as_deref(),
        Some(req.request_source.as_str()),
      );
      if req.req_type == REQ_TYPE_ANALYZE {
        if !resp.data.is_empty() {
          out.raw_li.push(resp.data);
        }
      } else {
        decode_select(&mut out.row_li, &resp.data, &req.out_field_li)?;
      }
      let health = self
        .transport
        .health_score(effective_meta.store_id)
        .unwrap_or(1);
      out.slow_score = out
        .slow_score
        .max(i32::try_from(health).unwrap_or(i32::MAX));
      record_window(&window, out);
      drop(permit);
      let covered = resp.range.filter(|range| range.end > range.start);
      out.next_range = match covered {
        Some(range) if range.end > cursor => Some(range),
        // A split may move the requested key into the right sibling before the
        // page starts; report the region end as the covered prefix so the
        // stream re-routes instead of dropping the remainder.
        _ if effective_meta.end_key > cursor => Some(coprocessor::KeyRange {
          start: cursor,
          end: clamp_region_end(&effective_meta.end_key, &task.range.end),
        }),
        _ => None,
      };
      return Ok(());
    }
  }

  /// Sends store batches grouped per `store_id` with full split recovery.
  async fn run_store_batch(&self, req: &CoprReq) -> KvResult<CoprBatch> {
    let mut out = empty_copr_batch(req);
    let cfg = RetryCfg::default();
    let backoff = RetryBackoff::new(cfg);
    let mut remaining_li: Vec<coprocessor::KeyRange> =
      req.task_li.iter().map(|task| task.range.clone()).collect();
    let mut attempt = 0_u32;
    while !remaining_li.is_empty() {
      let mut store_group: StoreBatchMap = HashMap::new();
      for range in &remaining_li {
        let missing = self
          .transport
          .cache()
          .borrow()
          .split_range(&range.start, &range.end)
          .is_none();
        if missing {
          self.warm_range_async(&range.start, &range.end).await?;
        }
        let split_opt = self
          .transport
          .cache()
          .borrow()
          .split_range(&range.start, &range.end);
        let piece_li = match split_opt {
          Some(piece_li) if !piece_li.is_empty() => piece_li,
          _ => {
            let meta = self.region_for_async(&range.start).await?;
            let end = clamp_region_end(&meta.end_key, &range.end);
            vec![(meta, range.start.clone(), end)]
          }
        };
        for (meta, start, end) in piece_li {
          // Follower and stale reads must reach a replica, not always the
          // leader store, so group by the peer the read mode selected.
          let peer = meta.select_peer(req.read_mode, attempt as usize).copied();
          let store_id = peer.map_or(meta.store_id, |peer| peer.store_id);
          store_group.entry(store_id).or_default().push((
            meta,
            peer,
            coprocessor::KeyRange { start, end },
          ));
        }
      }
      if store_group.is_empty() {
        return Ok(out);
      }
      let mut next_remaining_li: Vec<coprocessor::KeyRange> = Vec::new();
      let mut retry_class: Option<RetryClass> = None;
      let mut last_err: Option<KvError> = None;
      let mut store_outcome_li = Vec::with_capacity(store_group.len());
      let mut route = ReadRoute::read(req.read_mode, req.start_ts);
      route.is_retry_request = attempt != 0;
      if store_group.len() <= 1 {
        for (store_id, entry_li) in store_group {
          let outcome = self
            .exec_one_store_batch(store_id, entry_li, req, route)
            .await;
          store_outcome_li.push(outcome);
        }
      } else {
        let mut handle_li = Vec::with_capacity(store_group.len());
        let class = copr_class(
          req.req_type,
          req.not_fill_cache,
          req.request_source.as_str(),
        );
        for (store_id, entry_li) in store_group {
          let client = self.clone();
          let req_cloned = req.clone();
          let spawn_entry_li = entry_li.clone();
          match try_spawn_local_in(class.group(), async move {
            client
              .exec_one_store_batch(store_id, spawn_entry_li, &req_cloned, route)
              .await
          }) {
            Ok(handle) => handle_li.push(handle),
            Err(_) => store_outcome_li.push(
              self
                .exec_one_store_batch(store_id, entry_li, req, route)
                .await,
            ),
          }
        }
        for handle in handle_li {
          match handle.await {
            Ok(outcome) => store_outcome_li.push(outcome),
            Err(_) => return Err(KvError::RegionError("store batch task failed")),
          }
        }
      }
      for (store_id, entry_li, result) in store_outcome_li {
        let resp = match result {
          Ok(resp) => resp,
          Err(
            error @ KvError::Grpc(GrpcError::Closed | GrpcError::Unavailable | GrpcError::Io(_)),
          ) => {
            retry_class = Some(RetryClass::TransientIo);
            last_err = Some(error);
            for entry in &entry_li {
              next_remaining_li.push(entry.2.clone());
            }
            continue;
          }
          Err(error) => return Err(error),
        };
        let window = self.window(store_id);
        let health = self.transport.health_score(store_id).unwrap_or(1);
        out.slow_score = out
          .slow_score
          .max(i32::try_from(health).unwrap_or(i32::MAX));
        let mut attempt_usage = AttemptUsage::default();
        // The main request carries task 0; its failure must not discard the
        // responses of the other tasks already executed by the same store.
        let mut main_failed = false;
        if let Some(error) = resp.region_error.as_ref()
          && let Some(first) = entry_li.first()
        {
          let class = classify_region_error(error);
          let mapped = self.region_error(&first.0, error.clone());
          if !class.is_retryable() {
            return Err(mapped);
          }
          retry_class = Some(class);
          last_err = Some(mapped);
          next_remaining_li.push(first.2.clone());
          main_failed = true;
        }
        if !main_failed {
          if let Some(locked) = resp.locked.as_ref() {
            let lock = LockedKey::from_info(locked);
            self
              .resolve_locked(&lock, req.budget, Instant::now())
              .await?;
            if let Some(first) = entry_li.first() {
              next_remaining_li.push(first.2.clone());
            }
            retry_class = Some(retry_class.unwrap_or(RetryClass::ServerIsBusy { backoff_ms: 0 }));
            main_failed = true;
          } else if !resp.other_error.is_empty() {
            return Err(KvError::Coprocessor("tikv store batch failed"));
          } else {
            attempt_usage.accumulate(
              Some(req.request_source.as_str()),
              resp.exec_details_v2.as_deref(),
            );
            sample_rtt(&mut out, resp.exec_details_v2.as_deref());
            out.cache_last_version = out.cache_last_version.max(resp.cache_last_version);
            if req.req_type == REQ_TYPE_ANALYZE {
              if !resp.data.is_empty() {
                out.raw_li.push(resp.data);
              }
            } else {
              decode_select(&mut out.row_li, &resp.data, &req.out_field_li)?;
            }
          }
        }
        if main_failed && resp.batch_response_li.is_empty() {
          attempt_usage.accept(&mut out.usage);
          self.add_usage(attempt_usage.value());
          record_window(&window, &mut out);
          continue;
        }
        for batch_resp in resp.batch_response_li {
          let task_index = usize::try_from(batch_resp.task_id).ok();
          let entry = task_index.and_then(|idx| entry_li.get(idx));
          if let Some(error) = batch_resp.region_error {
            let failing = entry
              .map(|entry| Rc::clone(&entry.0))
              .or_else(|| self.transport.cache().borrow().by_id(batch_resp.task_id))
              .ok_or(KvError::RegionError("region batch miss"))?;
            let class = classify_region_error(&error);
            let mapped = self.region_error(&failing, error);
            if !class.is_retryable() {
              return Err(mapped);
            }
            retry_class = Some(class);
            last_err = Some(mapped);
            if let Some(entry) = entry {
              next_remaining_li.push(entry.2.clone());
            }
            continue;
          }
          if let Some(locked) = batch_resp.locked.as_ref() {
            let lock = LockedKey::from_info(locked);
            self
              .resolve_locked(&lock, req.budget, Instant::now())
              .await?;
            retry_class = Some(retry_class.unwrap_or(RetryClass::ServerIsBusy { backoff_ms: 0 }));
            if let Some(entry) = entry {
              next_remaining_li.push(entry.2.clone());
            }
            continue;
          }
          if !batch_resp.other_error.is_empty() {
            return Err(KvError::Coprocessor("tikv store batch task failed"));
          }
          let details = batch_resp.exec_details_v2.as_deref();
          attempt_usage.accumulate(Some(req.request_source.as_str()), details);
          sample_rtt(&mut out, details);
          if req.req_type == REQ_TYPE_ANALYZE {
            if !batch_resp.data.is_empty() {
              out.raw_li.push(batch_resp.data);
            }
          } else {
            decode_select(&mut out.row_li, &batch_resp.data, &req.out_field_li)?;
          }
        }
        attempt_usage.accept(&mut out.usage);
        self.add_usage(attempt_usage.value());
        record_window(&window, &mut out);
      }
      if next_remaining_li.is_empty() {
        return Ok(out);
      }
      attempt = attempt.saturating_add(1);
      if attempt >= cfg.max_attempt {
        return Err(last_err.unwrap_or(KvError::RegionError("tikv store batch retry exhausted")));
      }
      let class = retry_class.unwrap_or(RetryClass::ServerIsBusy { backoff_ms: 0 });
      if let Some(delay) = backoff.delay(class, attempt, req.budget.remaining_dur(Instant::now())) {
        sleep(delay).await;
      } else if let Some(err) = last_err {
        return Err(err);
      }
      remaining_li = next_remaining_li;
    }
    Ok(out)
  }

  /// Executes one per-store batch request over the store pool with eviction on close.
  ///
  /// Task 0 travels in the main request (`context` + `range_li`) and tasks
  /// `1..N` in `task_li`, matching the TiDB wire shape; an empty main range
  /// would make TiKV acquire a redundant snapshot and run an empty DAG.
  async fn exec_one_store_batch(
    &self,
    store_id: u64,
    entry_li: Vec<StoreBatchEntry>,
    req: &CoprReq,
    route: ReadRoute,
  ) -> (u64, Vec<StoreBatchEntry>, KvResult<coprocessor::Response>) {
    let Some((head_meta, head_peer, head_range)) = entry_li.first() else {
      return (store_id, entry_li, Ok(coprocessor::Response::default()));
    };
    let task_li: Vec<coprocessor::StoreBatchTask> = entry_li
      .iter()
      .enumerate()
      .skip(1)
      .map(
        |(index, (task_meta, peer, range))| coprocessor::StoreBatchTask {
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

/// Decodes one keyspace response key, tolerating plain physical keys.
fn decode_region_key(raw: &[u8]) -> Vec<u8> {
  match decode_memcmp(raw) {
    Ok((decoded, _)) => decoded,
    Err(_) => raw.to_vec(),
  }
}

/// Rejects a multiplexed response of the wrong kind.
fn wrong_cmd<T>(_got: &'static str) -> KvResult<T> {
  Err(KvError::RegionError("unexpected batch command response"))
}

/// Extracts a `Get` response.
fn pick_get(cmd: tikvpb::batch_resp::Cmd) -> KvResult<kvrpcpb::GetResponse> {
  match cmd {
    tikvpb::batch_resp::Cmd::Get(resp) => Ok(resp),
    _ => wrong_cmd("get"),
  }
}

/// Extracts a `BatchGet` response.
fn pick_batch_get(cmd: tikvpb::batch_resp::Cmd) -> KvResult<kvrpcpb::BatchGetResponse> {
  match cmd {
    tikvpb::batch_resp::Cmd::BatchGet(resp) => Ok(resp),
    _ => wrong_cmd("batch get"),
  }
}

/// Extracts a `Scan` response.
fn pick_scan(cmd: tikvpb::batch_resp::Cmd) -> KvResult<kvrpcpb::ScanResponse> {
  match cmd {
    tikvpb::batch_resp::Cmd::Scan(resp) => Ok(resp),
    _ => wrong_cmd("scan"),
  }
}

/// Extracts a `Prewrite` response.
fn pick_prewrite(cmd: tikvpb::batch_resp::Cmd) -> KvResult<kvrpcpb::PrewriteResponse> {
  match cmd {
    tikvpb::batch_resp::Cmd::Prewrite(resp) => Ok(resp),
    _ => wrong_cmd("prewrite"),
  }
}

/// Extracts a `Commit` response.
fn pick_commit(cmd: tikvpb::batch_resp::Cmd) -> KvResult<kvrpcpb::CommitResponse> {
  match cmd {
    tikvpb::batch_resp::Cmd::Commit(resp) => Ok(resp),
    _ => wrong_cmd("commit"),
  }
}

/// Extracts a `BatchRollback` response.
fn pick_batch_rollback(cmd: tikvpb::batch_resp::Cmd) -> KvResult<kvrpcpb::BatchRollbackResponse> {
  match cmd {
    tikvpb::batch_resp::Cmd::BatchRollback(resp) => Ok(resp),
    _ => wrong_cmd("batch rollback"),
  }
}

/// Extracts a `PessimisticLock` response.
fn pick_pessimistic_lock(
  cmd: tikvpb::batch_resp::Cmd,
) -> KvResult<kvrpcpb::PessimisticLockResponse> {
  match cmd {
    tikvpb::batch_resp::Cmd::PessimisticLock(resp) => Ok(resp),
    _ => wrong_cmd("pessimistic lock"),
  }
}

/// Extracts a `PessimisticRollback` response.
fn pick_pessimistic_rollback(
  cmd: tikvpb::batch_resp::Cmd,
) -> KvResult<kvrpcpb::PessimisticRollbackResponse> {
  match cmd {
    tikvpb::batch_resp::Cmd::PessimisticRollback(resp) => Ok(resp),
    _ => wrong_cmd("pessimistic rollback"),
  }
}

/// Extracts a `TxnHeartBeat` response.
fn pick_txn_heartbeat(cmd: tikvpb::batch_resp::Cmd) -> KvResult<kvrpcpb::TxnHeartBeatResponse> {
  match cmd {
    tikvpb::batch_resp::Cmd::TxnHeartBeat(resp) => Ok(resp),
    _ => wrong_cmd("txn heartbeat"),
  }
}

/// Extracts a `Flush` response.
fn pick_flush(cmd: tikvpb::batch_resp::Cmd) -> KvResult<kvrpcpb::FlushResponse> {
  match cmd {
    tikvpb::batch_resp::Cmd::Flush(resp) => Ok(resp),
    _ => wrong_cmd("flush"),
  }
}

/// Extracts a `BufferBatchGet` response.
fn pick_buffer_batch_get(
  cmd: tikvpb::batch_resp::Cmd,
) -> KvResult<kvrpcpb::BufferBatchGetResponse> {
  match cmd {
    tikvpb::batch_resp::Cmd::BufferBatchGet(resp) => Ok(resp),
    _ => wrong_cmd("buffer batch get"),
  }
}

/// Extracts a `CheckTxnStatus` response.
fn pick_check_txn_status(
  cmd: tikvpb::batch_resp::Cmd,
) -> KvResult<kvrpcpb::CheckTxnStatusResponse> {
  match cmd {
    tikvpb::batch_resp::Cmd::CheckTxnStatus(resp) => Ok(resp),
    _ => wrong_cmd("check txn status"),
  }
}

/// Extracts a `CheckSecondaryLocks` response.
fn pick_check_secondary_locks(
  cmd: tikvpb::batch_resp::Cmd,
) -> KvResult<kvrpcpb::CheckSecondaryLocksResponse> {
  match cmd {
    tikvpb::batch_resp::Cmd::CheckSecondaryLocks(resp) => Ok(resp),
    _ => wrong_cmd("check secondary locks"),
  }
}

/// Extracts a `ResolveLock` response.
fn pick_resolve_lock(cmd: tikvpb::batch_resp::Cmd) -> KvResult<kvrpcpb::ResolveLockResponse> {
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
fn with_source(ctx: &kvrpcpb::Context, source: Option<&str>) -> kvrpcpb::Context {
  let mut ctx = ctx.clone();
  if let Some(source) = source {
    ctx.request_source = source.to_owned();
  }
  ctx
}

/// Usage accumulated by one store-batch attempt.
///
/// A retried attempt drops the value, so only the attempt whose rows reach the
/// caller contributes to the client and batch counters.
#[derive(Clone, Copy, Default)]
#[doc(hidden)]
pub(crate) struct AttemptUsage(RpcUsage);

impl AttemptUsage {
  /// Folds one task response into the attempt.
  #[inline]
  pub fn accumulate(
    &mut self,
    request_source: Option<&str>,
    details: Option<&kvrpcpb::ExecDetailsV2>,
  ) {
    self.0.accumulate(request_source, details);
  }

  /// Merges an accepted attempt into a running total.
  #[inline]
  pub fn accept(self, total: &mut RpcUsage) {
    total.add(self.0);
  }

  /// Counters of the accepted attempt.
  #[inline]
  pub const fn value(self) -> RpcUsage {
    self.0
  }
}

/// Copies RTT, usage counters and slow-score hints from one response.
fn sample_detail(
  out: &mut CoprBatch,
  details: Option<&kvrpcpb::ExecDetailsV2>,
  request_source: Option<&str>,
) {
  let Some(details) = details else {
    return;
  };
  out.usage.accumulate(request_source, Some(details));
  sample_rtt(out, Some(details));
}

/// Copies only the RTT hint, leaving usage to a caller-managed accumulator.
fn sample_rtt(out: &mut CoprBatch, details: Option<&kvrpcpb::ExecDetailsV2>) {
  let Some(time) = details.and_then(|details| details.time_detail_v2.as_ref()) else {
    return;
  };
  out.rtt_us = out.rtt_us.max(time.total_rpc_wall_time_ns / 1_000);
}

/// Applies one window sample from the response details.
fn record_window(window: &AdaptiveWindow, out: &mut CoprBatch) {
  let rtt_us = out.rtt_us;
  window.record_feedback(
    None,
    u32::try_from(out.slow_score.max(1)).unwrap_or(1),
    rtt_us,
  );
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

/// Combines the per-region `min_commit_ts` of one async-commit prewrite.
///
/// Async commit is global only when every region kept it: one region that
/// falls back to 2PC reports zero and must downgrade the whole transaction,
/// never be masked by the maximum of the remaining regions.
pub(crate) fn combined_min_commit_ts(resp_min_li: &[u64], use_async: bool) -> u64 {
  if !use_async || resp_min_li.contains(&0) {
    return 0;
  }
  resp_min_li.iter().copied().max().unwrap_or(0)
}

/// Classifies one region error into the shared retry matrix.
fn classify_region_error(error: &errorpb::Error) -> RetryClass {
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

/// Reads the status of one allegedly undetermined write from its primary.
///
/// Shared with tests so the `UndeterminedResult` recovery path can be verified
/// without a live TiKV cluster.
pub(crate) async fn verify_primary_with<B: KvClient>(
  backend: &B,
  primary: Vec<u8>,
  lock_ts: u64,
  budget: TimeoutBudget,
  now: Instant,
) -> KvResult<CheckTxnStatusResp> {
  let caller_start_ts = lock_ts.saturating_add(1);
  backend
    .check_txn_status(CheckTxnStatusReq {
      primary,
      lock_ts,
      caller_start_ts,
      current_ts: caller_start_ts,
      rollback_if_not_exist: false,
      resolving_pessimistic_lock: false,
      verify_is_primary: true,
      budget,
      now,
    })
    .await
}

/// Failure of one region-retried attempt.
pub(crate) enum RegionAttemptError {
  /// TiKV reported a region error that may be recovered and retried.
  Region(Box<errorpb::Error>),
  /// An idempotent request failed on a transient transport error.
  Transient(KvError),
  /// A client-side failure that must surface immediately.
  Fatal(KvError),
}

/// Maps a transport failure onto Fatal or Transient.
///
/// Only idempotent reads may be replayed after the connection disappeared;
/// a write may already have reached the server.
pub(crate) fn region_attempt_error(idempotent: bool, error: KvError) -> RegionAttemptError {
  let transient = idempotent
    && matches!(
      error,
      KvError::Grpc(GrpcError::Closed | GrpcError::Unavailable | GrpcError::Io(_))
    );
  if transient {
    RegionAttemptError::Transient(error)
  } else {
    RegionAttemptError::Fatal(error)
  }
}

/// Extracts the region error carried by one TiKV response.
trait RegionErrorView {
  /// Region error of this response, when any.
  fn region_error_ref(&self) -> Option<&errorpb::Error>;
}

macro_rules! impl_region_error_view {
  ($($resp:ty),* $(,)?) => {
    $(impl RegionErrorView for $resp {
      fn region_error_ref(&self) -> Option<&errorpb::Error> {
        self.region_error.as_deref()
      }
    })*
  };
}

impl_region_error_view!(
  kvrpcpb::GetResponse,
  kvrpcpb::BatchGetResponse,
  kvrpcpb::ScanResponse,
  kvrpcpb::PrewriteResponse,
  kvrpcpb::CommitResponse,
  kvrpcpb::BatchRollbackResponse,
  kvrpcpb::PessimisticLockResponse,
  kvrpcpb::PessimisticRollbackResponse,
  kvrpcpb::CheckSecondaryLocksResponse,
  kvrpcpb::CheckTxnStatusResponse,
  kvrpcpb::ResolveLockResponse,
  kvrpcpb::TxnHeartBeatResponse,
  kvrpcpb::FlushResponse,
  kvrpcpb::BufferBatchGetResponse,
);

/// Retries one attempt through [`run_with_retry`] while applying region errors
/// to the routing cache.
///
/// The attempt receives the refreshed [`RegionMeta`] of each round, so a
/// `NotLeader` or `EpochNotMatch` recovery is visible on the next call. The
/// loop stops at the attempt limit or the caller's [`TimeoutBudget`].
#[cfg(test)]
pub(crate) async fn run_region_retry<T, F, Fut, Refresh, RFut>(
  cache: &RefCell<LocalRegionCache>,
  meta: &RegionMeta,
  budget: TimeoutBudget,
  now: Instant,
  attempt: F,
  refresh: Refresh,
) -> KvResult<T>
where
  F: FnMut(RegionMeta) -> Fut,
  Fut: Future<Output = Result<T, RegionAttemptError>>,
  Refresh: Fn(Vec<u8>) -> RFut,
  RFut: Future<Output = KvResult<RegionMeta>>,
{
  run_region_retry_mode(
    cache,
    RetryTarget {
      meta,
      budget,
      now,
      regroup_on_split: false,
      retry_key: None,
    },
    attempt,
    refresh,
  )
  .await
}

/// Inner retry loop optionally surfacing split/epoch errors to regroup callers.
async fn run_region_retry_mode<T, F, Fut, Refresh, RFut>(
  cache: &RefCell<LocalRegionCache>,
  target: RetryTarget<'_>,
  mut attempt: F,
  refresh: Refresh,
) -> KvResult<T>
where
  F: FnMut(RegionMeta) -> Fut,
  Fut: Future<Output = Result<T, RegionAttemptError>>,
  Refresh: Fn(Vec<u8>) -> RFut,
  RFut: Future<Output = KvResult<RegionMeta>>,
{
  let RetryTarget {
    meta,
    budget,
    now: _now,
    regroup_on_split,
    retry_key,
  } = target;
  let cfg = RetryCfg::default();
  let current = RefCell::new(meta.clone());
  let outcome = run_with_retry(cfg, budget, None, Instant::now, || {
    let meta_now = current.borrow().clone();
    let current_ref = &current;
    let refresh_ref = &refresh;
    let fut = attempt(meta_now.clone());
    async move {
      match fut.await {
        Ok(value) => Ok(value),
        Err(RegionAttemptError::Fatal(error)) => Err(RetryFailure::new(RetryClass::Fatal, error)),
        Err(RegionAttemptError::Transient(error)) => {
          Err(RetryFailure::new(RetryClass::TransientIo, error))
        }
        Err(RegionAttemptError::Region(error)) => {
          let is_split = error.epoch_not_match.is_some() || error.key_not_in_region.is_some();
          let class = classify_region_error(&error);
          let _ = recover_region_error(&mut cache.borrow_mut(), &meta_now, &error);
          let lookup_key = retry_key.unwrap_or(meta_now.start_key.as_slice());
          let cached = {
            let guard = cache.borrow();
            guard
              .by_id(meta_now.id)
              .filter(|meta| meta.contains(lookup_key))
              .or_else(|| guard.find(lookup_key))
          };
          let next = match cached {
            Some(next) => Some(next),
            // The error invalidated the entry without an inline replacement;
            // ask PD for fresh metadata instead of retrying a stale region.
            None => match refresh_ref(
              retry_key.map_or_else(|| meta_now.start_key.clone(), <[u8]>::to_vec),
            )
            .await
            {
              Ok(meta) => Some(Rc::new(meta)),
              Err(error) => {
                return Err(RetryFailure::new(RetryClass::Fatal, error));
              }
            },
          };
          if let Some(next) = next {
            *current_ref.borrow_mut() = (*next).clone();
          }
          if regroup_on_split && is_split {
            return Err(RetryFailure::new(
              RetryClass::Fatal,
              KvError::RegionError("region split needs regroup"),
            ));
          }
          if !class.is_retryable() {
            return Err(RetryFailure::new(
              RetryClass::Fatal,
              KvError::RegionError("region error"),
            ));
          }
          Err(RetryFailure::new(
            class,
            KvError::RegionError("tikv region error"),
          ))
        }
      }
    }
  })
  .await;
  match outcome {
    Ok(value) => Ok(value),
    Err(KvError::Flow(FlowError::Timeout(kind))) => Err(KvError::Timeout(kind)),
    Err(error) => Err(error),
  }
}

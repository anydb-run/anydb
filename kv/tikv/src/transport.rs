//! Single-core shared TiKV transport and lightweight per-keyspace views.
//!
//! One [`TiKvTransport`] owns all per-core connection pools, `BatchCmdMux`
//! streams, PD client, TSO micro-batcher, region cache, adaptive concurrency
//! windows and store health feedback. Multiple [`KeyspaceHandle`] views share
//! one transport across engines (`_sys`, `_pg`, `_valkey`, etc.) while keeping
//! per-keyspace prefix isolation and independent [`RpcUsage`] billing.

use std::{
  cell::{Cell, RefCell},
  rc::Rc,
  time::Instant,
};

use anydb_base::{KeyspaceId, KeyspaceLayout, KeyspaceSlot, TimeoutBudget};
use anydb_flow::{AdaptiveWindow, WindowCfg};
use anydb_grpc::{BatchCmdMux, GrpcChannel, GrpcError, H2Cfg, sched::install_default_share};
use anydb_kv_proto::{kvrpcpb::HealthFeedback, metapb, path, tikvpb};
use ihash::{HashMap, HashMapExt};
use prost::Message;

use crate::{
  backend::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, CoprReq, DestroyReq, FlushReq, GetReq, HeartbeatReq, KvClient,
    KvIdentity, PairLi, PessimisticReq, PessimisticResp, PrewriteReq, PrewriteResp, ResolveLockReq,
    RollbackReq, Route, ScanReq, ValueLi,
  },
  cdc::GrpcCdcSource,
  copr::CoprBatch,
  error::{KvError, KvResult},
  keyspace::{KeyspaceCodec, resolve_keyspace_layout},
  lock::ResolvedLockCache,
  pd::{PdClient, TsoBatcher},
  real::TiKvClient,
  region::{LocalRegionCache, RegionMeta, SingleFlight},
  txn::{MutationEntry, TiKvTxn, TxnCfg},
  usage::RpcUsage,
};

/// Per-store connection pool entry.
pub(crate) struct StoreConn {
  /// Channel of the store.
  pub(crate) channel: Rc<GrpcChannel>,
  /// Multiplexed small-RPC stream, when it could be opened.
  pub(crate) mux: Option<Rc<BatchCmdMux>>,
}

/// Pool of per-store connections resolved lazily from PD or the local list.
type StoreMap = HashMap<u64, Rc<StoreConn>>;

/// Adaptive per-store concurrency windows.
type WindowMap = HashMap<u64, Rc<AdaptiveWindow>>;

struct TransportInner {
  cluster_id: u64,
  cache: RefCell<LocalRegionCache>,
  channel: Rc<GrpcChannel>,
  h2_cfg: H2Cfg,
  addr: Option<String>,
  /// Whether the bootstrap channel was evicted and must not be reused.
  bootstrap_dead: Cell<bool>,
  store_map: RefCell<StoreMap>,
  store_li: RefCell<Vec<metapb::Store>>,
  tso_batcher: RefCell<Option<TsoBatcher<Rc<PdClient>>>>,
  pd: RefCell<Option<Rc<PdClient>>>,
  flight: SingleFlight<Rc<RegionMeta>>,
  window_map: RefCell<WindowMap>,
  health_map: RefCell<HashMap<u64, u32>>,
  resolved_cache: RefCell<ResolvedLockCache>,
  peer_cursor: Cell<usize>,
  keyspace_map: RefCell<HashMap<KeyspaceSlot, KeyspaceCodec>>,
  store_flight: SingleFlight<Rc<StoreConn>>,
}

/// Single-core shared TiKV cluster transport.
#[derive(Clone)]
pub struct TiKvTransport {
  inner: Rc<TransportInner>,
}

impl TiKvTransport {
  /// Wraps one connected bootstrap channel.
  pub fn new(channel: GrpcChannel, cluster_id: u64) -> Self {
    Self::from_channel(channel, cluster_id, None)
  }

  /// Internal constructor preserving an optional bootstrap address.
  ///
  /// The foreground scheduling weight is installed once per core so OLTP work
  /// keeps priority over GC, CDC and bulk scans spawned by the same transport.
  fn from_channel(channel: GrpcChannel, cluster_id: u64, addr: Option<String>) -> Self {
    let _ = install_default_share();
    let h2_cfg = channel.cfg();
    Self {
      inner: Rc::new(TransportInner {
        cluster_id,
        cache: RefCell::new(LocalRegionCache::default()),
        channel: Rc::new(channel),
        h2_cfg,
        addr,
        bootstrap_dead: Cell::new(false),
        store_map: RefCell::new(HashMap::new()),
        store_li: RefCell::new(Vec::new()),
        tso_batcher: RefCell::new(None),
        pd: RefCell::new(None),
        flight: SingleFlight::new(),
        window_map: RefCell::new(HashMap::new()),
        health_map: RefCell::new(HashMap::new()),
        resolved_cache: RefCell::new(ResolvedLockCache::new()),
        peer_cursor: Cell::new(0),
        keyspace_map: RefCell::new(HashMap::new()),
        store_flight: SingleFlight::new(),
      }),
    }
  }

  /// Connects directly to one TiKV store endpoint.
  pub async fn connect(addr: &str, cluster_id: u64, cfg: H2Cfg) -> KvResult<Self> {
    let (host, port) = split_addr(addr)?;
    let channel = GrpcChannel::connect(host, port, cfg).await?;
    Ok(Self::from_channel(
      channel,
      cluster_id,
      Some(addr.to_owned()),
    ))
  }

  /// Discovers stores via PD, connects to the first live store and wires TSO/PD state.
  pub async fn connect_pd(pd: Rc<PdClient>, h2_cfg: H2Cfg) -> KvResult<Self> {
    let store_li = pd.get_all_store().await?;
    let first = store_li
      .iter()
      .find(|store| store.state == metapb::StoreState::Up as i32 && !store.address.is_empty())
      .or_else(|| store_li.iter().find(|store| !store.address.is_empty()))
      .ok_or(KvError::RegionError("no live store addresses from PD"))?;
    let transport = Self::connect(&first.address, pd.cluster_id(), h2_cfg).await?;
    let batcher = TsoBatcher::new(Rc::clone(&pd));
    Ok(
      transport
        .with_store_li(store_li)
        .with_tso_batcher(batcher)
        .with_pd(pd),
    )
  }

  /// Installs the PD TSO batcher owned by the same core.
  pub fn with_tso_batcher(self, batcher: TsoBatcher<Rc<PdClient>>) -> Self {
    *self.inner.tso_batcher.borrow_mut() = Some(batcher);
    self
  }

  /// Installs the PD client used to refresh region metadata and keyspaces.
  pub fn with_pd(self, pd: Rc<PdClient>) -> Self {
    *self.inner.pd.borrow_mut() = Some(pd);
    self
  }

  /// Installs the live store list used by routing and range destruction.
  pub fn with_store_li(self, store_li: Vec<metapb::Store>) -> Self {
    *self.inner.store_li.borrow_mut() = store_li;
    self
  }

  /// Resolves every requested keyspace slot through PD and caches the codecs locally.
  pub async fn resolve_layout(
    &self,
    layout: &KeyspaceLayout,
    slot_li: &[KeyspaceSlot],
    auto_create: bool,
  ) -> KvResult<Vec<(KeyspaceSlot, KeyspaceCodec)>> {
    let pd = self
      .pd()
      .ok_or(KvError::InvalidKeyspace("tikv transport has no PD client"))?;
    let resolved_li = resolve_keyspace_layout(pd.as_ref(), layout, slot_li, auto_create).await?;
    let mut map = self.inner.keyspace_map.borrow_mut();
    for (slot, codec) in &resolved_li {
      map.insert(*slot, codec.clone());
    }
    Ok(resolved_li)
  }

  /// Registers one pre-resolved keyspace codec for `slot`.
  pub fn register_keyspace(&self, slot: KeyspaceSlot, codec: KeyspaceCodec) {
    self.inner.keyspace_map.borrow_mut().insert(slot, codec);
  }

  /// Looks up the cached keyspace codec of `slot`.
  pub fn keyspace_for(&self, slot: KeyspaceSlot) -> Option<KeyspaceCodec> {
    self.inner.keyspace_map.borrow().get(&slot).cloned()
  }

  /// Builds a [`TiKvClient`] sharing this transport and bound to `keyspace`.
  pub fn client_for(&self, keyspace: KeyspaceCodec) -> TiKvClient {
    TiKvClient::from_transport(self.clone(), keyspace)
  }

  /// Builds a lightweight [`KeyspaceHandle`] for a previously registered `slot`.
  pub fn handle(&self, slot: KeyspaceSlot) -> KvResult<KeyspaceHandle> {
    let codec = self.keyspace_for(slot).ok_or(KvError::InvalidKeyspace(
      "keyspace slot is not registered on transport",
    ))?;
    Ok(self.handle_with(slot, codec))
  }

  /// Builds a lightweight [`KeyspaceHandle`] for `slot` using an explicit `codec`.
  pub fn handle_with(&self, slot: KeyspaceSlot, codec: KeyspaceCodec) -> KeyspaceHandle {
    KeyspaceHandle::new(slot, self.client_for(codec))
  }

  /// Cluster identifier reported by PD.
  #[inline]
  pub fn cluster_id(&self) -> u64 {
    self.inner.cluster_id
  }

  /// HTTP/2 configuration reused for every lazily opened store channel.
  #[inline]
  pub fn h2_cfg(&self) -> H2Cfg {
    self.inner.h2_cfg
  }

  /// Primary bootstrap gRPC channel opened for this transport.
  #[inline]
  pub fn grpc_channel(&self) -> Rc<GrpcChannel> {
    Rc::clone(&self.inner.channel)
  }

  /// Installed PD client, when configured.
  #[inline]
  pub fn pd(&self) -> Option<Rc<PdClient>> {
    self.inner.pd.borrow().clone()
  }

  /// Shared single-core region metadata cache.
  #[inline]
  pub fn cache(&self) -> &RefCell<LocalRegionCache> {
    &self.inner.cache
  }

  /// Number of currently pooled store connections.
  #[inline]
  pub fn store_conn_cnt(&self) -> usize {
    self.inner.store_map.borrow().len()
  }

  /// Latest `HealthFeedback.slow_score` observed from `store_id`.
  #[inline]
  pub fn health_score(&self, store_id: u64) -> Option<u32> {
    self.inner.health_map.borrow().get(&store_id).copied()
  }

  /// Whether `self` and `other` share the exact same underlying transport instance.
  #[inline]
  pub fn same_transport(&self, other: &Self) -> bool {
    Rc::ptr_eq(&self.inner, &other.inner)
  }

  /// Clones the installed TSO micro-batcher without holding a `RefCell` borrow.
  #[inline]
  pub(crate) fn tso_batcher(&self) -> Option<TsoBatcher<Rc<PdClient>>> {
    self.inner.tso_batcher.borrow().clone()
  }

  /// Snapshots the live store list without holding a `RefCell` borrow across awaits.
  #[inline]
  pub(crate) fn store_li_snapshot(&self) -> Vec<metapb::Store> {
    self.inner.store_li.borrow().clone()
  }

  /// Advances and returns the round-robin peer cursor.
  #[inline]
  pub(crate) fn next_peer_cursor(&self) -> usize {
    let cur = self.inner.peer_cursor.get();
    self.inner.peer_cursor.set(cur.wrapping_add(1));
    cur
  }

  /// Single-flight deduplicator for region refreshes.
  #[inline]
  pub(crate) fn flight(&self) -> &SingleFlight<Rc<RegionMeta>> {
    &self.inner.flight
  }

  /// Shared cache of resolved lock outcomes.
  #[inline]
  pub(crate) fn resolved_cache(&self) -> &RefCell<ResolvedLockCache> {
    &self.inner.resolved_cache
  }

  /// Returns the adaptive window of one store.
  pub(crate) fn window(&self, store_id: u64) -> Rc<AdaptiveWindow> {
    if let Some(window) = self.inner.window_map.borrow().get(&store_id) {
      return Rc::clone(window);
    }
    let window = Rc::new(AdaptiveWindow::new(WindowCfg::new()));
    self
      .inner
      .window_map
      .borrow_mut()
      .insert(store_id, Rc::clone(&window));
    window
  }

  /// Records the latest `slow_score` reported by `store_id`.
  #[inline]
  pub(crate) fn record_health(&self, store_id: u64, slow_score: u32) {
    self
      .inner
      .health_map
      .borrow_mut()
      .insert(store_id, slow_score);
  }

  /// Drops a pooled connection whose transport is no longer usable.
  ///
  /// Evicting the connection that wraps the bootstrap channel marks that
  /// channel dead, so a later reconnect opens a fresh one instead of handing
  /// the failed bootstrap channel back to the store.
  pub(crate) fn evict_store(&self, store_id: u64) {
    let removed = self.inner.store_map.borrow_mut().remove(&store_id);
    if removed.is_some_and(|conn| Rc::ptr_eq(&conn.channel, &self.inner.channel)) {
      self.inner.bootstrap_dead.set(true);
    }
    // The startup snapshot may advertise an address that already moved; drop
    // it so the next connect resolves the store through PD instead of
    // reconnecting to the dead endpoint.
    self
      .inner
      .store_li
      .borrow_mut()
      .retain(|store| store.id != store_id);
    self.inner.health_map.borrow_mut().remove(&store_id);
  }

  /// Returns the pooled connection of one store.
  ///
  /// The bootstrap channel is reused only while it is alive and the store
  /// resolves to the same address. Once evicted, the store is reconnected from
  /// its real address; a different store always gets its own connection instead
  /// of silently sending its requests to the wrong node.
  pub(crate) async fn store_conn(&self, store_id: u64) -> KvResult<Rc<StoreConn>> {
    let cached = {
      let map = self.inner.store_map.borrow();
      map
        .get(&store_id)
        .map(|conn| (Rc::clone(conn), conn.channel.is_usable()))
    };
    if let Some((conn, usable)) = cached {
      if usable {
        return Ok(conn);
      }
      // A channel that saw a GOAWAY or a transport failure must not be handed
      // back to the next call; drop it and reconnect through the single-flight
      // gate below.
      self.evict_store(store_id);
    }
    // Coalesce concurrent misses: only the leader opens a TCP socket and a
    // multiplexed stream, every follower shares its result.
    let key = store_id.to_le_bytes();
    if let Some(receiver) = self.inner.store_flight.wait(&key) {
      return match receiver.await {
        Ok(Ok(conn)) => Ok(conn),
        _ => Err(KvError::RegionError("store connection failed")),
      };
    }
    let result = self.open_store_conn(store_id).await;
    let payload = match &result {
      Ok(conn) => Ok(Rc::clone(conn)),
      Err(_) => Err("store connection failed"),
    };
    self.inner.store_flight.complete(&key, payload);
    result
  }

  /// Opens one store connection outside the single-flight gate.
  async fn open_store_conn(&self, store_id: u64) -> KvResult<Rc<StoreConn>> {
    if let Some(conn) = self.inner.store_map.borrow().get(&store_id) {
      return Ok(Rc::clone(conn));
    }
    if !self.inner.bootstrap_dead.get()
      && self.inner.addr.is_none()
      && self.inner.store_li.borrow().is_empty()
      && self.inner.pd.borrow().is_none()
    {
      let conn = Rc::new(StoreConn {
        channel: Rc::clone(&self.inner.channel),
        mux: BatchCmdMux::open(&self.inner.channel).ok().map(Rc::new),
      });
      self
        .inner
        .store_map
        .borrow_mut()
        .insert(store_id, Rc::clone(&conn));
      return Ok(conn);
    }
    let addr = self.store_addr(store_id).await?;
    if let Some(conn) = self.inner.store_map.borrow().get(&store_id) {
      return Ok(Rc::clone(conn));
    }
    let conn = match addr {
      Some(addr)
        if !self.inner.bootstrap_dead.get()
          && self
            .inner
            .addr
            .as_ref()
            .is_some_and(|known| known.as_str() == addr) =>
      {
        StoreConn {
          channel: Rc::clone(&self.inner.channel),
          mux: BatchCmdMux::open(&self.inner.channel).ok().map(Rc::new),
        }
      }
      Some(addr) => {
        let (host, port) = split_addr(&addr)?;
        let channel = GrpcChannel::connect(host, port, self.inner.h2_cfg).await?;
        let mux = BatchCmdMux::open(&channel).ok().map(Rc::new);
        StoreConn {
          channel: Rc::new(channel),
          mux,
        }
      }
      None => {
        return Err(KvError::RegionError("store has no resolvable address"));
      }
    };
    let conn = Rc::new(conn);
    self
      .inner
      .store_map
      .borrow_mut()
      .insert(store_id, Rc::clone(&conn));
    Ok(conn)
  }

  /// Resolves the advertised address of one store.
  ///
  /// PD is authoritative: the startup snapshot can predate a store restart or
  /// address change, so it is only a fallback for a transport without PD.
  async fn store_addr(&self, store_id: u64) -> KvResult<Option<String>> {
    let pd = self.pd();
    if let Some(pd) = pd.as_ref()
      && let Some(store) = pd.get_store(store_id).await?
      && !store.address.is_empty()
    {
      return Ok(Some(store.address));
    }
    if let Some(addr) = self
      .inner
      .store_li
      .borrow()
      .iter()
      .find(|store| store.id == store_id)
      .map(|store| store.address.clone())
    {
      return Ok(Some(addr));
    }
    if self.inner.store_li.borrow().is_empty() && pd.is_none() {
      return Ok(self.inner.addr.clone());
    }
    Ok(None)
  }

  /// Sends one KV command through the target store's `BatchCmdMux`.
  ///
  /// Falls back to a unary call on the pooled channel when the multiplexed
  /// stream is unavailable, so a mocked or single-endpoint deployment still
  /// works without opening a second socket.
  pub(crate) async fn kv_call<Resp, Pick>(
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
    let path = cmd_path(&cmd);
    let idempotent = matches!(
      &cmd,
      tikvpb::batch_req::Cmd::Get(_)
        | tikvpb::batch_req::Cmd::BatchGet(_)
        | tikvpb::batch_req::Cmd::Scan(_)
        | tikvpb::batch_req::Cmd::BufferBatchGet(_)
    );
    let now = Instant::now();
    let window = self.window(store_id);
    let conn = self.store_conn(store_id).await?;
    if let Some(mux) = conn.mux.as_ref().filter(|mux| mux.is_usable()) {
      let batch = tikvpb::BatchReq {
        cmd: Some(cmd.clone()),
      };
      match mux.submit(batch, budget, now).await {
        Ok(resp) => {
          self.observe_feedback(store_id, &window, mux.health_feedback());
          let cmd = resp
            .cmd
            .ok_or(KvError::RegionError("empty batch command response"))?;
          return pick(cmd);
        }
        // A deadline is authoritative: retrying a unary call would outlive the
        // caller's budget.
        Err(GrpcError::Timeout(kind)) => return Err(KvError::Timeout(kind)),
        // Only reads may be replayed on the unary path. A write may already
        // have reached the server, so falling back would duplicate it.
        Err(error) => {
          if is_conn_gone(&error) {
            self.evict_store(store_id);
          }
          if !idempotent {
            return Err(error.into());
          }
          return self.unary_fallback(store_id, path, cmd, budget, now).await;
        }
      }
    }
    self.unary_fallback(store_id, path, cmd, budget, now).await
  }

  /// Replays one request on the pooled unary channel, cloning only here.
  async fn unary_fallback<Resp: Message + Default>(
    &self,
    store_id: u64,
    path: &'static str,
    cmd: tikvpb::batch_req::Cmd,
    budget: TimeoutBudget,
    now: Instant,
  ) -> KvResult<Resp> {
    let conn = self.store_conn(store_id).await?;
    let result = match cmd {
      tikvpb::batch_req::Cmd::Get(req) => conn.channel.unary(path, &req, budget, now).await,
      tikvpb::batch_req::Cmd::BatchGet(req) => conn.channel.unary(path, &req, budget, now).await,
      tikvpb::batch_req::Cmd::Scan(req) => conn.channel.unary(path, &req, budget, now).await,
      tikvpb::batch_req::Cmd::BufferBatchGet(req) => {
        conn.channel.unary(path, &req, budget, now).await
      }
      tikvpb::batch_req::Cmd::Prewrite(req) => conn.channel.unary(path, &req, budget, now).await,
      tikvpb::batch_req::Cmd::Commit(req) => conn.channel.unary(path, &req, budget, now).await,
      tikvpb::batch_req::Cmd::BatchRollback(req) => {
        conn.channel.unary(path, &req, budget, now).await
      }
      tikvpb::batch_req::Cmd::ResolveLock(req) => conn.channel.unary(path, &req, budget, now).await,
      tikvpb::batch_req::Cmd::PessimisticLock(req) => {
        conn.channel.unary(path, &req, budget, now).await
      }
      tikvpb::batch_req::Cmd::PessimisticRollback(req) => {
        conn.channel.unary(path, &req, budget, now).await
      }
      tikvpb::batch_req::Cmd::CheckTxnStatus(req) => {
        conn.channel.unary(path, &req, budget, now).await
      }
      tikvpb::batch_req::Cmd::TxnHeartBeat(req) => {
        conn.channel.unary(path, &req, budget, now).await
      }
      tikvpb::batch_req::Cmd::CheckSecondaryLocks(req) => {
        conn.channel.unary(path, &req, budget, now).await
      }
      tikvpb::batch_req::Cmd::Flush(req) => conn.channel.unary(path, &req, budget, now).await,
      _ => Err(GrpcError::Protocol("batch command has no unary method")),
    };
    if let Err(error) = &result
      && is_conn_gone(error)
    {
      self.evict_store(store_id);
    }
    result.map_err(Into::into)
  }

  /// Applies only a feedback sample whose sequence number is newer.
  fn observe_feedback(
    &self,
    store_id: u64,
    window: &Rc<AdaptiveWindow>,
    feedback: Option<HealthFeedback>,
  ) {
    let Some(feedback) = feedback else {
      return;
    };
    let seq = feedback.feedback_seq_no;
    let score = u32::try_from(feedback.slow_score.max(1)).unwrap_or(1);
    // The window owns the sequence deduplication, so a cached snapshot is
    // applied once per connection.
    window.record_feedback((seq != 0).then_some(seq), score, 0);
    self.record_health(store_id, score);
  }
}

/// Lightweight per-engine view sharing one underlying [`TiKvTransport`].
#[derive(Clone)]
pub struct KeyspaceHandle {
  slot: KeyspaceSlot,
  client: TiKvClient,
}

impl KeyspaceHandle {
  /// Wraps a slot and its transport-backed client.
  #[inline]
  pub(crate) const fn new(slot: KeyspaceSlot, client: TiKvClient) -> Self {
    Self { slot, client }
  }

  /// Logical engine/system slot bound to this view.
  #[inline]
  pub const fn slot(&self) -> KeyspaceSlot {
    self.slot
  }

  /// API v2 keyspace identifier bound to this view.
  #[inline]
  pub const fn keyspace_id(&self) -> KeyspaceId {
    self.client.keyspace_id()
  }

  /// Shared transport backing this handle.
  #[inline]
  pub const fn transport(&self) -> &TiKvTransport {
    self.client.transport()
  }

  /// Borrowed keyspace-scoped [`TiKvClient`].
  #[inline]
  pub const fn client(&self) -> &TiKvClient {
    &self.client
  }

  /// Unwraps the inner keyspace-scoped [`TiKvClient`].
  #[inline]
  pub fn into_client(self) -> TiKvClient {
    self.client
  }

  /// Billing counters accumulated for this keyspace handle.
  #[inline]
  pub fn usage(&self) -> RpcUsage {
    self.client.usage()
  }

  /// Billing counters since the previous call, resetting them.
  #[inline]
  pub fn take_usage(&self) -> RpcUsage {
    self.client.take_usage()
  }

  /// Starts a transaction bound to this handle's keyspace.
  pub async fn begin_txn(&self, cfg: TxnCfg, budget: TimeoutBudget) -> KvResult<TiKvTxn> {
    TiKvTxn::begin(self.client.clone(), cfg, budget).await
  }

  /// Starts a transaction bound to this handle's keyspace at an explicit `start_ts`.
  pub async fn begin_txn_at(
    &self,
    cfg: TxnCfg,
    budget: TimeoutBudget,
    start_ts: u64,
  ) -> KvResult<TiKvTxn> {
    TiKvTxn::begin_at(self.client.clone(), cfg, budget, start_ts).await
  }

  /// Opens a multiplexed `EventFeedV2` source over this handle's shared transport.
  ///
  /// Every engine keyspace (`_sys`, `_pg`, `_mariadb`, `_oracle`, `_valkey`)
  /// reuses the same HTTP/2 channel and PD cluster identity, so subscribing to
  /// five keyspaces costs one connection instead of five.
  pub fn cdc_source(&self) -> GrpcCdcSource {
    GrpcCdcSource::new(self.client.grpc_channel(), self.client.cluster_id())
      .with_kv(self.client.clone())
  }
}

impl KvIdentity for KeyspaceHandle {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.client.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.client.cluster_id()
  }
}

impl KvClient for KeyspaceHandle {
  async fn tso(&self) -> KvResult<u64> {
    self.client.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<ValueLi> {
    self.client.get(req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<PairLi> {
    self.client.scan(req).await
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<PairLi> {
    self.client.scan_reverse(req).await
  }

  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    self.client.prewrite(req).await
  }

  async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
    self.client.commit(req).await
  }

  async fn rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.client.rollback(req).await
  }

  async fn pessimistic_lock(&self, req: PessimisticReq) -> KvResult<PessimisticResp> {
    self.client.pessimistic_lock(req).await
  }

  async fn pessimistic_rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.client.pessimistic_rollback(req).await
  }

  async fn check_secondary_lock(&self, req: CheckSecondaryReq) -> KvResult<CheckSecondaryResp> {
    self.client.check_secondary_lock(req).await
  }

  async fn check_txn_status(&self, req: CheckTxnStatusReq) -> KvResult<CheckTxnStatusResp> {
    self.client.check_txn_status(req).await
  }

  async fn resolve_lock(&self, req: ResolveLockReq) -> KvResult<()> {
    self.client.resolve_lock(req).await
  }

  async fn heartbeat(&self, req: HeartbeatReq) -> KvResult<u64> {
    self.client.heartbeat(req).await
  }

  async fn flush(&self, req: FlushReq) -> KvResult<()> {
    self.client.flush(req).await
  }

  async fn buffer_get(&self, req: BufferGetReq) -> KvResult<ValueLi> {
    self.client.buffer_get(req).await
  }

  async fn get_store_safe_ts(
    &self,
    store_id: u64,
    start: &[u8],
    end: &[u8],
    budget: TimeoutBudget,
    now: Instant,
  ) -> KvResult<u64> {
    self
      .client
      .get_store_safe_ts(store_id, start, end, budget, now)
      .await
  }

  async fn coprocessor(&self, req: CoprReq) -> KvResult<CoprBatch> {
    self.client.coprocessor(req).await
  }

  async fn destroy_range(&self, req: DestroyReq) -> KvResult<()> {
    self.client.destroy_range(req).await
  }

  fn route(&self, start: &[u8], end: &[u8]) -> Vec<Route> {
    self.client.route(start, end)
  }

  fn uses_encoded_plan(&self) -> bool {
    self.client.uses_encoded_plan()
  }

  fn window(&self, store_id: u64) -> Rc<anydb_flow::AdaptiveWindow> {
    self.client.window(store_id)
  }

  async fn warm_range(&self, start: &[u8], end: &[u8]) -> KvResult<()> {
    self.client.warm_range(start, end).await
  }

  fn region_cnt(&self, route_li: &[MutationEntry]) -> usize {
    self.client.region_cnt(route_li)
  }

  async fn warm_region_cnt(&self, route_li: &[MutationEntry]) -> KvResult<usize> {
    self.client.warm_region_cnt(route_li).await
  }
}

/// Splits `host:port`.
pub(crate) fn split_addr(addr: &str) -> KvResult<(&str, u16)> {
  let (host, port) = addr
    .rsplit_once(':')
    .ok_or(KvError::RegionError("address must be host:port"))?;
  let port = port
    .parse::<u16>()
    .map_err(|_| KvError::RegionError("address port is invalid"))?;
  Ok((host, port))
}

/// Whether a transport failure means the pooled connection is gone.
#[inline]
pub(crate) fn is_conn_gone(error: &GrpcError) -> bool {
  matches!(error, GrpcError::Closed | GrpcError::Io(_))
}

/// gRPC path of one multiplexed command, used by the unary fallback.
fn cmd_path(cmd: &tikvpb::batch_req::Cmd) -> &'static str {
  match cmd {
    tikvpb::batch_req::Cmd::Get(_) => path::tikv::KV_GET,
    tikvpb::batch_req::Cmd::Scan(_) => path::tikv::KV_SCAN,
    tikvpb::batch_req::Cmd::Prewrite(_) => path::tikv::KV_PREWRITE,
    tikvpb::batch_req::Cmd::Commit(_) => path::tikv::KV_COMMIT,
    tikvpb::batch_req::Cmd::BatchGet(_) => path::tikv::KV_BATCH_GET,
    tikvpb::batch_req::Cmd::BatchRollback(_) => path::tikv::KV_BATCH_ROLLBACK,
    tikvpb::batch_req::Cmd::ResolveLock(_) => path::tikv::KV_RESOLVE_LOCK,
    tikvpb::batch_req::Cmd::PessimisticLock(_) => path::tikv::KV_PESSIMISTIC_LOCK,
    tikvpb::batch_req::Cmd::PessimisticRollback(_) => path::tikv::KV_PESSIMISTIC_ROLLBACK,
    tikvpb::batch_req::Cmd::CheckTxnStatus(_) => path::tikv::KV_CHECK_TXN_STATUS,
    tikvpb::batch_req::Cmd::TxnHeartBeat(_) => path::tikv::KV_TXN_HEART_BEAT,
    tikvpb::batch_req::Cmd::CheckSecondaryLocks(_) => path::tikv::KV_CHECK_SECONDARY_LOCKS,
    tikvpb::batch_req::Cmd::Flush(_) => path::tikv::KV_FLUSH,
    tikvpb::batch_req::Cmd::BufferBatchGet(_) => path::tikv::KV_BUFFER_BATCH_GET,
    _ => path::tikv::KV_GET,
  }
}

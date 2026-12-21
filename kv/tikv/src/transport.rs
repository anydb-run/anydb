//! Single-core shared TiKV transport and lightweight per-keyspace clients.
//!
//! One [`TiKvTransport`] owns all per-core connection pools, `BatchCmdMux`
//! streams, PD client, TSO micro-batcher, region cache, adaptive concurrency
//! windows and store health feedback. Multiple [`TiKvClient`] views share one
//! transport across engines (`_sys`, `_pg`, `_valkey`, etc.) while keeping
//! per-keyspace prefix isolation and independent billing counters.

use std::{
  borrow::Cow,
  cell::{Cell, RefCell},
  rc::{Rc, Weak},
  time::Instant,
};

use anydb_base::{
  AdaptiveWindow, KeyspaceId, KeyspaceLayout, KeyspaceSlot, SingleFlight, TimeoutBudget,
  TimeoutKind, WindowCfg,
};
use anydb_grpc::{BatchCmdMux, GrpcChannel, GrpcError, H2Cfg, sched::install_default_share};
use anydb_kv_proto::{coprocessor, kvrpcpb::HealthFeedback, metapb, path, pdpb, tikvpb};
use hio::{
  chan::oneshot::OneshotRx,
  sync::{AbortToken, mpsc},
  time::timeout_at,
};
use ihash::{HashMap, HashMapExt};
use prost::Message;

use crate::{
  backend::{HeartbeatReq, KvTxnRpc},
  copr::CoprCacheCfg,
  error::{KvError, KvResult},
  keyspace::{KeyspaceCodec, resolve_keyspace_layout},
  pd::{PdClient, TsoAlloc, TsoBatcher, TsoCfg, TsoSource},
  real::TiKvClient,
  region::{
    DEFAULT_REGION_CAPACITY, LocalRegionCache, MESH_L1_REGION_CAPACITY,
    MESH_L2_SHARD_CAPACITY, RegionRouteMesh, build_region_mesh_endpoints, clear_region_mesh,
    current_region_mesh,
  },
  txn::{HeartbeatSend, HubCore, TxnHeartbeatHub, spawn_driver},
};

#[path = "pd/tso_mesh.rs"]
mod tso_mesh;

use self::tso_mesh::{
  TSO_MESH_RING_CAP, TsoMeshSource, build_tso_mesh_endpoints, clear_tso_mesh, current_tso_mesh,
};

/// Largest coprocessor payload multiplexed in a `BatchCommands` frame.
const COPR_MUX_MAX_BYTE_CNT: usize = 4 * 1024 * 1024;

/// Per-store connection pool entry.
pub(crate) struct StoreConn {
  /// Channel of the store.
  pub(crate) channel: Rc<GrpcChannel>,
  /// Multiplexed small-RPC stream of the store.
  pub(crate) mux: Rc<BatchCmdMux>,
}

/// Pool of per-store connections resolved lazily from PD or the local list.
type StoreMap = HashMap<u64, Rc<StoreConn>>;

/// Adaptive per-store concurrency windows.
type WindowMap = HashMap<u64, Rc<AdaptiveWindow>>;

/// TSO source owned by one transport: direct for the single-core path or the
/// lock-free worker endpoint for a node-level mesh worker core.
enum TsoSourceKind {
  Direct(Rc<PdClient>),
  Mesh(TsoMeshSource),
}

impl TsoSource for TsoSourceKind {
  async fn tso_batch(&self, count: u32) -> KvResult<TsoAlloc> {
    match self {
      Self::Direct(pd) => pd.tso_batch(count).await,
      Self::Mesh(source) => source.tso_batch(count).await,
    }
  }

  fn try_enqueue_tso_batch(
    &self,
    count: u32,
  ) -> Option<KvResult<mpsc::Receiver<KvResult<TsoAlloc>>>> {
    match self {
      Self::Direct(pd) => TsoSource::try_enqueue_tso_batch(pd, count),
      Self::Mesh(_) => None,
    }
  }

  fn try_enqueue_tso_batch_oneshot(&self, count: u32) -> Option<OneshotRx<KvResult<TsoAlloc>>> {
    match self {
      Self::Direct(_) => None,
      Self::Mesh(source) => source.try_enqueue_tso_batch_oneshot(count),
    }
  }
}

/// Node mesh service starter closure run on the Infra core.
pub type MeshStarter = Box<dyn FnOnce(Rc<PdClient>, AbortToken) + Send>;
/// Node mesh installer closure run on a SQL worker core.
pub type MeshInstaller = Box<dyn FnOnce() + Send>;
/// Pair of Infra service starter and SQL worker installers.
pub type NodeMeshEndpoints = (MeshStarter, Vec<MeshInstaller>);

/// PD facade exposed by a transport: node-mesh workers route region queries
/// over SPSC while standalone transports call their local PD client.
pub struct PdFacade {
  local: Rc<PdClient>,
  region_mesh: Option<Rc<RegionRouteMesh>>,
}

impl PdFacade {
  /// Sends one bounded `QueryRegion` lookup through the node route mesh.
  pub async fn query_region_with(
    &self,
    req: pdpb::QueryRegionRequest,
    budget: TimeoutBudget,
  ) -> KvResult<pdpb::QueryRegionResponse> {
    if let Some(mesh) = &self.region_mesh {
      mesh.query_region_with(req, budget).await
    } else {
      self.local.query_region_with(req, budget).await
    }
  }

  /// Sends one default-budget `QueryRegion` lookup.
  pub async fn query_region(
    &self,
    req: pdpb::QueryRegionRequest,
  ) -> KvResult<pdpb::QueryRegionResponse> {
    if let Some(mesh) = &self.region_mesh {
      mesh.query_region_with(req, TimeoutBudget::empty()).await
    } else {
      self.local.query_region(req).await
    }
  }

  /// Scans regions through this transport's local PD connection.
  pub async fn scan_region(
    &self,
    start: &[u8],
    end: &[u8],
    limit: i32,
  ) -> KvResult<Vec<pdpb::PdRegion>> {
    self.local.scan_region(start, end, limit).await
  }

  /// Lists live stores through this transport's local PD connection.
  pub async fn get_all_store(&self) -> KvResult<Vec<metapb::Store>> {
    self.local.get_all_store().await
  }

  /// Loads one store through this transport's local PD connection.
  pub async fn get_store(&self, store_id: u64) -> KvResult<Option<metapb::Store>> {
    self.local.get_store(store_id).await
  }
}

struct TransportInner {
  cluster_id: u64,
  cache: RefCell<LocalRegionCache>,
  channel: Rc<GrpcChannel>,
  h2_cfg: H2Cfg,
  /// Address of the bootstrap channel, used to reuse it for its own store.
  ///
  /// Store resolution itself always comes from PD; this address only avoids
  /// opening a second socket to the same endpoint.
  bootstrap_addr: Option<String>,
  store_map: RefCell<StoreMap>,
  tso_batcher: TsoBatcher<TsoSourceKind>,
  tso_cfg: TsoCfg,
  pd: Rc<PdClient>,
  pd_facade: PdFacade,
  flight: SingleFlight<Vec<u8>>,
  window_map: RefCell<WindowMap>,
  health_map: RefCell<HashMap<u64, u32>>,
  peer_cursor: Cell<usize>,
  keyspace_map: RefCell<HashMap<KeyspaceSlot, KeyspaceCodec>>,
  store_flight: SingleFlight<u64>,
  copr_cache_cfg: Cell<CoprCacheCfg>,
  /// Per-keyspace heartbeat registries owned by this transport.
  heartbeat_state_map: RefCell<HashMap<KeyspaceId, Rc<HubCore>>>,
}

impl Drop for TransportInner {
  fn drop(&mut self) {
    for core in self.heartbeat_state_map.borrow().values() {
      core.close();
    }
  }
}

/// Weakly references [`TransportInner`] so the heartbeat driver never forms an
/// `Rc` cycle back to the transport it serves.
#[derive(Clone)]
struct WeakKvSender {
  weak: Weak<TransportInner>,
  keyspace: KeyspaceCodec,
  slot: Option<KeyspaceSlot>,
}

impl HeartbeatSend for WeakKvSender {
  async fn send_heartbeat(&self, req: HeartbeatReq) -> KvResult<u64> {
    let Some(inner) = self.weak.upgrade() else {
      return Err(KvError::RegionError("transport closed"));
    };
    let transport = TiKvTransport { inner };
    let client = TiKvClient::from_transport_clean(transport, self.keyspace.clone(), self.slot);
    KvTxnRpc::heartbeat(&client, req).await
  }
}

/// Single-core shared TiKV cluster transport.
#[derive(Clone)]
pub struct TiKvTransport {
  inner: Rc<TransportInner>,
}

impl TiKvTransport {
  /// Wraps one connected bootstrap channel and the PD state of its cluster.
  ///
  /// Every store address is resolved through PD, so a moved store is followed
  /// instead of being pinned to a startup snapshot. `bootstrap_addr` only lets
  /// the same endpoint reuse the bootstrap socket instead of opening a second
  /// one.
  pub fn from_pd(
    pd: Rc<PdClient>,
    channel: Rc<GrpcChannel>,
    bootstrap_addr: Option<String>,
  ) -> Self {
    let tso_cfg = pd.tso_cfg();
    Self::from_pd_with_cfg(pd, channel, bootstrap_addr, tso_cfg)
  }

  /// Wraps one connected bootstrap channel with an explicit TSO configuration.
  pub fn from_pd_with_cfg(
    pd: Rc<PdClient>,
    channel: Rc<GrpcChannel>,
    bootstrap_addr: Option<String>,
    tso_cfg: TsoCfg,
  ) -> Self {
    let _ = install_default_share();
    let h2_cfg = channel.cfg();
    let cluster_id = pd.cluster_id();
    pd.set_tso_cfg(tso_cfg);
    let tso_source = match current_tso_mesh() {
      Some(source) => TsoSourceKind::Mesh(source),
      None => TsoSourceKind::Direct(Rc::clone(&pd)),
    };
    let batcher = TsoBatcher::with_cfg(tso_source, tso_cfg);
    let region_mesh = current_region_mesh();
    let cache_cap = if region_mesh.is_some() {
      MESH_L1_REGION_CAPACITY
    } else {
      DEFAULT_REGION_CAPACITY
    };
    let cache = LocalRegionCache::new_with_mesh(cache_cap, region_mesh.clone());
    let pd_facade = PdFacade {
      local: Rc::clone(&pd),
      region_mesh,
    };
    Self {
      inner: Rc::new(TransportInner {
        cluster_id,
        cache: RefCell::new(cache),
        channel,
        h2_cfg,
        bootstrap_addr,
        store_map: RefCell::new(HashMap::new()),
        tso_batcher: batcher,
        tso_cfg,
        pd,
        pd_facade,
        flight: SingleFlight::new(),
        window_map: RefCell::new(HashMap::new()),
        health_map: RefCell::new(HashMap::new()),
        peer_cursor: Cell::new(0),
        keyspace_map: RefCell::new(HashMap::new()),
        store_flight: SingleFlight::new(),
        copr_cache_cfg: Cell::new(CoprCacheCfg::DEFAULT),
        heartbeat_state_map: RefCell::new(HashMap::new()),
      }),
    }
  }

  /// Discovers stores via PD, connects to the first live store and wires TSO/PD state.
  pub async fn connect_pd(pd: Rc<PdClient>, h2_cfg: H2Cfg) -> KvResult<Self> {
    let tso_cfg = pd.tso_cfg();
    Self::connect_pd_with_cfg(pd, h2_cfg, tso_cfg).await
  }

  /// Discovers stores via PD, connects to the first live store with explicit TSO configuration.
  pub async fn connect_pd_with_cfg(
    pd: Rc<PdClient>,
    h2_cfg: H2Cfg,
    tso_cfg: TsoCfg,
  ) -> KvResult<Self> {
    let store_li = pd.get_all_store().await?;
    let first = store_li
      .iter()
      .find(|store| store.state == metapb::StoreState::Up as i32 && !store.address.is_empty())
      .or_else(|| store_li.iter().find(|store| !store.address.is_empty()))
      .ok_or(KvError::RegionError("no live store addresses from PD"))?;
    let addr = first.address.clone();
    let auth = parse_addr(&addr)?;
    let channel = Rc::new(GrpcChannel::connect(auth.host(), auth.port(), h2_cfg).await?);
    Ok(Self::from_pd_with_cfg(pd, channel, Some(addr), tso_cfg))
  }

  /// Resolves every requested keyspace slot through PD and caches the codecs locally.
  pub async fn resolve_layout(
    &self,
    layout: &KeyspaceLayout,
    slot_li: &[KeyspaceSlot],
    auto_create: bool,
  ) -> KvResult<Vec<(KeyspaceSlot, KeyspaceCodec)>> {
    let pd = Rc::clone(&self.inner.pd);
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
  ///
  /// The client inherits the slot under which the same codec was registered,
  /// when it was registered at all.
  pub fn client_for(&self, keyspace: KeyspaceCodec) -> TiKvClient {
    let slot = self
      .inner
      .keyspace_map
      .borrow()
      .iter()
      .find(|(_, registered)| **registered == keyspace)
      .map(|(slot, _)| *slot);
    TiKvClient::from_transport(self.clone(), keyspace).with_slot(slot)
  }

  /// Builds a [`TiKvClient`] for a previously registered `slot`.
  pub fn client_for_slot(&self, slot: KeyspaceSlot) -> KvResult<TiKvClient> {
    let codec = self.keyspace_for(slot).ok_or(KvError::InvalidKeyspace(
      "keyspace slot is not registered on transport",
    ))?;
    Ok(self.client_for_slot_with(slot, codec))
  }

  /// Builds a [`TiKvClient`] for `slot` using an explicit `codec`.
  pub fn client_for_slot_with(&self, slot: KeyspaceSlot, codec: KeyspaceCodec) -> TiKvClient {
    self.client_for(codec).with_slot(Some(slot))
  }

  /// Allocates one timestamp through the transport's single TSO micro-batcher.
  pub async fn tso(&self) -> KvResult<u64> {
    self.inner.tso_batcher.tso().await
  }

  /// Builds node-level TSO mesh endpoints for `worker_cnt` SQL worker cores.
  ///
  /// The returned starter closure must run on the Infra core; each installer
  /// installs one worker endpoint before that worker's transport is built.
  pub fn build_tso_mesh(
    worker_cnt: usize,
    ring_cap: usize,
  ) -> KvResult<NodeMeshEndpoints> {
    build_tso_mesh_endpoints(worker_cnt, ring_cap)
  }

  /// Builds node-level region route mesh endpoints for `worker_cnt` SQL cores.
  pub fn build_region_mesh(worker_cnt: usize) -> KvResult<NodeMeshEndpoints> {
    build_region_mesh_endpoints(worker_cnt, MESH_L2_SHARD_CAPACITY)
  }

  /// Clears all node-level mesh endpoints installed on the calling core.
  pub fn clear_node_meshes() {
    clear_tso_mesh();
    clear_region_mesh();
  }

  /// Default SPSC ring depth used by node-level TSO aggregation.
  pub const fn tso_mesh_ring_cap() -> usize {
    TSO_MESH_RING_CAP
  }

  /// TSO pipeline configuration shared by this transport and its batcher.
  #[inline]
  pub fn tso_cfg(&self) -> TsoCfg {
    self.inner.tso_cfg
  }

  /// Client-side coprocessor cache configuration inherited by new clients.
  #[inline]
  pub fn copr_cache_cfg(&self) -> CoprCacheCfg {
    self.inner.copr_cache_cfg.get()
  }

  /// Sets the client-side coprocessor cache configuration inherited by new clients.
  #[must_use]
  pub fn with_copr_cache_cfg(self, cfg: CoprCacheCfg) -> Self {
    self.inner.copr_cache_cfg.set(cfg);
    self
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

  /// PD facade of this cluster, routing node-mesh workers over SPSC.
  #[inline]
  pub fn pd(&self) -> &PdFacade {
    &self.inner.pd_facade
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

  /// Number of per-keyspace heartbeat hubs currently registered on this transport.
  #[doc(hidden)]
  #[inline]
  pub fn heartbeat_hub_cnt(&self) -> usize {
    self.inner.heartbeat_state_map.borrow().len()
  }

  /// Returns the per-keyspace heartbeat hub backed by a clean uncancelled client.
  pub(crate) fn heartbeat_hub(
    &self,
    keyspace: &KeyspaceCodec,
    slot: Option<KeyspaceSlot>,
  ) -> Rc<TxnHeartbeatHub<TiKvClient>> {
    let keyspace_id = keyspace.id();
    let core = {
      let mut map = self.inner.heartbeat_state_map.borrow_mut();
      if let Some(existing) = map.get(&keyspace_id) {
        Rc::clone(existing)
      } else {
        let weak = Rc::downgrade(&self.inner);
        let ks = keyspace.clone();
        let core = HubCore::new(Rc::new(move |core_rc| {
          let sender = WeakKvSender {
            weak: Weak::clone(&weak),
            keyspace: ks.clone(),
            slot,
          };
          spawn_driver(sender, core_rc)
        }));
        map.insert(keyspace_id, Rc::clone(&core));
        core
      }
    };
    let clean_client = TiKvClient::from_transport_clean(self.clone(), keyspace.clone(), slot);
    Rc::new(TxnHeartbeatHub::from_core(core, clean_client))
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
  pub(crate) fn flight(&self) -> &SingleFlight<Vec<u8>> {
    &self.inner.flight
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
  /// Only the connection and its health feedback are evicted; the next call
  /// resolves the store address from PD again.
  pub(crate) fn evict_store(&self, store_id: u64) {
    self.inner.store_map.borrow_mut().remove(&store_id);
    self.inner.health_map.borrow_mut().remove(&store_id);
  }

  /// Returns the pooled connection of one store.
  ///
  /// The bootstrap channel is reused only while it is alive and the store
  /// resolves to the same address. Once evicted, the store is reconnected from
  /// its real address; a different store always gets its own connection instead
  /// of silently sending its requests to the wrong node.
  pub(crate) async fn store_conn(&self, store_id: u64) -> KvResult<Rc<StoreConn>> {
    if let Some(conn) = self.cached_store_conn(store_id) {
      return Ok(conn);
    }
    // Coalesce concurrent misses: only the leader opens a TCP socket and a
    // multiplexed stream, every follower waits and re-reads the pool. The
    // leader guard of `SingleFlight` wakes followers even when the leader is
    // cancelled, so a dropped connect can never strand them.
    let Some(_lead) = self.inner.store_flight.enter(store_id) else {
      self.inner.store_flight.wait(&store_id).await;
      return self
        .cached_store_conn(store_id)
        .ok_or(KvError::RegionError("store connection failed"));
    };
    self.open_store_conn(store_id).await
  }

  /// Reuses one pooled connection while its transport is still usable.
  fn cached_store_conn(&self, store_id: u64) -> Option<Rc<StoreConn>> {
    let cached = {
      let map = self.inner.store_map.borrow();
      map
        .get(&store_id)
        .map(|conn| (Rc::clone(conn), conn.channel.is_usable()))
    };
    match cached {
      Some((conn, true)) => Some(conn),
      Some((_, false)) => {
        // A channel that saw a GOAWAY or a transport failure must not be handed
        // back to the next call; drop it and reconnect through the gate.
        self.evict_store(store_id);
        None
      }
      None => None,
    }
  }

  /// Resolves one store connection under the caller's budget.
  ///
  /// Opening a TCP socket and its HTTP/2 handshake can stall on an
  /// unresponsive store, so the connect is bounded by the same deadline as
  /// the command it serves.
  pub(crate) async fn store_conn_within(
    &self,
    store_id: u64,
    budget: TimeoutBudget,
  ) -> KvResult<Rc<StoreConn>> {
    match budget.effective_deadline() {
      Some(deadline) => timeout_at(deadline, self.store_conn(store_id))
        .await
        .map_err(|_| {
          KvError::Timeout(budget.expired_kind_or_default(Instant::now(), TimeoutKind::Statement))
        })?,
      None => self.store_conn(store_id).await,
    }
  }

  /// Replaces the dead multiplexed stream of one pooled connection.
  ///
  /// The channel itself is still usable, so rebuilding the mux keeps the
  /// store on the coalesced batch path.
  fn rebuild_mux(&self, store_id: u64, conn: &Rc<StoreConn>) -> KvResult<Rc<StoreConn>> {
    let mux = BatchCmdMux::open(&conn.channel)?;
    let fresh = Rc::new(StoreConn {
      channel: Rc::clone(&conn.channel),
      mux: Rc::new(mux),
    });
    self
      .inner
      .store_map
      .borrow_mut()
      .insert(store_id, Rc::clone(&fresh));
    Ok(fresh)
  }

  /// Opens one store connection outside the single-flight gate.
  async fn open_store_conn(&self, store_id: u64) -> KvResult<Rc<StoreConn>> {
    if let Some(conn) = self.inner.store_map.borrow().get(&store_id) {
      return Ok(Rc::clone(conn));
    }
    let addr = self
      .store_addr(store_id)
      .await?
      .ok_or(KvError::RegionError("store has no resolvable address"))?;
    if let Some(conn) = self.inner.store_map.borrow().get(&store_id) {
      return Ok(Rc::clone(conn));
    }
    let conn = if self
      .inner
      .bootstrap_addr
      .as_ref()
      .is_some_and(|known| known.as_str() == addr)
      && self.inner.channel.is_usable()
    {
      StoreConn {
        channel: Rc::clone(&self.inner.channel),
        mux: Rc::new(BatchCmdMux::open(&self.inner.channel)?),
      }
    } else {
      let auth = parse_addr(&addr)?;
      let channel = GrpcChannel::connect(auth.host(), auth.port(), self.inner.h2_cfg).await?;
      let mux = BatchCmdMux::open(&channel)?;
      StoreConn {
        channel: Rc::new(channel),
        mux: Rc::new(mux),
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

  /// Resolves the advertised address of one store from PD.
  ///
  /// PD is the only authority: a store that moved or restarted is followed
  /// instead of being pinned to the snapshot captured at startup.
  async fn store_addr(&self, store_id: u64) -> KvResult<Option<String>> {
    Ok(
      self
        .inner
        .pd
        .get_store(store_id)
        .await?
        .map(|store| store.address)
        .filter(|addr| !addr.is_empty()),
    )
  }

  /// Sends one KV command through the target store's `BatchCmdMux`.
  ///
  /// The command is moved into the frame on every path, so no RPC clones its
  /// request payload. A broken stream only evicts the pooled connection; the
  /// caller's region retry logic replays the request on a fresh one.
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
    let now = Instant::now();
    let window = self.window(store_id);
    let conn = self.store_conn_within(store_id, budget).await?;
    let conn = if conn.mux.is_usable() {
      conn
    } else {
      self.rebuild_mux(store_id, &conn)?
    };
    let mux = Rc::clone(&conn.mux);
    let batch = tikvpb::BatchReq { cmd: Some(cmd) };
    match mux.submit(batch, budget, now).await {
      Ok(resp) => {
        self.observe_feedback(store_id, &window, mux.health_feedback());
        let cmd = resp
          .cmd
          .ok_or(KvError::RegionError("empty batch command response"))?;
        pick(cmd)
      }
      Err(GrpcError::Timeout(kind)) => Err(KvError::Timeout(kind)),
      Err(error) => {
        if is_conn_gone(&error) {
          self.evict_store(store_id);
        }
        Err(error.into())
      }
    }
  }

  /// Sends one coprocessor RPC over the store mux unless its single packet
  /// exceeds the multiplexed frame budget, in which case the unary stream is
  /// kept so an oversized streaming page cannot monopolize the shared queue.
  pub(crate) async fn copr_call(
    &self,
    store_id: u64,
    request: coprocessor::Request,
    budget: TimeoutBudget,
    now: Instant,
  ) -> KvResult<coprocessor::Response> {
    if request.encoded_len() <= COPR_MUX_MAX_BYTE_CNT {
      return self
        .kv_call(
          store_id,
          tikvpb::batch_req::Cmd::Coprocessor(request),
          pick_copr_resp,
          budget,
        )
        .await;
    }
    let conn = self.store_conn_within(store_id, budget).await?;
    match conn
      .channel
      .unary::<coprocessor::Request, coprocessor::Response>(
        path::tikv::COPROCESSOR,
        &request,
        budget,
        now,
      )
      .await
    {
      Ok(resp) => Ok(resp),
      Err(error) => {
        if is_conn_gone(&error) {
          self.evict_store(store_id);
        }
        Err(error.into())
      }
    }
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

/// Extracts a coprocessor response from a multiplexed batch reply.
fn pick_copr_resp(cmd: tikvpb::batch_resp::Cmd) -> KvResult<coprocessor::Response> {
  match cmd {
    tikvpb::batch_resp::Cmd::Coprocessor(resp) => Ok(resp),
    _ => Err(KvError::RegionError("unexpected batch command response")),
  }
}

/// Parses one endpoint, tolerating a client URL with a scheme.
///
/// Every store and PD address goes through the same parser so a malformed
/// host, a zero port or userinfo is rejected before any socket is opened.
pub(crate) fn parse_addr(addr: &str) -> KvResult<hio_req::SmolAuth> {
  let raw = if addr.contains("://") {
    Cow::Borrowed(addr)
  } else {
    Cow::Owned(format!("http://{addr}"))
  };
  let (auth, _) =
    hio_req::parse_url(&raw).map_err(|_| KvError::RegionError("address must be host:port"))?;
  Ok(auth)
}

/// Whether a transport failure means the pooled connection is gone.
#[inline]
pub(crate) fn is_conn_gone(error: &GrpcError) -> bool {
  matches!(error, GrpcError::Closed | GrpcError::Io(_))
}

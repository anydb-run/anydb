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
  rc::Rc,
  time::Instant,
};

use anydb_base::{
  AdaptiveWindow, KeyspaceLayout, KeyspaceSlot, TimeoutBudget, TimeoutKind, WindowCfg,
};
use anydb_grpc::{BatchCmdMux, GrpcChannel, GrpcError, H2Cfg, sched::install_default_share};
use anydb_kv_proto::{kvrpcpb::HealthFeedback, metapb, path, tikvpb};
use hio::time::timeout_at;
use ihash::{HashMap, HashMapExt};
use prost::Message;

use crate::{
  error::{KvError, KvResult},
  keyspace::{KeyspaceCodec, resolve_keyspace_layout},
  pd::{PdClient, TsoBatcher},
  real::{TiKvClient, store_version_supports_shared_lock},
  region::{LocalRegionCache, RegionMeta, SingleFlight},
};

/// Per-store connection pool entry.
pub(crate) struct StoreConn {
  /// Channel of the store.
  pub(crate) channel: Rc<GrpcChannel>,
  /// Multiplexed small-RPC stream, when it could be opened.
  pub(crate) mux: Option<Rc<BatchCmdMux>>,
}

/// Clears one in-flight store connection when its leader is cancelled.
///
/// `open_store_conn` may be aborted inside an `hio::select` race or a timeout.
/// Without the guard the single-flight entry would stay pending and every
/// follower waiting on the same store would block forever.
struct StoreFlightGuard<'a> {
  flight: &'a SingleFlight<Rc<StoreConn>>,
  key: &'a [u8],
  armed: Cell<bool>,
}

impl<'a> StoreFlightGuard<'a> {
  /// Arms the guard for a caller that just became the single-flight leader.
  #[inline]
  fn new(flight: &'a SingleFlight<Rc<StoreConn>>, key: &'a [u8]) -> Self {
    Self {
      flight,
      key,
      armed: Cell::new(true),
    }
  }

  /// Stops the guard because the leader publishes its result itself.
  #[inline]
  fn disarm(&mut self) {
    self.armed.set(false);
  }
}

impl Drop for StoreFlightGuard<'_> {
  fn drop(&mut self) {
    if self.armed.replace(false) {
      self.flight.complete(self.key, Err("cancelled"));
    }
  }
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
  peer_cursor: Cell<usize>,
  keyspace_map: RefCell<HashMap<KeyspaceSlot, KeyspaceCodec>>,
  store_flight: SingleFlight<Rc<StoreConn>>,
  /// Cleared if any non-tombstone store reports a version predating `Op::SharedLock`.
  shared_lock_supported: Cell<bool>,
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
        peer_cursor: Cell::new(0),
        keyspace_map: RefCell::new(HashMap::new()),
        store_flight: SingleFlight::new(),
        shared_lock_supported: Cell::new(true),
      }),
    }
  }

  /// Connects directly to one TiKV store endpoint.
  pub async fn connect(addr: &str, cluster_id: u64, cfg: H2Cfg) -> KvResult<Self> {
    let auth = parse_addr(addr)?;
    let channel = GrpcChannel::connect(auth.host(), auth.port(), cfg).await?;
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
    for store in &store_li {
      if store.state != metapb::StoreState::Tombstone as i32 {
        self.observe_store_version(&store.version);
      }
    }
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
    let batcher = self
      .tso_batcher()
      .ok_or(KvError::RegionError("transport has no TSO batcher"))?;
    batcher.tso().await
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

  /// Whether all observed live stores support `kvrpcpb::Op::SharedLock`.
  #[inline]
  pub fn supports_shared_lock(&self) -> bool {
    self.inner.shared_lock_supported.get()
  }

  /// Disables `Op::SharedLock` emission and `TXN_PROTOCOL_VERSION` for older stores.
  #[inline]
  pub(crate) fn disable_shared_lock(&self) {
    self.inner.shared_lock_supported.set(false);
  }

  fn observe_store_version(&self, version: &str) {
    if !store_version_supports_shared_lock(version) {
      self.disable_shared_lock();
    }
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
    let mut guard = StoreFlightGuard::new(&self.inner.store_flight, &key);
    let result = self.open_store_conn(store_id).await;
    guard.disarm();
    let payload = match &result {
      Ok(conn) => Ok(Rc::clone(conn)),
      Err(_) => Err("store connection failed"),
    };
    self.inner.store_flight.complete(&key, payload);
    result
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
  /// store on the coalesced batch path instead of degrading it to unary calls
  /// that never carry `HealthFeedback` again.
  fn rebuild_mux(&self, store_id: u64, conn: &Rc<StoreConn>) -> Rc<StoreConn> {
    let fresh = Rc::new(StoreConn {
      channel: Rc::clone(&conn.channel),
      mux: BatchCmdMux::open(&conn.channel).ok().map(Rc::new),
    });
    self
      .inner
      .store_map
      .borrow_mut()
      .insert(store_id, Rc::clone(&fresh));
    fresh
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
        let auth = parse_addr(&addr)?;
        let channel = GrpcChannel::connect(auth.host(), auth.port(), self.inner.h2_cfg).await?;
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
      if store.state != metapb::StoreState::Tombstone as i32 {
        self.observe_store_version(&store.version);
      }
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
    let conn = self.store_conn_within(store_id, budget).await?;
    let conn = if conn.mux.as_ref().is_some_and(|mux| !mux.is_usable()) {
      self.rebuild_mux(store_id, &conn)
    } else {
      conn
    };
    if let Some(mux) = conn.mux.as_ref().filter(|mux| mux.is_usable()) {
      if idempotent {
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
          // A deadline is authoritative: retrying a unary call would outlive
          // the caller's budget.
          Err(GrpcError::Timeout(kind)) => return Err(KvError::Timeout(kind)),
          Err(error) => {
            if is_conn_gone(&error) {
              self.evict_store(store_id);
            }
            return self.unary_fallback(store_id, path, cmd, budget, now).await;
          }
        }
      }
      // A write is never replayed on the unary path after the multiplexed
      // stream failed, so its request is moved into the frame instead of being
      // cloned for a fallback that cannot happen.
      let batch = tikvpb::BatchReq { cmd: Some(cmd) };
      match mux.submit(batch, budget, now).await {
        Ok(resp) => {
          self.observe_feedback(store_id, &window, mux.health_feedback());
          let cmd = resp
            .cmd
            .ok_or(KvError::RegionError("empty batch command response"))?;
          return pick(cmd);
        }
        Err(GrpcError::Timeout(kind)) => return Err(KvError::Timeout(kind)),
        Err(error) => {
          if is_conn_gone(&error) {
            self.evict_store(store_id);
          }
          return Err(error.into());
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
    let conn = self.store_conn_within(store_id, budget).await?;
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

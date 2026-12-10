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
use anydb_kv_proto::{kvrpcpb::HealthFeedback, metapb, tikvpb};
use hio::time::timeout_at;
use ihash::{HashMap, HashMapExt};
use prost::Message;

use crate::{
  error::{KvError, KvResult},
  keyspace::{KeyspaceCodec, resolve_keyspace_layout},
  pd::{PdClient, TsoBatcher},
  real::TiKvClient,
  region::{LocalRegionCache, RegionMeta, SingleFlight},
};

/// Per-store connection pool entry.
pub(crate) struct StoreConn {
  /// Channel of the store.
  pub(crate) channel: Rc<GrpcChannel>,
  /// Multiplexed small-RPC stream of the store.
  pub(crate) mux: Rc<BatchCmdMux>,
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
  /// Address of the bootstrap channel, used to reuse it for its own store.
  ///
  /// Store resolution itself always comes from PD; this address only avoids
  /// opening a second socket to the same endpoint.
  bootstrap_addr: Option<String>,
  store_map: RefCell<StoreMap>,
  store_li: RefCell<Vec<metapb::Store>>,
  tso_batcher: TsoBatcher<Rc<PdClient>>,
  pd: Rc<PdClient>,
  flight: SingleFlight<Rc<RegionMeta>>,
  window_map: RefCell<WindowMap>,
  health_map: RefCell<HashMap<u64, u32>>,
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
  /// Wraps one connected bootstrap channel and the PD state of its cluster.
  ///
  /// `store_li` is the PD-authored store snapshot; a store missing from it is
  /// resolved through a fresh PD lookup. `bootstrap_addr` only lets the same
  /// endpoint reuse the bootstrap socket instead of opening a second one.
  pub fn from_pd(
    pd: Rc<PdClient>,
    channel: Rc<GrpcChannel>,
    store_li: Vec<metapb::Store>,
    bootstrap_addr: Option<String>,
  ) -> Self {
    let _ = install_default_share();
    let h2_cfg = channel.cfg();
    let cluster_id = pd.cluster_id();
    let batcher = TsoBatcher::new(Rc::clone(&pd));
    Self {
      inner: Rc::new(TransportInner {
        cluster_id,
        cache: RefCell::new(LocalRegionCache::default()),
        channel,
        h2_cfg,
        bootstrap_addr,
        store_map: RefCell::new(HashMap::new()),
        store_li: RefCell::new(store_li),
        tso_batcher: batcher,
        pd,
        flight: SingleFlight::new(),
        window_map: RefCell::new(HashMap::new()),
        health_map: RefCell::new(HashMap::new()),
        peer_cursor: Cell::new(0),
        keyspace_map: RefCell::new(HashMap::new()),
        store_flight: SingleFlight::new(),
      }),
    }
  }

  /// Discovers stores via PD, connects to the first live store and wires TSO/PD state.
  pub async fn connect_pd(pd: Rc<PdClient>, h2_cfg: H2Cfg) -> KvResult<Self> {
    let store_li = pd.get_all_store().await?;
    let first = store_li
      .iter()
      .find(|store| store.state == metapb::StoreState::Up as i32 && !store.address.is_empty())
      .or_else(|| store_li.iter().find(|store| !store.address.is_empty()))
      .ok_or(KvError::RegionError("no live store addresses from PD"))?;
    let addr = first.address.clone();
    let auth = parse_addr(&addr)?;
    let channel = Rc::new(GrpcChannel::connect(auth.host(), auth.port(), h2_cfg).await?);
    Ok(Self::from_pd(pd, channel, store_li, Some(addr)))
  }

  /// Resolves every requested keyspace slot through PD and caches the codecs locally.
  pub async fn resolve_layout(
    &self,
    layout: &KeyspaceLayout,
    slot_li: &[KeyspaceSlot],
    auto_create: bool,
  ) -> KvResult<Vec<(KeyspaceSlot, KeyspaceCodec)>> {
    let pd = self.pd();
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

  /// PD client of this cluster.
  #[inline]
  pub fn pd(&self) -> &Rc<PdClient> {
    &self.inner.pd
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
  /// Only the connection is evicted; the PD-authored store snapshot stays so
  /// the upper region retry reconnects to the last advertised address.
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
  /// The snapshot returned by `get_all_store` is consulted first because it is
  /// already PD-authored; a store missing from it is resolved through a fresh
  /// PD lookup.
  async fn store_addr(&self, store_id: u64) -> KvResult<Option<String>> {
    if let Some(addr) = self
      .inner
      .store_li
      .borrow()
      .iter()
      .find(|store| store.id == store_id)
      .map(|store| store.address.clone())
      .filter(|addr| !addr.is_empty())
    {
      return Ok(Some(addr));
    }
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

//! Per-core Valkey protocol server over the shared `anydb_net` driver.
use core::{
  cell::{Cell, RefCell},
  mem::size_of,
  net::SocketAddr,
  result::Result as CoreResult,
  time::Duration,
};
use std::{rc::Rc, time::Instant};

use anydb_base::{
  AuthCredential, DatabaseId, EngineKind, Error as BaseError, KeyspaceId, TenantId, TimeoutBudget,
};
use anydb_engine_spi::{
  ConnLease, DehydratedOverlay, EngineAuthSpi, EngineLoginReq, IdleParkReq, IdleSessionSpi,
  RawConn, RunOutcome, SessionIdentity,
};
use anydb_kv::{KvClient, TiKvClient};
use anydb_net::{IoStream, TlsAcceptorSlot};
use anydb_usage::UsageSender;
use anydb_valkey_lua::SharedLuaEnv;
use anydb_valkey_proto::RespVersion;
use anydb_valkey_queue::{FnWake, NoopWake};
use anydb_valkey_store::{STRING_CHUNK_BYTES, ValkeyKeyspace};
use getrandom::fill as fill_random;
use hio::{
  IoResult, RemoteWake,
  sync::{AbortToken, Notify},
};
use hio_buf::LocalBufMut;
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use crate::{
  acl::AclPolicy,
  auth::ValkeyAuthPlane,
  backend::{ActiveSessionTable, TenantLuaState, ValkeyBackend},
  bootstrap::seed_tenant_id,
  error::{Error, Result},
  meta_codec::make_client_id,
  pubsub_hub::{MeshFanout, PubSubHub, PubSubInbox},
  repl_command::ReplPlane,
  server_spi::ValkeyHook,
  session::{OVERLAY_MAX_BYTE, ValkeySession, decode_idle_overlay},
  txn::WatchStore,
  wire::ValkeyWire,
};
const _: () = assert!(size_of::<ValkeyIdle>() <= OVERLAY_MAX_BYTE);
/// Bound on one complete login negotiation.
const STARTUP_TIMEOUT: Duration = Duration::from_secs(5);
/// Bytes of the per-connection cancel secret.
pub(crate) const CANCEL_SECRET_BYTE: usize = 16;
/// Odd golden-ratio step mixing the wire connection identifier.
const CLIENT_ID_STEP: u64 = 0x9E37_79B9_7F4A_7C15;
/// Inline value bound used when a listener builds its own backend.
const DEFAULT_INLINE_VALUE_MAX_BYTE: usize = STRING_CHUNK_BYTES;
/// Cancel secret of every live driver connection.
pub(crate) type CancelMap = HashMap<u64, [u8; CANCEL_SECRET_BYTE]>;
/// Active Valkey session transport and state.
pub struct ValkeyConn {
  /// Buffered RESP transport.
  pub(crate) wire: ValkeyWire,
  /// Session state.
  pub(crate) session: Box<ValkeySession>,
  /// Reusable reply encoder of this connection.
  pub(crate) out: LocalBufMut,
  /// Reserved connection slot until the driver reports the identifier.
  pub(crate) lease: Option<ConnLease>,
  /// Driver connection identifier; zero before `conn_started`.
  pub(crate) id: u64,
}
impl ValkeyConn {
  /// Whether the connection can be dehydrated at the current boundary.
  #[must_use]
  pub fn is_clean_idle(&self) -> bool {
    self.wire.is_clean_idle() && self.session.is_clean_idle()
  }
}
/// Bit flag: the deployment default user still requires an explicit `AUTH`.
const IDLE_AUTH_REQUIRED: u8 = 1 << 0;
/// Bit flag: the transport negotiated TLS.
const IDLE_TLS: u8 = 1 << 1;
/// Bit flag: the transport had no buffered request byte at parking time.
const IDLE_WIRE_CLEAN: u8 = 1 << 2;
/// Bit flag: the session sat at a clean dehydration boundary.
const IDLE_DEHYDRATABLE: u8 = 1 << 3;
/// Idle Valkey session state kept while a socket rests in the idle pool.
///
/// The slot holds only shared handles and scalars; the active [`ValkeySession`]
/// is released at the idle boundary and the encoded mutable state rests in
/// `payload`. Resuming decodes the payload and rebuilds a fresh session.
pub struct ValkeyIdle {
  /// Shared authentication and routing identity; `None` before a login.
  pub identity: Option<Rc<SessionIdentity>>,
  /// Shared compiled ACL policy of the authenticated user.
  pub policy: Rc<AclPolicy>,
  /// Encoded mutable state, taken by [`Self::dehydrate_overlay`].
  payload: Option<Box<[u8]>>,
  /// Wire connection identifier.
  pub client_id: u64,
  /// Driver-assigned connection identifier; zero before `conn_started`.
  pub driver_id: u64,
  /// Peer address used to rebuild the connection.
  pub peer: Option<SocketAddr>,
  /// Relative idle-session timeout carried by the session.
  pub idle_timeout_ms: u64,
  /// Session flags: authentication, TLS, wire cleanliness and dehydration.
  flags: u8,
}
impl ValkeyIdle {
  /// Wraps one session for idle parking and releases the active session state.
  ///
  /// `policy` is the shared compiled policy of the authenticated role, so an
  /// idle slot never deep-copies the policy vectors of a resident role.
  #[must_use]
  pub fn new(
    session: ValkeySession,
    policy: Rc<AclPolicy>,
    peer: Option<SocketAddr>,
    wire_clean: bool,
  ) -> Self {
    let idle_timeout_ms = session.idle_timeout_ms();
    let identity = session.identity.clone().map(Rc::new);
    let mut flags = 0_u8;
    if session.auth_required {
      flags |= IDLE_AUTH_REQUIRED;
    }
    if session.is_tls {
      flags |= IDLE_TLS;
    }
    if wire_clean {
      flags |= IDLE_WIRE_CLEAN;
      if session.is_clean_idle() {
        flags |= IDLE_DEHYDRATABLE;
      }
    }
    let payload = Some(session.encode_idle_overlay().into_boxed_slice());
    Self {
      identity,
      policy,
      payload,
      client_id: session.client_id,
      driver_id: session.driver_id,
      peer,
      idle_timeout_ms,
      flags,
    }
  }
  /// Whether the deployment default user still requires an explicit `AUTH`.
  #[inline]
  #[must_use]
  pub const fn auth_required(&self) -> bool {
    self.flags & IDLE_AUTH_REQUIRED != 0
  }
  /// Whether the transport negotiated TLS.
  #[inline]
  #[must_use]
  pub const fn is_tls(&self) -> bool {
    self.flags & IDLE_TLS != 0
  }
  /// Rebuilds the active session from the parked light handle and overlay.
  ///
  /// # Errors
  ///
  /// Returns [`BaseError::Protocol`] when the overlay was dropped without being
  /// restored, so a session never resumes with a zeroed cancel secret.
  pub fn rebuild_session(&self) -> CoreResult<ValkeySession, BaseError> {
    let raw = self
      .payload
      .as_deref()
      .ok_or(BaseError::Protocol("Valkey idle session overlay is gone"))?;
    let state = decode_idle_overlay(raw).map_err(BaseError::from)?;
    Ok(ValkeySession::from_idle(
      self.identity.as_deref().cloned(),
      (*self.policy).clone(),
      self.client_id,
      self.driver_id,
      self.peer,
      state,
    ))
  }
}
impl IdleSessionSpi for ValkeyIdle {
  #[inline]
  fn can_dehydrate(&self) -> bool {
    self.flags & IDLE_DEHYDRATABLE != 0
  }
  #[inline]
  fn idle_timeout_ms(&self) -> u64 {
    self.idle_timeout_ms
  }
  fn dehydrate_overlay(&mut self) -> Option<DehydratedOverlay> {
    if self.flags & IDLE_DEHYDRATABLE == 0 {
      return None;
    }
    let payload = self.payload.take()?;
    Some(DehydratedOverlay { epoch: 0, payload })
  }
  fn rehydrate_overlay(&mut self, _epoch: u64, payload: &[u8]) -> CoreResult<(), BaseError> {
    if payload.is_empty() {
      return Err(BaseError::Protocol("empty Valkey idle overlay"));
    }
    decode_idle_overlay(payload).map_err(BaseError::from)?;
    self.payload = Some(payload.into());
    Ok(())
  }
}
/// Returns the shared policy handle of one session for idle parking.
///
/// A resident role without a runtime ACL override reuses one `Rc<AclPolicy>`
/// per tenant and role, so repeated dehydration never deep-copies the policy
/// vectors; a runtime override keeps a private copy because it can change at
/// any time.
fn shared_idle_policy<B: KvClient + 'static>(
  auth: &ValkeyAuthPlane<B>,
  session: &ValkeySession,
) -> Rc<AclPolicy> {
  match &session.identity {
    Some(identity) => auth.shared_policy(
      identity.tenant_id,
      identity.role_id,
      identity.tenant_name.as_str(),
      identity.role_name.as_str(),
      &session.policy,
    ),
    None => Rc::new(session.policy.clone()),
  }
}
/// Per-core Valkey protocol server.
///
/// The key-value backend is a static generic with a production default, so the
/// server keeps monomorphised storage calls and no storage enum dispatch.
pub struct ValkeyServer<B: KvClient + 'static = TiKvClient, W: RemoteWake = NoopWake> {
  /// Dialect a fresh connection starts in.
  version: RespVersion,
  /// Login resolver and connection-slot accounting.
  auth: Rc<ValkeyAuthPlane<B>>,
  /// Reserved connection slot of every live driver identifier.
  pub(crate) guard: Rc<RefCell<HashMap<u64, ConnLease>>>,
  /// Per-connection cancel secret of every live driver identifier.
  pub(crate) cancel: Rc<RefCell<CancelMap>>,
  /// TLS acceptor of this listener, when the daemon configured one.
  tls: Option<TlsAcceptorSlot>,
  /// Deployment default tenant used when no routing hint is present.
  default_tenant: Option<LocalHipStr<'static>>,
  /// Billing ring shared with the Infra core.
  pub(crate) usage: Option<UsageSender>,
  /// Per-core pub/sub subscriber registry.
  pub(crate) pubsub: Rc<RefCell<PubSubHub>>,
  /// Typed cross-core fan-out targets of this worker core.
  pub(crate) mesh_peer: RefCell<MeshFanout<W>>,
  /// Last observed `SCRIPT FLUSH` epoch per tenant.
  pub(crate) script_epoch: Rc<RefCell<HashMap<TenantId, u64>>>,
  /// Cross-core publish inbox of this worker core.
  pub(crate) mesh_in: Rc<PubSubInbox<W>>,
  /// Local wake signal of the mesh inbox.
  ///
  /// A same-core publish and a remote mesh arrival both notify it, so an
  /// active loop parked in `await_push` resolves without polling.
  pub(crate) mesh_notify: Rc<Notify>,
  /// Watched-key snapshot stamps.
  pub(crate) watch: Rc<RefCell<WatchStore>>,
  /// Per-tenant inbound replication links.
  pub(crate) repl: RefCell<ReplPlane>,
  /// Live sessions indexed by `client_id` for `CLIENT KILL`.
  pub(crate) active: Rc<ActiveSessionTable>,
  /// Key-value backend serving store commands and Lua `redis.call`.
  pub(crate) backend: Rc<ValkeyBackend<B>>,
  /// Control-plane client of `<prefix>_sys`.
  ///
  /// Cancel signals and ACL metadata live in the system keyspace, so a
  /// dedicated client keeps them out of the Valkey data keyspace. The daemon
  /// overrides it with the resolved system client; a bare construction that
  /// shares one keyspace reuses the backend client.
  pub(crate) control: B,
  /// Per-tenant Lua function registries and script caches.
  pub(crate) lua: Rc<RefCell<HashMap<TenantId, TenantLuaState>>>,
  /// Standard-library prototype reused by every script execution of this core.
  pub(crate) lua_env: SharedLuaEnv,
  /// Tenants whose runtime ACL documents a CDC peer changed.
  ///
  /// A dirty tenant reloads its ACL documents from `<prefix>_sys` before the
  /// next ACL-sensitive operation, so a steady-state command never polls.
  pub(crate) acl_dirty: Rc<RefCell<HashSet<TenantId>>>,
  /// Generation bumped by every feed reconnect, shared with the CDC handle.
  ///
  /// A tenant whose cached table was loaded below this generation reloads its
  /// ACL documents even when it never executed a script.
  pub(crate) acl_resync_gen: Rc<Cell<u64>>,
  /// Last global ACL generation each tenant loaded from the control plane.
  pub(crate) acl_synced_gen: Rc<RefCell<HashMap<TenantId, u64>>>,
  /// Cluster node identifier stamped into usage slices.
  node_id: u64,
  /// Worker core index encoded into every wire connection identifier.
  core_id: u32,
  /// Connections accepted by this core since start.
  total_conn: Cell<u64>,
  /// Commands processed by this core since start.
  total_cmd: Cell<u64>,
  /// Accumulated command CPU time in microseconds.
  cpu_us: Cell<u64>,
}
impl<B: KvClient + 'static, W: RemoteWake> ValkeyServer<B, W> {
  /// Drains one bounded batch of queued GC versions of `(tenant_id, db_id)`.
  pub async fn drain_store_gc(&self, tenant_id: TenantId, db_id: DatabaseId, batch: usize) -> bool {
    if self
      .backend
      .ensure_db(tenant_id, db_id, false)
      .await
      .is_err()
    {
      return false;
    }
    let Ok(store) = self.backend.open(tenant_id, db_id) else {
      return false;
    };
    store.drain_gc(batch).await.is_ok()
  }

  /// Drains one bounded GC batch of every active tenant and database.
  ///
  /// The logical databases come from the durable `SYS_VALKEY_DB_MAP`
  /// directory, and the physical scopes come from the queued GC tasks
  /// themselves. A rotated database is therefore reclaimed even after no
  /// engine is bound to its old physical identifier any more.
  ///
  /// Returns the number of scopes whose drain failed, so the caller can log
  /// them instead of silently swallowing the error.
  pub async fn drain_all_gc(&self, batch: usize) -> usize {
    let mut failed = 0_usize;
    let mut tenant_li = self.auth.tenant_id_li();
    // The deterministic default tenant may not be observed yet when a restarted
    // core runs its first GC pass, so merge it in and reclaim leftover
    // `SYS_VALKEY_GC` work before the first client connects.
    if let Some(name) = self.default_tenant() {
      let default_id = seed_tenant_id(name);
      if !tenant_li.contains(&default_id) {
        tenant_li.push(default_id);
      }
    }
    for tenant_id in tenant_li {
      failed = failed.saturating_add(self.drain_tenant_gc(tenant_id, batch).await);
    }
    if self.consume_cancel_signal().await.is_err() {
      failed = failed.saturating_add(1);
    }
    failed
  }
}
impl<B: KvClient + 'static> ValkeyServer<B, NoopWake> {
  /// Builds a server over one shared auth plane, data client and keyspace.
  #[must_use]
  pub fn new(auth: Rc<ValkeyAuthPlane<B>>, client: B, keyspace: ValkeyKeyspace) -> Self {
    Self::new_version(auth, client, keyspace, RespVersion::Resp2)
  }
  /// Builds a server over one shared auth plane, data client, keyspace id and prefix.
  #[must_use]
  pub fn new_prefix(
    auth: Rc<ValkeyAuthPlane<B>>,
    client: B,
    keyspace_id: KeyspaceId,
    prefix: &str,
  ) -> Self {
    Self::new(auth, client, ValkeyKeyspace::new(keyspace_id, prefix))
  }
  /// Builds a server over one shared auth plane, data client, keyspace and dialect.
  #[must_use]
  pub fn new_version(
    auth: Rc<ValkeyAuthPlane<B>>,
    client: B,
    keyspace: ValkeyKeyspace,
    version: RespVersion,
  ) -> Self {
    Self::assemble(
      auth,
      Rc::new(ValkeyBackend::new(
        client,
        keyspace,
        DEFAULT_INLINE_VALUE_MAX_BYTE,
      )),
      version,
    )
  }
  /// Builds a server whose mesh inbox wakes a parked loop through `wake`.
  ///
  /// The callable is a static generic, so the wake path stays monomorphized
  /// and no bare function pointer is stored.
  #[must_use]
  pub fn new_with_wake<F>(
    auth: Rc<ValkeyAuthPlane<B>>,
    client: B,
    keyspace: ValkeyKeyspace,
    wake: F,
  ) -> ValkeyServer<B, FnWake<F>>
  where
    F: Fn() -> IoResult<()> + Send + Sync + Clone + 'static,
  {
    let backend = Rc::new(ValkeyBackend::new(
      client,
      keyspace,
      DEFAULT_INLINE_VALUE_MAX_BYTE,
    ));
    Self::assemble_with(
      auth,
      backend,
      RespVersion::Resp2,
      PubSubInbox::new().with_remote(wake),
    )
  }
  /// Builds a server over one auth plane and an already shared backend.
  ///
  /// Every listener and the background GC of one worker core share the same
  /// backend, so their store cache, deferred expiry and sampling seed stay one
  /// set of state instead of drifting apart per listener.
  #[must_use]
  pub fn with_backend(auth: Rc<ValkeyAuthPlane<B>>, backend: Rc<ValkeyBackend<B>>) -> Self {
    Self::assemble(auth, backend, RespVersion::Resp2)
  }
  /// Assembles one server over a resolved backend.
  fn assemble(
    auth: Rc<ValkeyAuthPlane<B>>,
    backend: Rc<ValkeyBackend<B>>,
    version: RespVersion,
  ) -> Self {
    Self::assemble_with(auth, backend, version, PubSubInbox::new())
  }
  /// Assembles one server over a resolved backend and one mesh inbox.
  fn assemble_with<W: RemoteWake>(
    auth: Rc<ValkeyAuthPlane<B>>,
    backend: Rc<ValkeyBackend<B>>,
    version: RespVersion,
    mesh_in: PubSubInbox<W>,
  ) -> ValkeyServer<B, W> {
    let default_tenant = auth
      .default_tenant()
      .map(|name| LocalHipStr::from(name.to_owned()));
    let control = backend.client().clone();
    ValkeyServer {
      version,
      auth,
      guard: Rc::new(RefCell::new(HashMap::new())),
      cancel: Rc::new(RefCell::new(HashMap::new())),
      tls: None,
      default_tenant,
      usage: None,
      pubsub: Rc::new(RefCell::new(PubSubHub::new())),
      mesh_peer: RefCell::new(MeshFanout::new()),
      script_epoch: Rc::new(RefCell::new(HashMap::new())),
      mesh_in: Rc::new(mesh_in),
      mesh_notify: Rc::new(Notify::new()),
      watch: Rc::new(RefCell::new(WatchStore::new())),
      repl: RefCell::new(ReplPlane::new()),
      active: Rc::new(ActiveSessionTable::new()),
      backend,
      control,
      lua: Rc::new(RefCell::new(HashMap::new())),
      lua_env: SharedLuaEnv::new(),
      acl_dirty: Rc::new(RefCell::new(HashSet::new())),
      acl_resync_gen: Rc::new(Cell::new(0)),
      acl_synced_gen: Rc::new(RefCell::new(HashMap::new())),
      node_id: 0,
      core_id: 0,
      total_conn: Cell::new(0),
      total_cmd: Cell::new(0),
      cpu_us: Cell::new(0),
    }
  }
}
impl<B: KvClient + 'static, W: RemoteWake> ValkeyServer<B, W> {
  /// Records one accepted connection.
  pub(crate) fn record_connection(&self) {
    self.total_conn.set(self.total_conn.get().saturating_add(1));
  }
  /// Records one processed command and its CPU time.
  pub(crate) fn record_command(&self, cpu_us: u64) {
    self.total_cmd.set(self.total_cmd.get().saturating_add(1));
    self.cpu_us.set(self.cpu_us.get().saturating_add(cpu_us));
  }
  /// Connections accepted by this core since start.
  #[inline]
  pub(crate) fn total_conn(&self) -> u64 {
    self.total_conn.get()
  }
  /// Commands processed by this core since start.
  #[inline]
  pub(crate) fn total_cmd(&self) -> u64 {
    self.total_cmd.get()
  }
  /// Accumulated command CPU time in microseconds.
  #[inline]
  pub(crate) fn cpu_us(&self) -> u64 {
    self.cpu_us.get()
  }
  /// Live connection count of this core.
  #[inline]
  pub(crate) fn live_conn(&self) -> usize {
    self.active.len()
  }
  /// Shares the active-session table across listeners of the same reactor.
  #[must_use]
  pub fn with_shared_active_table(mut self, active: Rc<ActiveSessionTable>) -> Self {
    self.active = active;
    self
  }
  /// Dialect this listener advertises in `HELLO`.
  #[inline]
  #[must_use]
  pub const fn version(&self) -> RespVersion {
    self.version
  }
  /// Binds a deployment tenant used when no routing hint is present.
  #[must_use]
  pub fn with_default_tenant(mut self, tenant: impl Into<LocalHipStr<'static>>) -> Self {
    self.default_tenant = Some(tenant.into());
    self
  }
  /// Attaches the billing ring of the owning worker core.
  #[must_use]
  pub fn with_usage(mut self, sender: UsageSender) -> Self {
    self.usage = Some(sender);
    self
  }
  /// Binds the control-plane client of `<prefix>_sys`.
  ///
  /// Cancel signals and runtime ACL documents never share the Valkey data
  /// keyspace, so the daemon binds the resolved system client here.
  #[must_use]
  pub fn with_control_client(mut self, control: B) -> Self {
    self.control = control;
    self
  }
  /// Control-plane client of `<prefix>_sys`.
  #[inline]
  pub(crate) fn control_client(&self) -> &B {
    &self.control
  }
  /// Stamps the cluster node identifier into every usage slice.
  #[must_use]
  pub fn with_node_id(mut self, node_id: u64) -> Self {
    self.node_id = node_id;
    self
  }
  /// Stamps the worker core index into every wire connection identifier.
  ///
  /// Two listeners of the same node must pass distinct core indices; otherwise
  /// their per-core sequences could collide inside one node.
  #[must_use]
  pub fn with_core_id(mut self, core_id: u32) -> Self {
    self.core_id = core_id;
    self
  }
  /// Enables immediate TLS negotiation on every accepted transport.
  #[must_use]
  pub fn with_tls(mut self, slot: TlsAcceptorSlot) -> Self {
    self.tls = Some(slot);
    self
  }
  /// Builds the driver hook that releases parked connection slots.
  #[must_use]
  pub fn hook(&self) -> ValkeyHook<B> {
    ValkeyHook {
      auth: Rc::clone(&self.auth),
      guard: Rc::clone(&self.guard),
      cancel: Rc::clone(&self.cancel),
    }
  }
  /// Login resolver shared by every session of this core.
  #[inline]
  #[must_use]
  pub fn auth(&self) -> &ValkeyAuthPlane<B> {
    self.auth.as_ref()
  }
  /// Deployment default tenant used when no routing hint is present.
  #[inline]
  #[must_use]
  pub(crate) fn default_tenant(&self) -> Option<&str> {
    self.default_tenant.as_ref().map(LocalHipStr::as_str)
  }
  /// Kills one active connection by wire `client_id` inside `tenant_id`.
  pub(crate) fn kill_session_by_id(&self, tenant_id: TenantId, client_id: u64) -> u64 {
    self.active.kill_by_id(tenant_id, client_id)
  }
  /// Kills every active connection in `tenant_name` authenticated as `user`.
  pub(crate) fn kill_session_by_user(
    &self,
    tenant_name: &str,
    user: &str,
    skip_client_id: Option<u64>,
  ) -> u64 {
    self.active.kill_by_user(tenant_name, user, skip_client_id)
  }
  /// Compute node identifier of this listener.
  #[inline]
  #[must_use]
  pub(crate) const fn node_id(&self) -> u64 {
    self.node_id
  }
  /// Worker core index of this listener.
  #[inline]
  #[must_use]
  pub(crate) const fn core_id(&self) -> u32 {
    self.core_id
  }
  /// Allocates the next wire connection identifier.
  ///
  /// Bit 63 stays clear so the signed wire form never clamps. The high 32 bits
  /// carry the full stateless `node_id`, the next 8 carry the worker core and
  /// the low 23 are a per-core sequence mixed with a golden-ratio step. An odd
  /// multiplier is a bijection modulo `2^23`, so distinct per-core sequence
  /// values never collide and two cores of one node cannot alias each other.
  ///
  /// The sequence lives on the shared active-session table, so a plaintext and
  /// a TLS listener of one core draw from one counter instead of two.
  fn next_client_id(&self) -> u64 {
    let mixed = self.active.next_seq().wrapping_mul(CLIENT_ID_STEP);
    make_client_id(self.node_id, self.core_id, mixed)
  }
  /// Negotiates one accepted transport into an authenticated connection.
  pub(crate) async fn login(&self, raw: RawConn, abort: AbortToken) -> Result<ValkeyConn> {
    if abort.is_aborted() {
      return Err(Error::Base(BaseError::Canceled));
    }
    self.record_connection();
    let (stream, peer) = match raw {
      RawConn::Tcp(stream, peer) => (stream, Some(peer)),
      RawConn::Uds(_) => return Err(Error::Uds),
    };
    let (wire, sni) = match &self.tls {
      Some(slot) => {
        let (tls, captured) = slot
          .get()
          .accept_with_sni(stream)
          .await
          .map_err(|_| Error::Protocol("TLS handshake failed"))?;
        (
          ValkeyWire::new(IoStream::Tls(tls), peer),
          captured.map(|host| LocalHipStr::from(String::from(host))),
        )
      }
      None => (ValkeyWire::new(IoStream::Tcp(stream), peer), None),
    };
    let client_id = self.next_client_id();
    let mut token = [0_u8; CANCEL_SECRET_BYTE];
    if fill_random(&mut token).is_err() {
      // A predictable cancel secret would let a peer cancel foreign queries.
      return Err(Error::Auth);
    }
    let mut session = Box::new(ValkeySession::new(
      self.version,
      client_id,
      token,
      self.node_id,
    ));
    session.peer = peer;
    session.is_tls = wire.is_tls();
    session.sni = sni;
    session.usage_sink = self.usage.as_ref().map(UsageSender::sink);
    let mut conn = ValkeyConn {
      wire,
      session,
      out: LocalBufMut::new(),
      lease: None,
      id: 0,
    };
    self.try_default_login(&mut conn, &abort).await;
    Ok(conn)
  }
  /// Authenticates the deployment default user when one is configured.
  async fn try_default_login(&self, conn: &mut ValkeyConn, abort: &AbortToken) {
    let mut stamp = conn.session.acl_sync_stamp;
    let peer_host = conn
      .wire
      .peer()
      .map(|addr| addr.ip().to_canonical().to_string());
    let budget = TimeoutBudget::new(Some(Instant::now() + STARTUP_TIMEOUT), None, None);
    let resolved = {
      let req = self.login_req(conn, "default", None);
      self
        .resolve_login_synced(&req, peer_host.as_deref(), budget, abort, &mut stamp)
        .await
    };
    conn.session.acl_sync_stamp = stamp;
    let Ok(lookup) = resolved else {
      // The deployment default user is not usable for this peer, so the
      // connection must authenticate explicitly.
      conn.session.auth_required = true;
      return;
    };
    if !matches!(&lookup.credential, AuthCredential::None) {
      // A verifier-protected default user is never installed implicitly.
      conn.session.auth_required = true;
      return;
    }
    let Ok(lease) = self
      .auth
      .acquire_conn_lease(&lookup, TimeoutBudget::empty(), abort)
      .await
    else {
      conn.session.auth_required = true;
      return;
    };
    conn.session.authenticate(lookup);
    conn.lease = Some(lease);
  }
  /// Builds one login request from the current session routing facts.
  fn login_req<'a>(
    &'a self,
    conn: &'a ValkeyConn,
    role_name: &'a str,
    tenant_hint: Option<&'a str>,
  ) -> EngineLoginReq<'a> {
    EngineLoginReq {
      engine: EngineKind::Valkey,
      role_name,
      database_name: conn.session.db_name.as_str(),
      tenant_hint,
      sni_host: conn.session.sni.as_ref().map(LocalHipStr::as_str),
      is_tls: conn.session.is_tls,
      default_tenant: self.default_tenant.as_ref().map(LocalHipStr::as_str),
    }
  }
  /// Releases the reserved slot of one closed connection.
  pub(crate) async fn close_conn(&self, mut conn: ValkeyConn) {
    self.active.remove(conn.session.client_id);
    conn.session.flush_usage();
    if let Some(lease) = conn.lease.take() {
      let _ = self.auth.release_conn_lease(lease).await;
    }
    if let Some(lease) = conn.session.lease.take() {
      let _ = self.auth.release_conn_lease(lease).await;
    }
    self.release_guard(conn.id).await;
  }
  /// Releases the slot reserved for one driver connection identifier.
  pub(crate) async fn release_guard(&self, id: u64) {
    let lease = self.guard.borrow_mut().remove(&id);
    if let Some(lease) = lease {
      let _ = self.auth.release_conn_lease(lease).await;
    }
  }
  /// Parks one connection at a clean boundary.
  pub(crate) fn park_conn(
    &self,
    mut conn: ValkeyConn,
    abort: AbortToken,
  ) -> RunOutcome<ValkeyIdle> {
    self.active.remove(conn.session.client_id);
    conn.session.flush_usage();
    if let Some(lease) = conn.session.lease.take() {
      if conn.id != 0 {
        self.guard.borrow_mut().insert(conn.id, lease);
      } else {
        conn.lease = Some(lease);
      }
    }
    if let Some(lease) = conn.lease.take()
      && conn.id != 0
    {
      self.guard.borrow_mut().insert(conn.id, lease);
    }
    let peer = conn.wire.peer();
    let wire_clean = conn.wire.is_clean_idle();
    let policy = shared_idle_policy(self.auth.as_ref(), &conn.session);
    let Ok((io, tls)) = conn.wire.into_idle() else {
      return RunOutcome::Closed;
    };
    RunOutcome::Idle(Box::new(IdleParkReq {
      io,
      tls,
      abort,
      session: ValkeyIdle::new(*conn.session, policy, peer, wire_clean),
      deep_delay_ms: 0,
    }))
  }
  /// Flushes every push frame queued for one subscribed connection.
  ///
  /// Returns `false` when the reply or the outbox encoding failed, so the
  /// caller closes the connection instead of dropping the frame silently.
  pub(crate) async fn flush_push(&self, conn: &mut ValkeyConn) -> bool {
    conn.out.clear();
    if self.take_push(&mut conn.session, &mut conn.out).is_err() {
      return false;
    }
    if conn.out.is_empty() {
      return true;
    }
    let write = conn.wire.write_reply(&mut conn.out).await;
    let reply_byte = conn.wire.take_tx_byte();
    conn.session.add_usage(reply_byte, 0, 0, 0);
    write.is_ok()
  }
}

//! Per-core Valkey protocol server over the shared `anydb_net` driver.
use core::{
  cell::{Cell, RefCell},
  mem::size_of,
  time::Duration,
};
use std::{rc::Rc, time::Instant};

use anydb_base::{
  DatabaseId, EngineKind, Error as BaseError, KeyspaceId, TenantId, TimeoutBudget, cpu::GroupPolicy,
};
use anydb_engine_spi::{
  ConnLease, EngineAuthSpi, EngineLoginReq, IdleParkReq, RawConn, RunOutcome,
};
use anydb_kv::{KvClient, TiKvClient};
use anydb_net::{IoStream, TlsAcceptorSlot};
use anydb_usage::UsageSender;
use anydb_valkey_lua::SharedLuaEnv;
use anydb_valkey_proto::RespVersion;
use anydb_valkey_queue::{FnWake, NoopWake};
use anydb_valkey_repl::OutboundPlane;
use anydb_valkey_store::{PhysDb, STRING_CHUNK_BYTES, ValkeyKeyspace};
use getrandom::fill as fill_random;
use hio::{
  IoResult,
  rt::tuning::CoreState,
  sync::{AbortToken, Notify},
  r#trait::RemoteWake,
};
use hio_buf::LocalBufMut;
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use crate::{
  acl::{AclDeny, AclLog, AclSyncState, DenyReason, advance_acl_user_change_tso},
  auth::ValkeyAuthPlane,
  backend::{TenantLuaState, ValkeyBackend},
  command_monitor::MonitorHub,
  command_slowlog::{SLOWLOG_THRESHOLD_US, SlowLog},
  error::{Error, Result},
  idle::{ValkeyConn, ValkeyIdle, shared_idle_policy},
  meta_codec::make_client_id,
  pubsub_hub::{MeshFanout, PubSubHub, ReplProg},
  pubsub_inbox::PubSubInbox,
  repl_command::ReplPlane,
  server_spi::ValkeyHook,
  session::{OVERLAY_MAX_BYTE, ValkeySession},
  session_registry::ActiveSessionTable,
  txn::WatchStore,
  wake::{ValkeyMeshTarget, ValkeyServerMesh},
  wire::{StackIpText, ValkeyWire},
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
/// Replica progress summaries keyed by `(tenant, database, sending core)`.
pub(crate) type PeerReplMap = HashMap<(u64, u64, u64), ReplProg>;
/// Per-core Valkey protocol server.
///
/// The key-value backend is a static generic with a production default, so the
/// server keeps monomorphised storage calls and no storage enum dispatch.
pub struct ValkeyServer<B: KvClient + 'static = TiKvClient, W: RemoteWake = NoopWake> {
  /// Dialect a fresh connection starts in.
  version: RespVersion,
  /// Login resolver and connection-slot accounting.
  pub(crate) auth: Rc<ValkeyAuthPlane<B>>,
  /// Reserved connection slot of every live driver identifier.
  pub(crate) guard: Rc<RefCell<HashMap<u64, ConnLease>>>,
  /// Per-connection cancel secret of every live driver identifier.
  pub(crate) cancel: Rc<RefCell<CancelMap>>,
  /// TLS acceptor of this listener, when the daemon configured one.
  tls: Option<TlsAcceptorSlot>,
  /// Deployment default tenant used when no routing hint is present.
  default_tenant: Option<LocalHipStr<'static>>,
  pub(crate) cpu_policy: GroupPolicy,
  /// Billing ring shared with the Infra core.
  pub(crate) usage: Option<UsageSender>,
  /// Per-core pub/sub subscriber registry.
  pub(crate) pubsub: Rc<RefCell<PubSubHub>>,
  /// Typed cross-core fan-out targets of this worker core.
  pub(crate) mesh_peer: Rc<RefCell<MeshFanout<W>>>,
  /// Last observed `SCRIPT FLUSH` epoch per tenant.
  pub(crate) script_epoch: Rc<RefCell<HashMap<TenantId, u64>>>,
  /// Cross-core publish inbox of this worker core.
  pub(crate) mesh_in: Rc<RefCell<PubSubInbox<W>>>,
  /// Local wake signal of the mesh inbox.
  ///
  /// A same-core publish, a remote mesh arrival and a peer replication
  /// summary all notify it, so an active loop parked in `await_push` resolves
  /// without polling.
  pub(crate) mesh_notify: Rc<Notify>,
  /// Latest replication progress summary of every linked core.
  ///
  /// A remote acknowledgement broadcast feeds this map, so a `WAIT` issued on
  /// this core counts the replicas parked on every sibling.
  pub(crate) peer_repl: Rc<RefCell<PeerReplMap>>,
  /// Core-level cross-core server mesh when wired by the multi-core launcher.
  pub(crate) core_mesh: Option<Rc<ValkeyServerMesh>>,
  /// Whether this core receives intra-node publications through a mesh peer.
  pub(crate) cross_core_mesh: Rc<Cell<bool>>,
  /// Watched-key snapshot stamps.
  pub(crate) watch: Rc<RefCell<WatchStore>>,
  /// Per-tenant inbound replication links.
  pub(crate) repl: RefCell<ReplPlane>,
  /// Outbound PSYNC streams of this core, shared with the CDC tap.
  pub(crate) outbound: Rc<RefCell<OutboundPlane>>,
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
  /// Consolidated ACL invalidation state shared with the CDC handle.
  pub(crate) acl_sync: Rc<RefCell<AclSyncState>>,
  /// Bounded ACL denial log shared with `ACL LOG`.
  pub(crate) acl_log: RefCell<AclLog>,
  /// Cluster node identifier stamped into usage slices.
  node_id: u64,
  /// Worker core index encoded into every wire connection identifier.
  core_id: u32,
  /// Connections accepted by this core since start.
  total_conn: Cell<u64>,
  /// Commands processed by this core since start.
  total_cmd: Cell<u64>,
  /// Fixed-capacity slow-log ring of this core.
  pub(crate) slowlog: RefCell<SlowLog>,
  /// Monitoring sessions of this core.
  pub(crate) monitor: Rc<RefCell<MonitorHub>>,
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

  /// Drains one bounded GC batch of every queued scope in the global GC prefix.
  ///
  /// The queue itself is the durable directory: paging `SYS_VALKEY_GC` and
  /// jumping to the end of each tenant/database queue reclaims work of tenants
  /// this core never cached, including a tenant whose compute node is gone. A
  /// pinned snapshot barrier of this core defers the whole pass, because a
  /// streaming replica still reads the versions a drain would destroy.
  ///
  /// Returns the number of scopes whose drain failed, so the caller can log
  /// them instead of silently swallowing the error.
  pub async fn drain_all_gc(&self, batch: usize) -> usize {
    let mut failed = 0_usize;
    let keyspace_id = self.backend.keyspace().codec().id().get();
    if self.backend.gc_pd().barrier_floor(keyspace_id) == 0 {
      match self.backend.gc_global_scope_li().await {
        Ok(scope_li) => {
          let mut tenant_set = HashSet::new();
          for (tenant_id, phys) in scope_li {
            tenant_set.insert(tenant_id);
            let Ok(store) = self.backend.physical_store(tenant_id, phys) else {
              failed = failed.saturating_add(1);
              continue;
            };
            if store.drain_scope_gc(batch).await.is_err() {
              failed = failed.saturating_add(1);
            }
          }
          for tenant_id in tenant_set {
            let Ok(pubsub_store) = self.backend.physical_store(tenant_id, PhysDb::identity(0))
            else {
              failed = failed.saturating_add(1);
              continue;
            };
            if pubsub_store.drain_pubsub_gc(batch).await.is_err() {
              failed = failed.saturating_add(1);
            }
          }
        }
        Err(_) => failed = failed.saturating_add(1),
      }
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
  /// and no bare function pointer is stored. `core_state` must be the sleep
  /// gate the calling executor actually parks on; a private second state
  /// would swallow every cross-core wake.
  #[must_use]
  pub fn new_with_wake<F>(
    auth: Rc<ValkeyAuthPlane<B>>,
    client: B,
    keyspace: ValkeyKeyspace,
    wake: F,
    core_state: CoreState,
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
      PubSubInbox::new().with_remote_state(wake, core_state),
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
  /// Binds the core-level cross-core server mesh for `WAIT` and pub/sub.
  ///
  /// Callers should invoke [`Self::with_core_id`] before calling this method so
  /// the registered mesh target filters self-core replication echoes accurately.
  #[must_use]
  pub fn with_core_mesh(mut self, mesh: Rc<ValkeyServerMesh>) -> Self {
    for peer in mesh.fanout() {
      self.add_remote_peer(peer.clone());
    }
    mesh.attach(ValkeyMeshTarget::new(
      self.core_id,
      &self.pubsub,
      &self.peer_repl,
      &self.mesh_notify,
    ));
    self.core_mesh = Some(mesh);
    self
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
      cpu_policy: GroupPolicy::default(),
      usage: None,
      pubsub: Rc::new(RefCell::new(PubSubHub::new())),
      mesh_peer: Rc::new(RefCell::new(MeshFanout::new())),
      script_epoch: Rc::new(RefCell::new(HashMap::new())),
      mesh_in: Rc::new(RefCell::new(mesh_in)),
      mesh_notify: Rc::new(Notify::new()),
      peer_repl: Rc::new(RefCell::new(HashMap::new())),
      core_mesh: None,
      cross_core_mesh: Rc::new(Cell::new(false)),
      watch: Rc::new(RefCell::new(WatchStore::new())),
      repl: RefCell::new(ReplPlane::new()),
      outbound: Rc::new(RefCell::new(OutboundPlane::new())),
      active: Rc::new(ActiveSessionTable::new()),
      backend,
      control,
      lua: Rc::new(RefCell::new(HashMap::new())),
      lua_env: SharedLuaEnv::new(),
      acl_sync: Rc::new(RefCell::new(AclSyncState::default())),
      acl_log: RefCell::new(AclLog::default()),
      node_id: 0,
      core_id: 0,
      total_conn: Cell::new(0),
      total_cmd: Cell::new(0),
      slowlog: RefCell::new(SlowLog::new()),
      monitor: Rc::new(RefCell::new(MonitorHub::new())),
    }
  }
}
impl<B: KvClient + 'static, W: RemoteWake> ValkeyServer<B, W> {
  /// Records one accepted connection.
  pub(crate) fn record_connection(&self) {
    self.total_conn.set(self.total_conn.get().saturating_add(1));
  }
  /// Records one processed command, its measured duration and its slow-log slot.
  ///
  /// The raw frame is forwarded as owned bytes; only a slow command pays the
  /// argument-view materialization inside the slow log.
  pub(crate) fn record_command(
    &self,
    session: &ValkeySession,
    arg_li: &[Vec<u8>],
    elapsed_us: u64,
  ) {
    self.total_cmd.set(self.total_cmd.get().saturating_add(1));
    if elapsed_us < SLOWLOG_THRESHOLD_US {
      return;
    }
    self.slowlog_record(session, arg_li, elapsed_us);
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
  /// Group bindings come from the trusted administration service.
  pub fn cpu_policy(&self) -> &GroupPolicy {
    &self.cpu_policy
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
  /// Shares the outbound replication plane with another listener of this core.
  ///
  /// Plaintext and TLS listeners of one worker core share one replication
  /// backlog and one replica attachment list so `WAIT` and `from_core`
  /// summaries stay unified.
  #[must_use]
  pub fn with_shared_outbound_from(mut self, other: &Self) -> Self {
    self.outbound = Rc::clone(&other.outbound);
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

  /// Latest ACL commit TSO observed for one tenant.
  #[must_use]
  pub(crate) fn acl_change_tso(&self, tenant_id: TenantId) -> Option<u64> {
    self.acl_sync.borrow().change_tso.get(&tenant_id).copied()
  }

  /// Advances the ACL change watermark of one tenant, ignoring older commits.
  pub(crate) fn advance_acl_change_tso(&self, tenant_id: TenantId, tso: u64) {
    let mut sync = self.acl_sync.borrow_mut();
    let slot = sync.change_tso.entry(tenant_id).or_insert(0);
    *slot = (*slot).max(tso);
  }

  /// Latest ACL commit TSO observed for one user of one tenant.
  #[must_use]
  pub(crate) fn acl_user_change_tso(&self, tenant_id: TenantId, user_name: &str) -> Option<u64> {
    self
      .acl_sync
      .borrow()
      .user_change_tso
      .get(&(tenant_id, Box::from(user_name)))
      .copied()
  }

  /// Advances the ACL change watermark of one user, ignoring older commits.
  pub(crate) fn advance_acl_user_change_tso(&self, tenant_id: TenantId, user_name: &str, tso: u64) {
    advance_acl_user_change_tso(
      &mut self.acl_sync.borrow_mut().user_change_tso,
      tenant_id,
      user_name,
      tso,
    );
  }

  /// Records one ACL denial in the bounded `ACL LOG` ring.
  pub(crate) fn acl_log_record(&self, session: &ValkeySession, reason: DenyReason, object: &[u8]) {
    let context = if session.in_multi {
      "multi"
    } else {
      "toplevel"
    };
    self.acl_log_record_with(session, reason, context, object);
  }

  /// Records one ACL denial under an explicit execution context.
  pub(crate) fn acl_log_record_with(
    &self,
    session: &ValkeySession,
    reason: DenyReason,
    context: &'static str,
    object: &[u8],
  ) {
    let username = session
      .identity
      .as_ref()
      .map_or("default", |identity| identity.role_name.as_str());
    self.acl_log_entry(AclDeny {
      tenant_id: session.tenant_id(),
      reason,
      context,
      object,
      username,
      client_id: session.client_id,
    });
  }

  /// Records one ACL denial described by `deny`.
  pub(crate) fn acl_log_entry(&self, deny: AclDeny<'_>) {
    self.acl_log.borrow_mut().record(deny);
  }

  /// Records one rejected credential under the tenant it resolved to.
  ///
  /// Upstream stores the attempted user name both as the object and as the
  /// entry user, because the session never authenticated.
  pub(crate) fn acl_log_auth_failure(&self, tenant_id: TenantId, username: &str, client_id: u64) {
    self.acl_log.borrow_mut().record(AclDeny {
      tenant_id,
      reason: DenyReason::Auth,
      context: "toplevel",
      object: username.as_bytes(),
      username,
      client_id,
    });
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
    let mut session = ValkeySession::new(self.version, client_id, token, self.node_id);
    session.peer = peer;
    session.is_tls = wire.is_tls();
    session.sni = sni;
    session.usage_sink = self.usage.as_ref().map(UsageSender::sink);
    let mut conn = ValkeyConn {
      wire,
      session,
      arg_buf: Vec::new(),
      out: LocalBufMut::new(),
      lease: None,
      id: 0,
    };
    self.try_default_login(&mut conn, &abort).await;
    Ok(conn)
  }
  /// Authenticates the deployment default user when one is configured.
  async fn try_default_login(&self, conn: &mut ValkeyConn, abort: &AbortToken) {
    let mut sync = conn.session.acl_sync;
    // The canonical peer text formats into a fixed stack buffer, so one login
    // allocates nothing for the resolver.
    let peer_text = conn
      .wire
      .peer()
      .map(|addr| StackIpText::of(addr.ip().to_canonical()));
    let peer_host = peer_text.as_ref().map(StackIpText::as_str);
    let budget = TimeoutBudget::new(Some(Instant::now() + STARTUP_TIMEOUT), None, None);
    let resolved = {
      let req = self.login_req(conn, "default", None);
      self
        .resolve_login_synced(&req, peer_host, budget, abort, &mut sync)
        .await
    };
    conn.session.acl_sync = sync;
    let Ok(lookup) = resolved else {
      // The deployment default user is not usable for this peer, so the
      // connection must authenticate explicitly.
      conn.session.auth_required = true;
      return;
    };
    if !lookup.allows_implicit_login() {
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
    let scope = conn.session.repl_link.map(|link| link.session.scope);
    let detached = self
      .outbound
      .borrow_mut()
      .detach_client(conn.session.client_id);
    if detached && let Some(scope) = scope {
      self.broadcast_repl_scope(scope.tenant_id, scope.db_id);
    }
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
    let policy = shared_idle_policy(self.auth.as_ref(), &conn.session);
    let Ok((io, tls)) = conn.wire.into_idle() else {
      return RunOutcome::Closed;
    };
    RunOutcome::Idle(Box::new(IdleParkReq {
      io,
      tls,
      abort,
      session: ValkeyIdle::new(conn.session, policy, peer),
      deep_delay_ms: 0,
    }))
  }
  /// Resolves when the session receives either a pub/sub push or a monitor
  /// line, so a parked monitoring loop flushes at once.
  pub(crate) async fn await_outbound(&self, session: &ValkeySession) {
    match &session.monitor {
      Some(_) => {
        hio::select(self.await_push(session), self.await_monitor(session)).await;
      }
      None => self.await_push(session).await,
    }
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
    if let Some(monitor) = &conn.session.monitor
      && monitor.drain(&mut conn.out).is_err()
    {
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

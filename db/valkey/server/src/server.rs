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
  AuthCredential, DatabaseId, EngineKind, Error as BaseError, TenantId, TimeoutBudget,
};
use anydb_engine_spi::{
  ConnLease, DehydratedOverlay, EngineAuthSpi, EngineLoginReq, HandshakeOutcome, IdleParkReq,
  IdleSessionSpi, InlineOutcome, ProtocolServerSpi, RawConn, ResumedConn, RunOutcome,
};
#[cfg(feature = "mock")]
use anydb_kv::MockTiKvClient;
use anydb_kv::TiKvClient;
use anydb_net::{CoreCfg, CoreHook, TlsAcceptorSlot};
use anydb_usage::UsageSender;
use anydb_valkey_proto::{CmdArgList, Request, RequestDecoder, RespVersion, put_pong};
use anydb_valkey_store::ValkeyKeyspace;
use getrandom::fill as fill_random;
use hio::{
  Either, select,
  sync::{AbortSource, AbortToken, Notify},
  time::timeout,
};
use hio_buf::LocalBufMut;
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt};

use crate::{
  auth::ValkeyAuth,
  backend::{ActiveSessionTable, TenantLuaState, ValkeyBackend, await_either_abort},
  command::SessionControl,
  error::{Error, Result},
  meta_store::AclEpochMap,
  pubsub_hub::{PubSubHub, PubSubInbox},
  repl_command::ReplPlane,
  session::{OVERLAY_MAX_BYTE, ValkeySession},
  txn::WatchStore,
  wire::{MAX_INLINE_LINE, ValkeyIo, ValkeyWire},
};

const _: () = assert!(size_of::<ValkeyIdle>() <= OVERLAY_MAX_BYTE);

/// Bound on one complete login negotiation.
const STARTUP_TIMEOUT: Duration = Duration::from_secs(5);
/// Bytes of the per-connection cancel secret.
const CANCEL_SECRET_BYTE: usize = 16;

/// Cancel secret of every live driver connection.
type CancelMap = HashMap<u64, [u8; CANCEL_SECRET_BYTE]>;

/// Active Valkey session transport and state.
pub struct ValkeyConn {
  /// Buffered RESP transport.
  pub(crate) wire: ValkeyWire,
  /// Session state.
  pub(crate) session: Box<ValkeySession>,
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

/// Idle Valkey session state kept while a socket rests in the idle pool.
pub struct ValkeyIdle {
  /// Live session state; `None` only when dehydration dropped it.
  pub session: Option<Box<ValkeySession>>,
  /// Peer address used to rebuild the connection.
  pub peer: Option<SocketAddr>,
  /// RESP dialect captured at dehydration time.
  pub version: RespVersion,
  /// Selected database captured at dehydration time.
  pub db_id: DatabaseId,
  /// Relative idle-session timeout carried by the session.
  pub idle_timeout_ms: u64,
  /// Whether the transport had no buffered request byte at parking time.
  pub wire_clean: bool,
}

impl ValkeyIdle {
  /// Wraps one session for idle parking.
  #[must_use]
  pub fn new(session: Box<ValkeySession>, peer: Option<SocketAddr>, wire_clean: bool) -> Self {
    let idle_timeout_ms = session.idle_timeout_ms();
    Self {
      version: session.version,
      db_id: session.db_id,
      session: Some(session),
      peer,
      idle_timeout_ms,
      wire_clean,
    }
  }
}

impl IdleSessionSpi for ValkeyIdle {
  fn can_dehydrate(&self) -> bool {
    self.wire_clean
      && self
        .session
        .as_deref()
        .is_some_and(ValkeySession::is_clean_idle)
  }

  #[inline]
  fn idle_timeout_ms(&self) -> u64 {
    self.idle_timeout_ms
  }

  fn dehydrate_overlay(&mut self) -> Option<DehydratedOverlay> {
    let session = self.session.as_mut()?;
    let payload = session.encode_overlay();
    session.clear_dehydrated();
    Some(DehydratedOverlay {
      epoch: 0,
      payload: payload.into_boxed_slice(),
    })
  }

  fn rehydrate_overlay(&mut self, _epoch: u64, payload: &[u8]) -> CoreResult<(), BaseError> {
    let Some(session) = self.session.as_mut() else {
      return Err(BaseError::Protocol("Valkey idle session state is gone"));
    };
    if payload.is_empty() {
      session.version = self.version;
      session.select(self.db_id.get());
      return Ok(());
    }
    session.restore_overlay(payload).map_err(BaseError::from)
  }
}

/// Per-core Valkey protocol server.
pub struct ValkeyServer {
  /// Dialect a fresh connection starts in.
  version: RespVersion,
  /// Login resolver and connection-slot accounting.
  auth: Rc<ValkeyAuth>,
  /// Reserved connection slot of every live driver identifier.
  guard: Rc<RefCell<HashMap<u64, ConnLease>>>,
  /// Per-connection cancel secret of every live driver identifier.
  cancel: Rc<RefCell<CancelMap>>,
  /// TLS acceptor of this listener, when the daemon configured one.
  tls: Option<TlsAcceptorSlot>,
  /// Deployment default tenant used when no routing hint is present.
  default_tenant: Option<LocalHipStr<'static>>,
  /// Billing ring shared with the Infra core.
  usage: Option<UsageSender>,
  /// Per-core pub/sub subscriber registry.
  pub(crate) pubsub: Rc<RefCell<PubSubHub>>,
  /// Cross-core publish inbox of this worker core.
  pub(crate) mesh_in: Rc<PubSubInbox>,
  /// Watched-key snapshot stamps.
  pub(crate) watch: Rc<RefCell<WatchStore>>,
  /// Per-tenant inbound replication links.
  pub(crate) repl: RefCell<ReplPlane>,
  /// Live sessions indexed by `client_id` for `CLIENT KILL`.
  pub(crate) active: Rc<ActiveSessionTable>,
  /// Optional key-value backend serving store commands and Lua `redis.call`.
  pub(crate) backend: Option<ValkeyBackend>,
  /// Per-tenant Lua function registries and script caches.
  pub(crate) lua: Rc<RefCell<HashMap<TenantId, TenantLuaState>>>,
  /// Per-tenant cached ACL metadata epoch for cross-node sync.
  pub(crate) acl_epoch: AclEpochMap,
  /// Cluster node identifier stamped into usage slices.
  node_id: u64,
  /// Next wire connection identifier.
  conn_id: Cell<u64>,
}

impl Default for ValkeyServer {
  #[inline]
  fn default() -> Self {
    Self::new(RespVersion::Resp2)
  }
}

impl ValkeyServer {
  /// Builds a server for one negotiated RESP dialect with an empty auth plane.
  #[must_use]
  pub fn new(version: RespVersion) -> Self {
    Self::with_auth_version(ValkeyAuth::default(), version)
  }

  /// Builds a server sharing one per-core auth plane.
  #[must_use]
  pub fn with_auth(auth: ValkeyAuth) -> Self {
    Self::with_auth_version(auth, RespVersion::Resp2)
  }

  /// Builds a server sharing one already-shared per-core auth plane.
  #[must_use]
  pub fn from_shared(auth: Rc<ValkeyAuth>) -> Self {
    Self::from_shared_version(auth, RespVersion::Resp2)
  }

  /// Builds a server sharing one per-core auth plane and dialect.
  #[must_use]
  pub fn with_auth_version(auth: ValkeyAuth, version: RespVersion) -> Self {
    Self::from_shared_version(Rc::new(auth), version)
  }

  /// Builds a server sharing an auth plane and starting dialect.
  #[must_use]
  pub fn from_shared_version(auth: Rc<ValkeyAuth>, version: RespVersion) -> Self {
    let default_tenant = auth
      .default_tenant()
      .map(|name| LocalHipStr::from(name.to_owned()));
    Self {
      version,
      auth,
      guard: Rc::new(RefCell::new(HashMap::new())),
      cancel: Rc::new(RefCell::new(HashMap::new())),
      tls: None,
      default_tenant,
      usage: None,
      pubsub: Rc::new(RefCell::new(PubSubHub::new())),
      mesh_in: Rc::new(PubSubInbox::new(Rc::new(Notify::new()))),
      watch: Rc::new(RefCell::new(WatchStore::new())),
      repl: RefCell::new(ReplPlane::new()),
      active: Rc::new(ActiveSessionTable::new()),
      backend: None,
      lua: Rc::new(RefCell::new(HashMap::new())),
      acl_epoch: AclEpochMap::default(),
      node_id: 0,
      conn_id: Cell::new(0),
    }
  }

  /// Attaches a live TiKV client so store and Lua commands run against storage.
  #[must_use]
  pub fn with_tikv(mut self, client: TiKvClient, keyspace: ValkeyKeyspace) -> Self {
    self.backend = Some(ValkeyBackend::tikv(client, keyspace));
    self
  }

  /// Attaches an in-memory mock TiKV client for local and integration tests.
  #[cfg(feature = "mock")]
  #[must_use]
  pub fn with_mock_store(mut self, client: MockTiKvClient, keyspace: ValkeyKeyspace) -> Self {
    self.backend = Some(ValkeyBackend::mock(client, keyspace));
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

  /// Stamps the cluster node identifier into every usage slice.
  #[must_use]
  pub fn with_node_id(mut self, node_id: u64) -> Self {
    self.node_id = node_id;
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
  pub fn hook(&self) -> ValkeyHook {
    ValkeyHook {
      auth: Rc::clone(&self.auth),
      guard: Rc::clone(&self.guard),
      cancel: Rc::clone(&self.cancel),
    }
  }

  /// Login resolver shared by every session of this core.
  #[inline]
  #[must_use]
  pub fn auth(&self) -> &ValkeyAuth {
    self.auth.as_ref()
  }

  /// Deployment default tenant used when no routing hint is present.
  #[inline]
  #[must_use]
  pub(crate) fn default_tenant(&self) -> Option<&str> {
    self.default_tenant.as_ref().map(LocalHipStr::as_str)
  }

  /// Kills one active connection by wire `client_id`.
  pub(crate) fn kill_session_by_id(&self, client_id: u64) -> u64 {
    self.active.kill_by_id(client_id)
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

  /// Allocates the next wire connection identifier.
  fn next_client_id(&self) -> u64 {
    let seq = self.conn_id.get().wrapping_add(1).max(1);
    self.conn_id.set(seq);
    let mut raw = [0_u8; 8];
    let random = if fill_random(&mut raw).is_ok() {
      u64::from_le_bytes(raw)
    } else {
      0
    };
    (seq << 32) | (random & 0xFFFF_FFFF)
  }

  /// Negotiates one accepted transport into an authenticated connection.
  async fn login(&self, raw: RawConn, abort: AbortToken) -> Result<ValkeyConn> {
    if abort.is_aborted() {
      return Err(Error::Base(BaseError::Canceled));
    }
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
          ValkeyWire::new(ValkeyIo::Tls(tls), peer),
          captured.map(|host| LocalHipStr::from(String::from(host))),
        )
      }
      None => (ValkeyWire::new(ValkeyIo::Tcp(stream), peer), None),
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
      lease: None,
      id: 0,
    };
    self.try_default_login(&mut conn, &abort).await;
    Ok(conn)
  }

  /// Authenticates the deployment default user when one is configured.
  async fn try_default_login(&self, conn: &mut ValkeyConn, abort: &AbortToken) {
    let req = self.login_req(conn, "default", None);
    let peer_host = conn
      .wire
      .peer()
      .map(|addr| addr.ip().to_canonical().to_string());
    let budget = TimeoutBudget::new(Some(Instant::now() + STARTUP_TIMEOUT), None, None);
    let Ok(lookup) = self
      .resolve_login_synced(&req, peer_host.as_deref(), budget, abort)
      .await
    else {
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
  async fn close_conn(&self, mut conn: ValkeyConn) {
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
  fn park_conn(&self, mut conn: ValkeyConn, abort: AbortToken) -> RunOutcome<ValkeyIdle> {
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
    let (io, tls) = conn.wire.into_idle();
    RunOutcome::Idle(Box::new(IdleParkReq {
      io,
      tls,
      abort,
      session: ValkeyIdle::new(conn.session, peer, wire_clean),
      deep_delay_ms: 0,
    }))
  }

  /// Flushes every push frame queued for one subscribed connection.
  ///
  /// Returns `false` when the reply or the outbox encoding failed, so the
  /// caller closes the connection instead of dropping the frame silently.
  async fn flush_push(&self, conn: &mut ValkeyConn) -> bool {
    let mut out = LocalBufMut::new();
    if self.take_push(&mut conn.session, &mut out).is_err() {
      return false;
    }
    if out.is_empty() {
      return true;
    }
    let write = conn.wire.write_reply(&mut out).await;
    let reply_byte = conn.wire.take_tx_byte();
    conn.session.add_usage(reply_byte, 0, 0, 0);
    write.is_ok()
  }
}

/// Driver hook that releases the connection slot of a parked socket.
pub struct ValkeyHook {
  /// Shared per-core login resolver.
  auth: Rc<ValkeyAuth>,
  /// Reserved connection slot of every live driver identifier.
  guard: Rc<RefCell<HashMap<u64, ConnLease>>>,
  /// Cancel secret of every live driver identifier.
  cancel: Rc<RefCell<CancelMap>>,
}

impl CoreHook<ValkeyServer> for ValkeyHook {
  fn conn_started(&self, id: u64, conn: &mut ValkeyConn) {
    conn.id = id;
    conn.session.driver_id = id;
    self.cancel.borrow_mut().insert(id, conn.session.token);
    if let Some(lease) = conn.lease.take() {
      self.guard.borrow_mut().insert(id, lease);
    }
  }

  async fn conn_closed(&self, id: u64) {
    self.cancel.borrow_mut().remove(&id);
    let lease = self.guard.borrow_mut().remove(&id);
    if let Some(lease) = lease {
      let _ = self.auth.release_conn_lease(lease).await;
    }
  }
}

impl ProtocolServerSpi for ValkeyServer {
  type Conn = ValkeyConn;
  type Idle = ValkeyIdle;

  async fn handshake(
    &self,
    raw: RawConn,
    abort: AbortToken,
  ) -> CoreResult<HandshakeOutcome<Self::Conn>, BaseError> {
    self
      .login(raw, abort)
      .await
      .map(HandshakeOutcome::Conn)
      .map_err(BaseError::from)
  }

  async fn run_active(
    &self,
    conn: Self::Conn,
    abort: AbortToken,
    idle_park_delay: Duration,
  ) -> RunOutcome<Self::Idle> {
    let mut conn = conn;
    let kill_src = AbortSource::new();
    let kill_tok = kill_src.token();
    self.active.register(&conn.session, kill_src);
    let mut handled = false;
    loop {
      if abort.is_aborted() || kill_tok.is_aborted() {
        self.close_conn(conn).await;
        return RunOutcome::Closed;
      }
      // The flush is unconditional because the connection that drained the
      // mesh inbox may have unsubscribed between the wake and this boundary;
      // its drain still has to deliver to every local subscriber.
      if !self.flush_push(&mut conn).await {
        self.close_conn(conn).await;
        return RunOutcome::Closed;
      }
      let clean = conn.is_clean_idle();
      if handled && clean && idle_park_delay.is_zero() {
        return self.park_conn(conn, abort);
      }
      let read = if handled && clean {
        // A targeted `CLIENT KILL` must interrupt a parked read immediately,
        // instead of waiting for the idle delay to expire or for one more
        // command to arrive before `kill_tok` is checked again.
        match select(
          await_either_abort(&abort, &kill_tok),
          timeout(idle_park_delay, conn.wire.read_command()),
        )
        .await
        {
          Either::Left(()) => {
            self.close_conn(conn).await;
            return RunOutcome::Closed;
          }
          Either::Right(Ok(result)) => result,
          Either::Right(Err(_)) if conn.wire.is_clean_idle() => {
            return self.park_conn(conn, abort);
          }
          Either::Right(Err(_)) => match select(
            await_either_abort(&abort, &kill_tok),
            conn.wire.read_command(),
          )
          .await
          {
            Either::Left(()) => {
              self.close_conn(conn).await;
              return RunOutcome::Closed;
            }
            Either::Right(result) => result,
          },
        }
      } else if conn.session.subscribed {
        // A subscribed connection is never a clean idle one, so a publish that
        // targets it has to interrupt the read instead of waiting for the next
        // command, otherwise the push would sit in the outbox forever.
        let wake = self.await_push(&conn.session);
        match select(
          await_either_abort(&abort, &kill_tok),
          select(conn.wire.read_command(), wake),
        )
        .await
        {
          Either::Left(()) => {
            self.close_conn(conn).await;
            return RunOutcome::Closed;
          }
          Either::Right(Either::Left(result)) => result,
          Either::Right(Either::Right(())) => continue,
        }
      } else {
        match select(
          await_either_abort(&abort, &kill_tok),
          conn.wire.read_command(),
        )
        .await
        {
          Either::Left(()) => {
            self.close_conn(conn).await;
            return RunOutcome::Closed;
          }
          Either::Right(result) => result,
        }
      };
      let arg_li = match read {
        Ok(Some(arg_li)) => arg_li,
        Ok(None) | Err(_) => {
          self.close_conn(conn).await;
          return RunOutcome::Closed;
        }
      };
      handled = true;
      let started = Instant::now();
      let mut out = LocalBufMut::new();
      let control = match self
        .execute(&mut conn.session, &arg_li, &mut out, &abort)
        .await
      {
        Ok(control) => control,
        Err(_) => {
          self.close_conn(conn).await;
          return RunOutcome::Closed;
        }
      };
      self.active.sync(&conn.session);
      if let Some(lease) = conn.session.lease.take() {
        if conn.id != 0 {
          self.guard.borrow_mut().insert(conn.id, lease);
        } else {
          conn.lease = Some(lease);
        }
      }
      let write = conn.wire.write_reply(&mut out).await;
      let reply_byte = conn.wire.take_tx_byte();
      let request_byte = arg_li.iter().fold(0_u64, |acc, arg| {
        acc.saturating_add(u64::try_from(arg.len()).unwrap_or(u64::MAX))
      });
      let cpu_us = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
      conn
        .session
        .add_usage(request_byte.saturating_add(reply_byte), 0, 0, cpu_us);
      if write.is_err() || control == SessionControl::Close {
        self.close_conn(conn).await;
        return RunOutcome::Closed;
      }
      conn.session.buffered_byte = conn.wire.buffered_byte();
      conn.session.partial_frame = conn.session.buffered_byte > 0;
    }
  }

  async fn resume(
    &self,
    idle: ResumedConn<Self::Idle>,
    abort: AbortToken,
  ) -> CoreResult<Self::Conn, BaseError> {
    if abort.is_aborted() {
      return Err(BaseError::Canceled);
    }
    let ResumedConn {
      io,
      tls,
      session,
      rx_prefix,
      ..
    } = idle;
    let ValkeyIdle { session, peer, .. } = session;
    let Some(session) = session else {
      return Err(BaseError::Protocol("Valkey idle session state is gone"));
    };
    Ok(ValkeyConn {
      wire: ValkeyWire::with_prefix(ValkeyIo::from_idle(io, tls), peer, &rx_prefix),
      session,
      lease: None,
      id: 0,
    })
  }

  fn try_inline_idle(
    &self,
    slot: &mut Self::Idle,
    rx_buf: &[u8],
    tx_buf: &mut Vec<u8>,
  ) -> InlineOutcome {
    let Some(session) = slot.session.as_deref() else {
      return InlineOutcome::Close;
    };
    if !session.authenticated() {
      return InlineOutcome::Unpark;
    }
    let mut decoder = RequestDecoder::new(rx_buf);
    let request = match decoder.next_request() {
      Ok(Some(request)) => request,
      Ok(None) | Err(_) => return InlineOutcome::Unpark,
    };
    let consumed = decoder.position();
    if consumed > MAX_INLINE_LINE && matches!(&request, Request::Inline(_)) {
      return InlineOutcome::Close;
    }
    let arg_li = match request {
      Request::Frame(frame) => match CmdArgList::from_frame(&frame) {
        Ok(list) => list
          .arg_li()
          .iter()
          .map(|arg| arg.as_bytes().to_vec())
          .collect::<Vec<_>>(),
        Err(_) => return InlineOutcome::Unpark,
      },
      Request::Inline(arg_li) => arg_li.iter().map(|arg| arg.as_bytes().to_vec()).collect(),
    };
    let Some(name) = arg_li.first() else {
      return InlineOutcome::Unpark;
    };
    if !name.eq_ignore_ascii_case(b"PING")
      || arg_li.len() != 1
      || !session.policy.allows_command(b"PING")
    {
      // A message argument or a denied PING must reach the normal handler so
      // the echo and the ACL verdict stay identical to the active path.
      return InlineOutcome::Unpark;
    }
    let mut out = LocalBufMut::new();
    if put_pong(&mut out).is_err() {
      return InlineOutcome::Close;
    }
    tx_buf.extend_from_slice(out.as_slice());
    InlineOutcome::Handled { consumed }
  }

  fn handle_cancel(&self, id: u64, secret: &[u8]) -> bool {
    let Some(expected) = self.cancel.borrow().get(&id).copied() else {
      return false;
    };
    secret_match(secret, &expected)
  }
}

/// Constant-time match of one cancel secret.
fn secret_match(raw: &[u8], expected: &[u8; CANCEL_SECRET_BYTE]) -> bool {
  raw.len() == expected.len()
    && raw
      .iter()
      .zip(expected)
      .fold(0_u8, |acc, (a, b)| acc | (a ^ b))
      == 0
}

/// Network tunables a Valkey core listener starts with.
#[must_use]
pub fn core_cfg() -> CoreCfg {
  CoreCfg::default()
}

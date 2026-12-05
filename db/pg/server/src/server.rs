//! Per-core PostgreSQL listener front end over [`anydb_net::CoreServer`].
//!
//! The generic driver owns acceptance, idle dehydration, inline serving, the
//! one-hertz sweep and graceful shutdown. This module implements
//! [`ProtocolServerSpi`] for the PostgreSQL wire protocol and a [`CoreHook`]
//! that releases admission slots and delivers the shutdown diagnostic.

use core::{
  cell::{Cell, RefCell},
  future::Future,
  marker::PhantomData,
  ops::{Deref, DerefMut},
  result::Result as StdResult,
  time::Duration,
};
use std::{borrow::Cow, io::Error as IoError, rc::Rc, time::Instant};

use anydb_base::{Error as BaseError, TimeoutBudget, TimeoutKind, now_us};
use anydb_engine_spi::{
  ConnLease, HandshakeOutcome, IdleTlsMode, InlineOutcome, ProtocolServerSpi, RawConn,
  ResumedConn as NetResumedConn, RunOutcome, SessionIdentity,
};
use anydb_net::{
  CancelRegistry, CancelReq, CoreCfg, CoreHook, CoreServer, CoreStat, IoStream, Shutdown,
};
use anydb_pg_err::{PgDiag, SQLSTATE_ADMIN_SHUTDOWN, SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION};
use anydb_pg_net::{
  Conn, Error as AnydbPgNetError, IdleState, Incoming, Listener, NetCfg, negotiate,
};
use anydb_pg_proto::{
  AuthLookupSpi, BeMessage, CLIENT_ENCODING, DATE_STYLE, INTEGER_DATETIMES, PgResult,
  ReplHandlerSpi, SERVER_ENCODING, SERVER_VERSION, SERVER_VERSION_NUM, STANDARD_CONFORMING_STRINGS,
  Severity, SqlSessionSpi, TIME_ZONE, TransactionStatus,
};
use hio::{
  sync::{AbortSource, AbortToken, Notify},
  time::timeout,
};
use ihash::HashMap;

use crate::{
  auth,
  cancel::{
    self, CancelCfg, CancelMatch, IdleCancelMap, PidAlloc, idle_cancel_map, register_active,
    reregister,
  },
  encode,
  error::{Error, Result},
  guc::{GUC_OFF, GucState, ON_CONFLICT_DEFER_AUTOID, SESSION_REPLICATION_ROLE},
  idle::PgIdleSession,
  query::PrepTable,
  session::{ActiveCancel, ActiveSession, RunEnd, SessionSeed, pinned},
  startup::{ServerCfg, StartupReq},
  timeout::{cancel_diag, timeout_diag},
};

/// Creates the engine-side handles of one authenticated session.
pub trait SessionOpenSpi {
  /// Executor handle of one session.
  type Session: SqlSessionSpi;
  /// Replication handler of one replication connection.
  type Repl: ReplHandlerSpi;

  /// Opens the executor session.
  fn open_session(
    &mut self,
    auth: &SessionIdentity,
  ) -> impl Future<Output = PgResult<Self::Session>>;

  /// Opens the replication handler.
  fn open_repl(&mut self, auth: &SessionIdentity) -> impl Future<Output = PgResult<Self::Repl>>;
}

impl<O> SessionOpenSpi for &mut O
where
  O: SessionOpenSpi,
{
  type Session = O::Session;
  type Repl = O::Repl;

  async fn open_session(&mut self, auth: &SessionIdentity) -> PgResult<Self::Session> {
    (**self).open_session(auth).await
  }

  async fn open_repl(&mut self, auth: &SessionIdentity) -> PgResult<Self::Repl> {
    (**self).open_repl(auth).await
  }
}

/// `ParameterStatus` values in the PostgreSQL 19 startup order.
const PARAM_BURST: [(&str, &str); 11] = [
  ("server_version", SERVER_VERSION),
  ("server_version_num", SERVER_VERSION_NUM),
  ("server_encoding", SERVER_ENCODING),
  ("client_encoding", CLIENT_ENCODING),
  ("DateStyle", DATE_STYLE),
  ("TimeZone", TIME_ZONE),
  ("integer_datetimes", INTEGER_DATETIMES),
  ("standard_conforming_strings", STANDARD_CONFORMING_STRINGS),
  ("default_transaction_read_only", "off"),
  ("in_hot_standby", "off"),
  ("IntervalStyle", "postgres"),
];

/// SCRAM iteration count reported in `ParameterStatus`.
const SCRAM_ITERATIONS: &str = "4096";

/// `ReadyForQuery('I')` frame emitted by an in-place `Sync`.
const READY_IDLE: [u8; 6] = *b"Z\0\0\0\x05I";
/// Smallest valid frame length field, which covers only itself.
const MIN_FRAME_LEN: usize = 4;

/// Phantom marker binding the session and replication types.
type PairMark<S, R> = PhantomData<fn() -> (S, R)>;

/// `FATAL` message sent to every backend during administrator shutdown.
const ADMIN_SHUTDOWN_MSG: &str = "terminating connection due to administrator command";

/// Live connection counts of one server core.
pub type ServerStat = CoreStat;

/// Single-core handoff of one non-`Clone` login service between handshake
/// tasks.
///
/// A task takes the value for one catalog or executor call and puts it back
/// when its guard drops, so a cancelled task can never lose the service. The
/// `RefCell` borrow itself is confined to the take and restore statements and
/// never spans an await point. Waiting resumes through [`Notify`], whose
/// stored permit closes the race between a failed take and the next wait.
struct CoreSlot<T> {
  /// Value while no task holds it.
  value: RefCell<Option<T>>,
  /// Wakes one waiter when the value returns.
  ready: Notify,
}

impl<T> CoreSlot<T> {
  /// Wraps one service for shared use by the handshake tasks of this core.
  #[inline]
  const fn new(value: T) -> Self {
    Self {
      value: RefCell::new(Some(value)),
      ready: Notify::new(),
    }
  }

  /// Takes the service, waiting until the current holder returns it.
  async fn hold(&self) -> SlotGuard<'_, T> {
    loop {
      let taken = { self.value.borrow_mut().take() };
      if let Some(value) = taken {
        return SlotGuard {
          slot: self,
          value: Some(value),
        };
      }
      self.ready.notified().await;
    }
  }
}

/// Exclusive borrow of one [`CoreSlot`] value.
struct SlotGuard<'a, T> {
  /// Slot that owns the value while this guard is alive.
  slot: &'a CoreSlot<T>,
  /// Value taken from the slot.
  value: Option<T>,
}

impl<T> Deref for SlotGuard<'_, T> {
  type Target = T;

  #[inline]
  fn deref(&self) -> &Self::Target {
    self
      .value
      .as_ref()
      .expect("slot guard always holds its value")
  }
}

impl<T> DerefMut for SlotGuard<'_, T> {
  #[inline]
  fn deref_mut(&mut self) -> &mut Self::Target {
    self
      .value
      .as_mut()
      .expect("slot guard always holds its value")
  }
}

impl<T> Drop for SlotGuard<'_, T> {
  #[inline]
  fn drop(&mut self) {
    *self.slot.value.borrow_mut() = self.value.take();
    self.slot.ready.notify_one();
  }
}

/// One server core.
pub struct Server<S, R, A> {
  /// Listener and session policy.
  cfg: ServerCfg,
  /// Login metadata resolver shared by every handshake of this core.
  auth: A,
  /// Cancel router and inbox.
  cancel: Option<CancelCfg>,
  /// Active cancel registry.
  registry: CancelRegistry,
  /// Cancel entries of parked connections.
  idle_cancel: IdleCancelMap,
  /// Backend process id allocator.
  pid: RefCell<PidAlloc>,
  /// Reserved lease of every live connection, keyed by backend pid.
  guard_map: Rc<RefCell<HashMap<u32, ConnLease>>>,
  /// Driver connection identifier to backend process id.
  id_pid: Rc<RefCell<HashMap<u64, u32>>>,
  /// Live connection counters published to the daemon.
  stat: CoreStat,
  /// Set when the core enters graceful shutdown.
  shutting_down: Rc<Cell<bool>>,
  /// Session and replication types.
  marker: PairMark<S, R>,
}

impl<S, R, A> Server<S, R, A>
where
  S: SqlSessionSpi + 'static,
  R: ReplHandlerSpi + 'static,
  A: AuthLookupSpi + 'static,
{
  /// Creates a server on the calling core.
  ///
  /// The idle pool is built by [`anydb_net::CoreServer`] inside [`Self::run`],
  /// so construction cannot fail today; the fallible signature keeps the
  /// launcher stable.
  ///
  /// # Errors
  ///
  /// Reserved for listener or policy validation.
  pub fn new(cfg: ServerCfg, auth: A, cancel: Option<CancelCfg>) -> Result<Self> {
    let core = cancel.as_ref().map_or(0, |cancel| cancel.core);
    Ok(Self {
      cfg,
      auth,
      cancel,
      registry: CancelRegistry::new(),
      idle_cancel: idle_cancel_map(),
      pid: RefCell::new(PidAlloc::new(core)),
      guard_map: Rc::new(RefCell::new(HashMap::default())),
      id_pid: Rc::new(RefCell::new(HashMap::default())),
      stat: CoreStat::new(),
      shutting_down: Rc::new(Cell::new(false)),
      marker: PhantomData,
    })
  }

  /// Number of connections currently parked in the idle set.
  #[inline]
  pub fn idle_len(&self) -> usize {
    usize::try_from(self.stat.idle()).unwrap_or(usize::MAX)
  }

  /// Live connection counters of this core.
  #[inline]
  pub fn stat(&self) -> ServerStat {
    self.stat.clone()
  }

  /// Serves accepted connections until shutdown.
  ///
  /// The generic driver owns acceptance, idle dehydration and graceful drain;
  /// this method only assembles the protocol handler and its lifecycle hook.
  ///
  /// # Errors
  ///
  /// Returns only an accept failure; per-connection failures close that
  /// connection and leave the listener running.
  pub async fn run<O>(self, listener: Listener, stop: Shutdown, open: O) -> Result<()>
  where
    O: SessionOpenSpi<Session = S, Repl = R> + 'static,
  {
    let (net_listener, net_cfg) = listener.into_raw();
    let cancel_port = self.cancel.as_ref().map(|cancel| cancel.port.clone());
    let stat = self.stat.clone();
    let core_cfg = CoreCfg {
      idle_park_delay: self.cfg.idle_park_delay,
      deep_idle: self.cfg.deep_idle,
      idle_sweep: self.cfg.idle_sweep,
      idle_batch: self.cfg.idle_batch,
      shutdown_grace: self.cfg.shutdown_grace,
    };
    let server = Rc::new(self);
    let handler = PgHandler {
      server: Rc::clone(&server),
      open: CoreSlot::new(open),
      net: net_cfg,
    };
    let hook = PgHook {
      server: Rc::clone(&server),
    };
    let mut core =
      CoreServer::with_hook(net_listener, handler, hook, core_cfg, stop).map_err(from_net_err)?;
    if let Some(port) = cancel_port {
      core = core.with_cancel(port);
    }
    core = core.with_stat(stat);
    core.run().await.map_err(from_net_err)
  }

  /// Negotiates and runs one accepted connection.
  ///
  /// `sni_host` is the TLS server name reported by the transport integration.
  /// A caller that cannot observe SNI passes `None`; tenant routing then falls
  /// back to the startup parameters.
  ///
  /// # Errors
  ///
  /// Returns a transport failure. Protocol and authentication failures are
  /// reported to the client and close only this connection.
  pub async fn serve_conn<O>(
    &mut self,
    conn: Conn,
    sni_host: Option<&str>,
    open: &mut O,
  ) -> Result<()>
  where
    O: SessionOpenSpi<Session = S, Repl = R>,
  {
    let open_slot = CoreSlot::new(open);
    let Some(seed) = self.login_session(conn, sni_host, &open_slot).await? else {
      return Ok(());
    };
    let end = ActiveSession::new(seed).run().await?;
    self.finish_session(end).await;
    Ok(())
  }

  /// Authenticates one negotiated connection and builds its active session.
  async fn login_session<O>(
    &self,
    mut conn: Conn,
    sni_host: Option<&str>,
    open: &CoreSlot<O>,
  ) -> Result<Option<SessionSeed<S, R>>>
  where
    O: SessionOpenSpi<Session = S, Repl = R>,
  {
    let deadline = Instant::now() + self.cfg.startup_timeout;
    let is_tls = conn.stream.io().is_tls();
    let (code, body) = {
      let rem = deadline.saturating_duration_since(Instant::now());
      let packet = match timeout(rem, conn.read_startup()).await {
        Ok(res) => res?,
        Err(_) => {
          reject(&mut conn, &startup_timeout_diag()).await?;
          return Ok(None);
        }
      };
      (packet.code, packet.body.to_vec())
    };
    let req = match StartupReq::parse(code, &body, is_tls, sni_host) {
      Ok(req) => req,
      Err(err) => {
        let diag = err.diag();
        reject(&mut conn, &diag).await?;
        return Ok(None);
      }
    };
    // A newer minor version or an unknown `_pq_.*` parameter is answered
    // before authentication, exactly as `ProcessStartupPacket` does.
    if let Some(version) = req.negotiate_version() {
      encode::send_be(
        &mut conn,
        &BeMessage::NegotiateProtocolVersion {
          version,
          unrecognized_option_li: Cow::Owned(req.unrecognized_option_li.clone()),
        },
      )?;
      conn.flush().await?;
    }

    if self.cfg.requires_tls() && !is_tls {
      let diag = PgDiag::new(
        SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION,
        "TLS connection required",
      );
      reject(&mut conn, &diag).await?;
      return Ok(None);
    }

    // A missing user name is a startup-level rejection: resolve it before the
    // catalog lookup and the admission slot so neither is touched.
    let user = match req.user() {
      Ok(user) => user,
      Err(err) => {
        reject(&mut conn, &err.diag()).await?;
        return Ok(None);
      }
    };

    let default_tenant = self.cfg.default_tenant.as_deref();
    let login_req = req.login_req(default_tenant);
    // The catalog lookup borrows the resolver only for its own future; the
    // SCRAM exchange below runs outside every shared slot so a slow client
    // never serializes another handshake.
    let rem = deadline.saturating_duration_since(Instant::now());
    let startup_budget = TimeoutBudget::new(Some(deadline), None, None);
    let startup_abort = AbortSource::new();
    let startup_token = startup_abort.token();
    let lookup = match timeout(
      rem,
      self.auth.lookup(&login_req, startup_budget, &startup_token),
    )
    .await
    {
      Ok(Ok(lookup)) => lookup,
      Ok(Err(diag)) => {
        reject(&mut conn, &diag).await?;
        return Ok(None);
      }
      Err(_) => {
        reject(&mut conn, &startup_timeout_diag()).await?;
        return Ok(None);
      }
    };
    if lookup.identity.require_tls && !is_tls {
      let diag = PgDiag::new(
        SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION,
        "tenant requires TLS",
      );
      reject(&mut conn, &diag).await?;
      return Ok(None);
    }
    // An expired `VALID UNTIL` is reported as an authentication failure, so a
    // client cannot distinguish it from a wrong password.
    if lookup
      .valid_until_us
      .is_some_and(|valid_until| valid_until <= u64::try_from(now_us()).unwrap_or(0))
    {
      reject(&mut conn, &auth::auth_failure(user)).await?;
      return Ok(None);
    }

    let rem = deadline.saturating_duration_since(Instant::now());
    let guard = match timeout(
      rem,
      self
        .auth
        .acquire_conn_slot(&lookup, startup_budget, &startup_token),
    )
    .await
    {
      Ok(Ok(guard)) => guard,
      Ok(Err(diag)) => {
        reject(&mut conn, &diag).await?;
        return Ok(None);
      }
      Err(_) => {
        reject(&mut conn, &startup_timeout_diag()).await?;
        return Ok(None);
      }
    };

    let Some(verifier) = lookup.scram_verifier() else {
      self.release_guard(guard).await;
      reject(&mut conn, &auth::auth_failure(user)).await?;
      return Ok(None);
    };
    let rem = deadline.saturating_duration_since(Instant::now());
    match timeout(rem, auth::scram_handshake(&mut conn, verifier)).await {
      Ok(Ok(())) => {}
      Ok(Err(err)) => {
        self.release_guard(guard).await;
        reject(&mut conn, &err.diag()).await?;
        return Ok(None);
      }
      Err(_) => {
        self.release_guard(guard).await;
        reject(&mut conn, &startup_timeout_diag()).await?;
        return Ok(None);
      }
    }

    let session_auth = lookup.identity.clone();
    let pid = self
      .pid
      .borrow_mut()
      .next(self.cancel.as_ref().map(|cancel| &cancel.hub));
    let conn_epoch = fastrand::u64(..);
    let (secret, token) = register_active(&self.registry, pid, conn_epoch, req.proto_ver);
    let rem = deadline.saturating_duration_since(Instant::now());
    match timeout(
      rem,
      write_startup_done(
        &mut conn,
        &session_auth,
        req.param.get("application_name"),
        pid,
        secret.as_bytes(),
      ),
    )
    .await
    {
      Ok(Ok(())) => {}
      Ok(Err(err)) => {
        self.registry.remove(pid);
        self.release_guard(guard).await;
        return Err(err);
      }
      Err(_) => {
        self.registry.remove(pid);
        self.release_guard(guard).await;
        return Err(Error::State("startup write timed out"));
      }
    }

    let rem = deadline.saturating_duration_since(Instant::now());
    let mut session = match timeout(rem, async {
      let mut open = open.hold().await;
      open.open_session(&session_auth).await
    })
    .await
    {
      Ok(Ok(session)) => session,
      Ok(Err(diag)) => {
        self.registry.remove(pid);
        self.release_guard(guard).await;
        reject(&mut conn, &diag).await?;
        return Ok(None);
      }
      Err(_) => {
        self.registry.remove(pid);
        self.release_guard(guard).await;
        reject(&mut conn, &startup_timeout_diag()).await?;
        return Ok(None);
      }
    };
    // `session_replication_role` is a libpq `options -c` setting, so it must
    // reach the executor before the first statement runs.
    if let Some(role) = req.opt.session_replication_role
      && let Err(diag) = session.set_guc(SESSION_REPLICATION_ROLE, role).await
    {
      self.registry.remove(pid);
      self.release_guard(guard).await;
      reject(&mut conn, &diag).await?;
      return Ok(None);
    }
    let repl = if req.replication() {
      let rem = deadline.saturating_duration_since(Instant::now());
      match timeout(rem, async {
        let mut open = open.hold().await;
        open.open_repl(&session_auth).await
      })
      .await
      {
        Ok(Ok(repl)) => Some(repl),
        Ok(Err(diag)) => {
          self.registry.remove(pid);
          self.release_guard(guard).await;
          reject(&mut conn, &diag).await?;
          return Ok(None);
        }
        Err(_) => {
          self.registry.remove(pid);
          self.release_guard(guard).await;
          reject(&mut conn, &startup_timeout_diag()).await?;
          return Ok(None);
        }
      }
    } else {
      None
    };

    self.guard_map.borrow_mut().insert(pid, guard);
    session.set_backend_pid(pid);
    // A local socket has no idle parking path in `pg/net`, so it stays active.
    let can_park = self.cfg.idle_park && !matches!(conn.stream.io(), IoStream::Uds(_));
    Ok(Some(SessionSeed {
      conn,
      auth: session_auth,
      session,
      repl,
      pid,
      conn_epoch,
      proto_ver: req.proto_ver,
      cancel: ActiveCancel { secret, token },
      registry: self.registry.clone(),
      replication: req.replication(),
      deep_idle: self.cfg.deep_idle,
      idle_park: can_park,
      idle_park_delay: self.cfg.idle_park_delay,
      shutting_down: Rc::clone(&self.shutting_down),
      resumed: false,
      guc: GucState::new(),
      prep: PrepTable::default(),
      managed_read: !can_park,
      idle_cancel: Rc::clone(&self.idle_cancel),
    }))
  }

  /// Reopens the executor of one rehydrated idle connection.
  async fn resume_session<O>(
    &self,
    resumed: NetResumedConn<PgIdleSession>,
    open: &CoreSlot<O>,
  ) -> Result<SessionSeed<S, R>>
  where
    O: SessionOpenSpi<Session = S, Repl = R>,
  {
    let NetResumedConn {
      io,
      tls,
      abort,
      rx_prefix,
      session,
      ..
    } = resumed;
    let PgIdleSession {
      pid,
      conn_epoch,
      proto_ver,
      replication,
      secret,
      auth: session_auth,
      guc,
      prep,
      peer,
      cfg,
      pool,
      idle_deadline_ms,
    } = session;
    self.idle_cancel.borrow_mut().remove(&pid);
    let mut conn = Conn::from_idle_prefixed(peer, IdleState { io, tls, cfg, pool }, &rx_prefix);
    if abort.is_aborted() {
      self.release_pid(pid).await;
      let _ = encode::send_error(&mut conn, &cancel_diag());
      let _ = conn.flush().await;
      let _ = conn.shutdown().await;
      return Err(Error::State("idle connection cancelled"));
    }
    if idle_deadline_ms != 0 && idle_deadline_ms <= anydb_net::unix_now_ms() {
      self.release_pid(pid).await;
      let diag = timeout_diag(TimeoutKind::IdleSession);
      let _ = encode::send_diag(&mut conn, &diag, Severity::Fatal);
      let _ = conn.flush().await;
      let _ = conn.shutdown().await;
      return Err(Error::State("idle session expired"));
    }

    let opened = {
      let mut open = open.hold().await;
      open.open_session(&session_auth).await
    };
    let mut exec = match opened {
      Ok(exec) => exec,
      Err(diag) => {
        self.release_pid(pid).await;
        reject(&mut conn, &diag).await?;
        return Err(Error::Login("idle session could not reopen"));
      }
    };
    if let Some(delta) = guc.as_deref()
      && let Err(diag) = exec.restore_guc_delta(delta).await
    {
      self.release_pid(pid).await;
      reject(&mut conn, &diag).await?;
      return Err(Error::Login("idle session could not restore GUCs"));
    }
    exec.set_backend_pid(pid);
    if let Some(table) = prep.as_deref() {
      for (name, entry) in table {
        if let Err(diag) = exec
          .parse(
            name.as_str(),
            &entry.sql,
            &entry.param_oid_li,
            TimeoutBudget::empty(),
            &abort,
          )
          .await
        {
          log::debug!("anydb_pg_server: could not reparse {name}: {diag:?}");
        }
      }
    }
    let prep = prep.map(|table| *table).unwrap_or_default();
    let repl = if replication {
      let opened = {
        let mut open = open.hold().await;
        open.open_repl(&session_auth).await
      };
      match opened {
        Ok(repl) => Some(repl),
        Err(diag) => {
          self.release_pid(pid).await;
          reject(&mut conn, &diag).await?;
          return Err(Error::Login("replication handler could not reopen"));
        }
      }
    } else {
      None
    };
    let mut server_guc = GucState::new();
    if exec.get_guc(ON_CONFLICT_DEFER_AUTOID).as_deref() == Some(GUC_OFF) {
      server_guc.on_conflict_defer_autoid = false;
    }
    let token = reregister(&self.registry, pid, conn_epoch, proto_ver, secret);
    Ok(SessionSeed {
      conn,
      auth: *session_auth,
      session: exec,
      repl,
      pid,
      conn_epoch,
      proto_ver,
      cancel: ActiveCancel { secret, token },
      registry: self.registry.clone(),
      replication,
      deep_idle: self.cfg.deep_idle,
      idle_park: self.cfg.idle_park,
      idle_park_delay: self.cfg.idle_park_delay,
      shutting_down: Rc::clone(&self.shutting_down),
      resumed: true,
      guc: server_guc,
      prep,
      managed_read: !self.cfg.idle_park,
      idle_cancel: Rc::clone(&self.idle_cancel),
    })
  }

  /// Sends `FATAL 57P01` to one parked connection and closes it.
  async fn terminate_idle(&self, resumed: NetResumedConn<PgIdleSession>) {
    let NetResumedConn {
      id,
      io,
      tls,
      rx_prefix,
      session,
      ..
    } = resumed;
    let pid = session.pid;
    self.id_pid.borrow_mut().remove(&id);
    self.release_pid(pid).await;
    let mut conn = Conn::from_idle_prefixed(
      session.peer,
      IdleState {
        io,
        tls,
        cfg: session.cfg,
        pool: session.pool,
      },
      &rx_prefix,
    );
    let diag = PgDiag::new(SQLSTATE_ADMIN_SHUTDOWN, ADMIN_SHUTDOWN_MSG);
    let _ = encode::send_diag(&mut conn, &diag, Severity::Fatal);
    let _ = conn.flush().await;
    let _ = conn.shutdown().await;
  }

  /// Dispatches one cancel request against this core's tables.
  fn dispatch_cancel(&self, req: &CancelReq) -> bool {
    match cancel::dispatch(req, &self.registry, &self.idle_cancel) {
      CancelMatch::Active | CancelMatch::Idle => true,
      CancelMatch::Miss => {
        log::debug!(
          "anydb_pg_server: rejected cancel request for pid {}",
          req.pid
        );
        false
      }
    }
  }

  /// Routes one protocol-level cancel frame that arrived on this core.
  ///
  /// The listener hands the frame to whichever core accepted it, so a miss is
  /// forwarded through the hub to the core that owns the pid.
  fn route_cancel(&self, req: &CancelReq) -> bool {
    if self.dispatch_cancel(req) {
      return true;
    }
    match &self.cancel {
      Some(cancel) => cancel.hub.route(req),
      None => false,
    }
  }

  /// Releases one admission lease acquired during login.
  async fn release_guard(&self, lease: ConnLease) {
    self.auth.release_conn_slot(lease).await;
  }

  /// Releases one connection slot and its idle cancel entry.
  async fn release_pid(&self, pid: u32) {
    let guard = self.guard_map.borrow_mut().remove(&pid);
    self.idle_cancel.borrow_mut().remove(&pid);
    if let Some(guard) = guard {
      self.release_guard(guard).await;
    }
  }

  /// Parks or releases one finished session.
  async fn finish_session(&mut self, end: RunEnd) {
    match end {
      RunEnd::Closed { pid } => self.release_pid(pid).await,
      RunEnd::Idle(park) => {
        // A direct `serve_conn` caller owns no idle pool, so the drained
        // transport is dropped and the connection closes.
        self.release_pid(park.session.pid).await;
      }
    }
  }
}

/// Negotiated connection of one active PostgreSQL session.
type PgConn<S, R> = SessionSeed<S, R>;

/// Protocol handler the generic driver drives.
struct PgHandler<S, R, A, O> {
  /// Shared server state.
  server: Rc<Server<S, R, A>>,
  /// Engine-side session opener.
  open: CoreSlot<O>,
  /// Startup negotiation tuning of the listener.
  net: NetCfg,
}

impl<S, R, A, O> ProtocolServerSpi for PgHandler<S, R, A, O>
where
  S: SqlSessionSpi + 'static,
  R: ReplHandlerSpi + 'static,
  A: AuthLookupSpi + 'static,
  O: SessionOpenSpi<Session = S, Repl = R> + 'static,
{
  type Conn = PgConn<S, R>;
  type Idle = PgIdleSession;

  async fn handshake(&self, raw: RawConn) -> StdResult<HandshakeOutcome<Self::Conn>, BaseError> {
    let incoming = negotiate(raw, &self.net).await.map_err(net_to_base)?;
    match incoming {
      Incoming::Cancel(req) => {
        let _ = self.server.route_cancel(&req);
        Ok(HandshakeOutcome::Cancel)
      }
      Incoming::Conn(mut conn) => {
        let sni = conn.take_sni();
        match self
          .server
          .login_session(*conn, sni.as_deref(), &self.open)
          .await
        {
          Ok(Some(seed)) => Ok(HandshakeOutcome::Conn(seed)),
          Ok(None) => Err(BaseError::Protocol("startup rejected")),
          Err(err) => {
            log::debug!("anydb_pg_server: login failed: {err:?}");
            Err(to_base(err))
          }
        }
      }
    }
  }

  async fn run_active(
    &self,
    conn: Self::Conn,
    _abort: AbortToken,
    _idle_park_delay: Duration,
  ) -> RunOutcome<Self::Idle> {
    let pid = conn.pid;
    match pinned(|| ActiveSession::new(conn).run()).await {
      Ok(RunEnd::Idle(park)) => RunOutcome::Idle(park),
      Ok(RunEnd::Closed { .. }) => RunOutcome::Closed,
      Err(err) => {
        log::debug!("anydb_pg_server: session ended: {err:?}");
        self.server.registry.remove(pid);
        RunOutcome::Closed
      }
    }
  }

  async fn resume(&self, idle: NetResumedConn<Self::Idle>) -> StdResult<Self::Conn, BaseError> {
    self
      .server
      .resume_session(idle, &self.open)
      .await
      .map_err(to_base)
  }

  fn try_inline_idle(
    &self,
    _slot: &mut Self::Idle,
    _tls: IdleTlsMode,
    rx_buf: &[u8],
    tx_buf: &mut Vec<u8>,
  ) -> InlineOutcome {
    let mut off = 0usize;
    while off < rx_buf.len() {
      let Some(&tag) = rx_buf.get(off) else {
        break;
      };
      let Some(head) = rx_buf.get(off + 1..off + 5) else {
        break;
      };
      let len = u32::from_be_bytes([head[0], head[1], head[2], head[3]]) as usize;
      if len < MIN_FRAME_LEN {
        break;
      }
      let Some(end) = off.checked_add(len + 1) else {
        break;
      };
      if end > rx_buf.len() {
        break;
      }
      match tag {
        // A `Sync` batch boundary is answerable without the executor: the
        // parked session is always at `ReadyForQuery('I')`. A malformed length
        // takes the unpark path so the session reports the protocol error.
        b'S' if len == MIN_FRAME_LEN => tx_buf.extend_from_slice(&READY_IDLE),
        b'H' if len == MIN_FRAME_LEN => {}
        b'X' if len == MIN_FRAME_LEN => {
          if off == 0 {
            return InlineOutcome::Close;
          }
          return InlineOutcome::Handled { consumed: off };
        }
        _ => {
          if off == 0 {
            return InlineOutcome::Unpark;
          }
          return InlineOutcome::Handled { consumed: off };
        }
      }
      off = end;
    }
    if off == 0 {
      InlineOutcome::Unpark
    } else {
      InlineOutcome::Handled { consumed: off }
    }
  }

  fn handle_cancel(&self, id: u64, secret: &[u8]) -> bool {
    let Ok(pid) = u32::try_from(id) else {
      return false;
    };
    CancelReq::new(pid, secret).is_some_and(|req| self.server.dispatch_cancel(&req))
  }
}

/// Lifecycle hook that releases slots and terminates parked connections.
struct PgHook<S, R, A> {
  /// Shared server state.
  server: Rc<Server<S, R, A>>,
}

impl<S, R, A, O> CoreHook<PgHandler<S, R, A, O>> for PgHook<S, R, A>
where
  S: SqlSessionSpi + 'static,
  R: ReplHandlerSpi + 'static,
  A: AuthLookupSpi + 'static,
  O: SessionOpenSpi<Session = S, Repl = R> + 'static,
{
  fn conn_started(&self, id: u64, conn: &mut PgConn<S, R>) {
    self.server.id_pid.borrow_mut().insert(id, conn.pid);
  }

  async fn conn_closed(&self, id: u64) {
    let pid = self.server.id_pid.borrow_mut().remove(&id);
    if let Some(pid) = pid {
      self.server.release_pid(pid).await;
    }
  }

  fn shutdown_started(&self) {
    self.server.shutting_down.set(true);
  }

  async fn shutdown_idle(&self, conn: NetResumedConn<PgIdleSession>) {
    self.server.terminate_idle(conn).await;
  }

  fn shutdown_abort(&self) {
    self.server.registry.abort_all();
    for entry in self.server.idle_cancel.borrow().values() {
      entry.source.abort();
    }
  }
}

/// Converts a network-layer failure into the shared engine error.
fn from_net_err(err: anydb_net::Error) -> Error {
  Error::Net(AnydbPgNetError::Io(IoError::other(err.to_string())))
}

/// Converts a transport failure into the shared engine error.
fn net_to_base(err: anydb_pg_net::Error) -> BaseError {
  BaseError::Io(IoError::other(err.to_string()))
}

/// Converts a PostgreSQL server failure into the shared engine error.
fn to_base(_err: Error) -> BaseError {
  BaseError::Protocol("postgres session failed")
}

/// Sends the parameter burst, cancel key and first `ReadyForQuery`.
async fn write_startup_done(
  conn: &mut Conn,
  auth: &SessionIdentity,
  application_name: Option<&str>,
  pid: u32,
  secret: &[u8],
) -> Result<()> {
  for (name, value) in PARAM_BURST {
    encode::send_parameter(conn, name, value)?;
  }
  encode::send_parameter(conn, "application_name", application_name.unwrap_or(""))?;
  encode::send_parameter(
    conn,
    "is_superuser",
    if auth.is_superuser { "on" } else { "off" },
  )?;
  encode::send_parameter(conn, "scram_iterations", SCRAM_ITERATIONS)?;
  encode::send_parameter(conn, "session_authorization", auth.role_name.as_str())?;
  encode::send_be(
    conn,
    &BeMessage::BackendKeyData {
      process_id: pid as i32,
      secret: secret.to_vec().into(),
    },
  )?;
  encode::send_ready(conn, TransactionStatus::Idle)?;
  conn.flush().await?;
  Ok(())
}

fn startup_timeout_diag() -> PgDiag {
  PgDiag::new(
    SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION,
    "authentication timed out",
  )
}

/// Sends one diagnostic and closes the connection.
async fn reject(conn: &mut Conn, diag: &PgDiag) -> Result<()> {
  encode::send_error(conn, diag)?;
  conn.flush().await?;
  Ok(())
}

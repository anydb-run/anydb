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
  time::Duration,
};
use std::{borrow::Cow, io::Error as IoError, rc::Rc, time::Instant};

use anydb_base::{Error as BaseError, TimeoutBudget, TimeoutKind, now_us};
use anydb_engine_spi::{ConnLease, EngineAuthSpi, ResumedConn as NetResumedConn, SessionIdentity};
use anydb_net::{CancelRegistry, CancelReq, CoreCfg, CoreServer, CoreStat, IoStream, Shutdown};
use anydb_pg_err::{
  PgDiag, SQLSTATE_ADMIN_SHUTDOWN, SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION,
  SQLSTATE_INVALID_CATALOG_NAME, SQLSTATE_TOO_MANY_CONNECTIONS,
};
use anydb_pg_net::{Conn, Error as AnydbPgNetError, IdleState, Listener};
use anydb_pg_proto::{
  AuthLookup, BeMessage, CLIENT_ENCODING, DATE_STYLE, INTEGER_DATETIMES, PgResult, ReplHandlerSpi,
  SERVER_ENCODING, SERVER_VERSION, SERVER_VERSION_NUM, STANDARD_CONFORMING_STRINGS, Severity,
  SqlSessionSpi, TIME_ZONE, TransactionStatus,
};
use hio::{
  Either, select,
  sync::{AbortSource, AbortToken, Mutex},
  time::timeout,
};
use ihash::HashMap;

use crate::{
  ADMIN_SHUTDOWN_MSG, auth,
  cancel::{
    self, CancelCfg, CancelMatch, IdleCancelMap, PidAlloc, idle_cancel_map, register_active,
  },
  encode,
  error::{Error, Result},
  guc::{GUC_OFF, GucState, ON_CONFLICT_DEFER_AUTOID},
  idle::PgIdleSession,
  query::PrepTable,
  session::{ActiveCancel, ActiveSession, RunEnd, SessionSeed},
  startup::{ServerCfg, StartupReq},
  timeout::cancel_diag,
};

mod handler;

use handler::{PgHandler, PgHook};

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
    bypass_rls: bool,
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

  async fn open_session(
    &mut self,
    auth: &SessionIdentity,
    bypass_rls: bool,
  ) -> PgResult<Self::Session> {
    (**self).open_session(auth, bypass_rls).await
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
const SCRAM_ITERATION_CNT: &str = "4096";

/// Startup parameters forwarded to the executor as session GUCs.
const STARTUP_GUC_LI: [&str; 8] = [
  "application_name",
  "client_encoding",
  "DateStyle",
  "TimeZone",
  "search_path",
  "standard_conforming_strings",
  "extra_float_digits",
  "session_replication_role",
];

/// `ReadyForQuery('I')` frame emitted by an in-place `Sync`.
const READY_IDLE: [u8; 6] = *b"Z\0\0\0\x05I";
/// Smallest valid frame length field, which covers only itself.
const MIN_FRAME_LEN: usize = 4;
/// Bounded time allowed to write a rejection diagnostic to a slow peer.
const REJECT_TIMEOUT: Duration = Duration::from_secs(5);

/// Phantom marker binding the session and replication types.
type PairMark<S, R> = PhantomData<fn() -> (S, R)>;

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
  A: EngineAuthSpi<Lookup = AuthLookup> + 'static,
{
  /// Creates a server on the calling core.
  pub fn new(cfg: ServerCfg, auth: A, cancel: Option<CancelCfg>) -> Result<Self> {
    let core = cancel.as_ref().map_or(0, |cancel| cancel.core);
    let registry =
      CancelRegistry::new().map_err(|_| Error::State("operating-system CSPRNG unavailable"))?;
    Ok(Self {
      cfg,
      auth,
      cancel,
      registry,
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
  pub fn stat(&self) -> CoreStat {
    self.stat.clone()
  }

  /// Serves accepted connections until shutdown.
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
      open: Mutex::new(open),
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
  pub async fn serve_conn<O>(
    &mut self,
    conn: Conn,
    sni_host: Option<&str>,
    abort: &AbortToken,
    open: &mut O,
  ) -> Result<()>
  where
    O: SessionOpenSpi<Session = S, Repl = R>,
  {
    let open_slot = Mutex::new(open);
    let Some(seed) = self
      .login_session(conn, sni_host, abort, &open_slot)
      .await?
    else {
      return Ok(());
    };
    let pid = seed.pid;
    match ActiveSession::new(seed).run().await {
      Ok(end) => {
        self.finish_session(end).await;
        Ok(())
      }
      Err(err) => {
        // A session that fails outside its own cleanup path must still release
        // its connection quota and cancel entry.
        self.release_pid(pid).await;
        Err(err)
      }
    }
  }

  /// Authenticates one negotiated connection and builds its active session.
  pub(super) async fn login_session<O>(
    &self,
    mut conn: Conn,
    sni_host: Option<&str>,
    abort: &AbortToken,
    open: &Mutex<O>,
  ) -> Result<Option<SessionSeed<S, R>>>
  where
    O: SessionOpenSpi<Session = S, Repl = R>,
  {
    let deadline = Instant::now() + self.cfg.startup_timeout;
    let is_tls = conn.stream.io().is_tls();
    let (code, body) = {
      let rem = deadline.saturating_duration_since(Instant::now());
      let packet = match timeout(rem, race_cancel(abort, conn.read_startup())).await {
        Ok(Startup::Done(res)) => res?,
        Ok(Startup::Cancelled) => return Ok(None),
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
    if let Some(version) = req.negotiate_version() {
      encode::send_be(
        &mut conn,
        &BeMessage::NegotiateProtocolVersion {
          version,
          unrecognized_option_li: Cow::Borrowed(req.unrecognized_option_li.as_slice()),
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

    let user = match req.user() {
      Ok(user) => user,
      Err(err) => {
        reject(&mut conn, &err.diag()).await?;
        return Ok(None);
      }
    };

    let default_tenant = self.cfg.default_tenant.as_deref();
    let login_req = req.login_req(default_tenant);
    let rem = deadline.saturating_duration_since(Instant::now());
    let startup_budget = TimeoutBudget::new(Some(deadline), None, None);
    let lookup = match timeout(
      rem,
      race_cancel(
        abort,
        self.auth.resolve_auth(&login_req, startup_budget, abort),
      ),
    )
    .await
    {
      Ok(Startup::Done(Ok(lookup))) => lookup,
      Ok(Startup::Done(Err(err))) => {
        reject(&mut conn, &auth_error_diag(err)).await?;
        return Ok(None);
      }
      Ok(Startup::Cancelled) => return Ok(None),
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
    // An expired `VALID UNTIL` or a missing verifier is reported exactly like
    // a wrong password, so a client cannot enumerate roles.
    let expired = lookup
      .valid_until_us
      .is_some_and(|valid_until| valid_until <= u64::try_from(now_us()).unwrap_or(0));
    let Some(verifier) = lookup.scram_verifier().filter(|_| !expired) else {
      reject(&mut conn, &auth::auth_failure(user)).await?;
      return Ok(None);
    };
    // Authentication finishes before the admission slot is taken, so an
    // unauthenticated peer can never exhaust the tenant connection quota.
    let rem = deadline.saturating_duration_since(Instant::now());
    match timeout(
      rem,
      race_cancel(abort, auth::scram_handshake(&mut conn, verifier)),
    )
    .await
    {
      Ok(Startup::Done(Ok(()))) => {}
      Ok(Startup::Done(Err(_))) => {
        reject(&mut conn, &auth::auth_failure(user)).await?;
        return Ok(None);
      }
      Ok(Startup::Cancelled) => return Ok(None),
      Err(_) => {
        reject(&mut conn, &startup_timeout_diag()).await?;
        return Ok(None);
      }
    }

    // The lease acquisition owns its own deadline and cancellation protocol:
    // wrapping it in an outer `timeout` would drop an in-flight acquisition
    // after it already reserved a slot, leaking one quota per cancelled login.
    let guard = match self
      .auth
      .acquire_conn_lease(&lookup, startup_budget, abort)
      .await
    {
      Ok(guard) => guard,
      Err(err) => {
        if abort.is_aborted() {
          return Ok(None);
        }
        reject(&mut conn, &lease_error_diag(err)).await?;
        return Ok(None);
      }
    };
    if abort.is_aborted() {
      self.release_guard(guard).await;
      return Ok(None);
    }

    let session_auth = lookup.identity.clone();
    let session_bypass_rls = lookup.bypass_rls;
    let guard_map = Rc::clone(&self.guard_map);
    let idle_cancel = Rc::clone(&self.idle_cancel);
    let pid = self.pid.borrow_mut().next(
      self.cancel.as_ref().map(|cancel| &cancel.hub),
      |candidate| {
        guard_map.borrow().contains_key(&candidate) || idle_cancel.borrow().contains_key(&candidate)
      },
    );
    let conn_epoch = cancel::random_u64();
    let (secret, token) = register_active(&self.registry, pid, conn_epoch, req.proto_ver);

    let rem = deadline.saturating_duration_since(Instant::now());
    let mut session = match timeout(
      rem,
      race_cancel(abort, async {
        let mut open = open.lock().await;
        open.open_session(&session_auth, session_bypass_rls).await
      }),
    )
    .await
    {
      Ok(Startup::Done(Ok(session))) => session,
      Ok(Startup::Done(Err(diag))) => {
        self.registry.remove(pid);
        self.release_guard(guard).await;
        reject(&mut conn, &diag).await?;
        return Ok(None);
      }
      Ok(Startup::Cancelled) => {
        self.registry.remove(pid);
        self.release_guard(guard).await;
        return Ok(None);
      }
      Err(_) => {
        self.registry.remove(pid);
        self.release_guard(guard).await;
        reject(&mut conn, &startup_timeout_diag()).await?;
        return Ok(None);
      }
    };

    // Forward every startup GUC the executor understands before the first
    // statement runs, including `options -c` assignments.
    let rem = deadline.saturating_duration_since(Instant::now());
    let forwarded = timeout(
      rem,
      race_cancel(abort, async {
        for (name, value) in req.param.iter() {
          if STARTUP_GUC_LI
            .iter()
            .any(|known| known.eq_ignore_ascii_case(name))
          {
            session.set_guc(name, value).await?;
          }
        }
        if let Some(role) = req.opt.session_replication_role {
          session.set_guc("session_replication_role", role).await?;
        }
        for (name, value) in &req.opt.guc_li {
          session.set_guc(name, value).await?;
        }
        Ok::<(), Box<PgDiag>>(())
      }),
    )
    .await;
    match forwarded {
      Ok(Startup::Done(Ok(()))) => {}
      Ok(Startup::Done(Err(diag))) => {
        self.registry.remove(pid);
        self.release_guard(guard).await;
        reject(&mut conn, &diag).await?;
        return Ok(None);
      }
      Ok(Startup::Cancelled) => {
        self.registry.remove(pid);
        self.release_guard(guard).await;
        return Ok(None);
      }
      Err(_) => {
        self.registry.remove(pid);
        self.release_guard(guard).await;
        reject(&mut conn, &startup_timeout_diag()).await?;
        return Ok(None);
      }
    }

    let repl = if req.replication() {
      let rem = deadline.saturating_duration_since(Instant::now());
      match timeout(
        rem,
        race_cancel(abort, async {
          let mut open = open.lock().await;
          open.open_repl(&session_auth).await
        }),
      )
      .await
      {
        Ok(Startup::Done(Ok(repl))) => Some(repl),
        Ok(Startup::Done(Err(diag))) => {
          self.registry.remove(pid);
          self.release_guard(guard).await;
          reject(&mut conn, &diag).await?;
          return Ok(None);
        }
        Ok(Startup::Cancelled) => {
          self.registry.remove(pid);
          self.release_guard(guard).await;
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

    // The client is only told the login succeeded after the session, its GUCs
    // and the replication handler are all live.
    let rem = deadline.saturating_duration_since(Instant::now());
    match timeout(
      rem,
      race_cancel(
        abort,
        write_startup_done(
          &mut conn,
          &session_auth,
          req.param.get("application_name"),
          pid,
          secret.as_bytes(),
        ),
      ),
    )
    .await
    {
      Ok(Startup::Done(Ok(()))) => {}
      Ok(Startup::Done(Err(err))) => {
        self.registry.remove(pid);
        self.release_guard(guard).await;
        return Err(err);
      }
      Ok(Startup::Cancelled) => {
        self.registry.remove(pid);
        self.release_guard(guard).await;
        return Ok(None);
      }
      Err(_) => {
        self.registry.remove(pid);
        self.release_guard(guard).await;
        return Err(Error::State("startup write timed out"));
      }
    }

    self.guard_map.borrow_mut().insert(pid, guard);
    session.set_backend_pid(pid);
    let can_park = self.cfg.idle_park && !matches!(conn.stream.io(), IoStream::Uds(_));
    Ok(Some(SessionSeed {
      conn,
      auth: session_auth,
      bypass_rls: session_bypass_rls,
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
      driver_abort: AbortSource::new().token(),
    }))
  }

  /// Reopens the executor of one rehydrated idle connection.
  ///
  /// Every reopen step races the driver `abort` and the token carried by the
  /// parked session, so a shutdown that lands mid-resume releases the backend
  /// pid lease instead of leaving a quota slot behind.
  pub(super) async fn resume_session<O>(
    &self,
    resumed: NetResumedConn<PgIdleSession>,
    abort: AbortToken,
    open: &Mutex<O>,
  ) -> Result<SessionSeed<S, R>>
  where
    O: SessionOpenSpi<Session = S, Repl = R>,
  {
    let NetResumedConn {
      io,
      tls,
      abort: idle_abort,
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
      bypass_rls,
      guc,
      prep,
      peer,
      cfg,
      pool,
      idle_timeout_ms: _,
    } = session;
    self.idle_cancel.borrow_mut().remove(&pid);
    // The parked transport keeps its exact TLS identity: a kTLS socket stays
    // kTLS, and a userspace-TLS connection keeps its handshake state, so no
    // ciphertext ever reaches the plaintext frame buffer.
    let mut conn = Conn::from_idle_prefixed(peer, IdleState { io, tls, cfg, pool }, &rx_prefix);
    if abort.is_aborted() || idle_abort.is_aborted() {
      return Err(self.cancel_resume(pid, &mut conn).await);
    }
    let opened = race_cancel_pair(&abort, &idle_abort, async {
      let mut open = open.lock().await;
      open.open_session(&session_auth, bypass_rls).await
    })
    .await;
    let mut exec = match opened {
      Startup::Done(Ok(exec)) => exec,
      Startup::Done(Err(diag)) => {
        self.release_pid(pid).await;
        reject(&mut conn, &diag).await?;
        return Err(Error::Login("idle session could not reopen"));
      }
      Startup::Cancelled => return Err(self.cancel_resume(pid, &mut conn).await),
    };
    if let Some(delta) = guc.as_deref() {
      match race_cancel_pair(&abort, &idle_abort, exec.restore_guc_delta(delta)).await {
        Startup::Done(Ok(())) => {}
        Startup::Done(Err(diag)) => {
          self.release_pid(pid).await;
          reject(&mut conn, &diag).await?;
          return Err(Error::Login("idle session could not restore GUCs"));
        }
        Startup::Cancelled => return Err(self.cancel_resume(pid, &mut conn).await),
      }
    }
    exec.set_backend_pid(pid);
    let mut prep = prep.map(|table| *table).unwrap_or_default();
    let mut failed_li = Vec::new();
    for (name, entry) in &prep {
      let parsed = race_cancel_pair(
        &abort,
        &idle_abort,
        exec.parse(
          name.as_str(),
          &entry.sql,
          &entry.param_oid_li,
          TimeoutBudget::empty(),
          &abort,
        ),
      )
      .await;
      match parsed {
        Startup::Done(Ok(())) => {}
        Startup::Done(Err(diag)) => {
          log::debug!("anydb_pg_server: could not reparse {name}: {diag:?}");
          failed_li.push(name.clone());
        }
        Startup::Cancelled => return Err(self.cancel_resume(pid, &mut conn).await),
      }
    }
    for name in failed_li {
      prep.remove(&name);
    }
    let repl = if replication {
      let opened = race_cancel_pair(&abort, &idle_abort, async {
        let mut open = open.lock().await;
        open.open_repl(&session_auth).await
      })
      .await;
      match opened {
        Startup::Done(Ok(repl)) => Some(repl),
        Startup::Done(Err(diag)) => {
          self.release_pid(pid).await;
          reject(&mut conn, &diag).await?;
          return Err(Error::Login("replication handler could not reopen"));
        }
        Startup::Cancelled => return Err(self.cancel_resume(pid, &mut conn).await),
      }
    } else {
      None
    };
    let mut server_guc = GucState::new();
    if exec.get_guc(ON_CONFLICT_DEFER_AUTOID).as_deref() == Some(GUC_OFF) {
      server_guc.on_conflict_defer_autoid = false;
    }
    let token = cancel::reregister(&self.registry, pid, conn_epoch, proto_ver, secret);
    Ok(SessionSeed {
      conn,
      auth: (*session_auth).clone(),
      bypass_rls,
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
      driver_abort: AbortSource::new().token(),
    })
  }

  /// Releases one resume cancelled before it produced a runnable session.
  ///
  /// The backend pid lease is returned before the transport reports the
  /// cancellation, so a shutdown storm of resumed connections cannot exhaust
  /// the tenant quota.
  async fn cancel_resume(&self, pid: u32, conn: &mut Conn) -> Error {
    self.release_pid(pid).await;
    let _ = encode::send_error(conn, &cancel_diag());
    let _ = conn.flush().await;
    let _ = conn.shutdown().await;
    Error::State("idle connection cancelled")
  }

  /// Sends `FATAL 57P01` to one parked connection and closes it.
  pub(super) async fn terminate_idle(&self, resumed: NetResumedConn<PgIdleSession>) {
    let diag = PgDiag::new(SQLSTATE_ADMIN_SHUTDOWN, ADMIN_SHUTDOWN_MSG);
    self.drain_idle(resumed, &diag).await;
  }

  /// Sends `FATAL 57P05` to one parked connection whose idle deadline elapsed.
  ///
  /// The executor session is never reopened: the parked connection is only
  /// rehydrated to carry the fatal diagnostic and is then closed.
  pub(super) async fn timeout_idle(&self, resumed: NetResumedConn<PgIdleSession>) {
    let kind = TimeoutKind::IdleSession;
    let diag = PgDiag::new(kind.sqlstate(), kind.message());
    self.drain_idle(resumed, &diag).await;
  }

  /// Rehydrates one parked transport, sends `diag` and closes it.
  async fn drain_idle(&self, resumed: NetResumedConn<PgIdleSession>, diag: &PgDiag) {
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
    let _ = encode::send_diag(&mut conn, diag, Severity::Fatal);
    let _ = conn.flush().await;
    let _ = conn.shutdown().await;
  }

  /// Dispatches one cancel request against this core's tables.
  pub(super) fn dispatch_cancel(&self, req: &CancelReq) -> bool {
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
  /// A request already owned by this core is never forwarded through the hub,
  /// which would only loop back into the same mailbox.
  pub(super) fn route_cancel(&self, req: &CancelReq) -> bool {
    if self.dispatch_cancel(req) {
      return true;
    }
    match &self.cancel {
      Some(cancel) if cancel.hub.owner_of(req.pid) != cancel.core => cancel.hub.route(req),
      _ => false,
    }
  }

  /// Releases one admission lease acquired during login.
  async fn release_guard(&self, lease: ConnLease) {
    if let Err(err) = self.auth.release_conn_lease(lease).await {
      log::debug!("anydb_pg_server: connection lease release failed: {err:?}");
    }
  }

  /// Releases one connection slot and its idle cancel entry.
  pub(super) async fn release_pid(&self, pid: u32) {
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

/// Outcome of racing one startup step against shutdown cancellation.
enum Startup<T> {
  /// The step completed with its own result.
  Done(T),
  /// The driver shutdown token fired before the step completed.
  Cancelled,
}

/// Races one startup step against the driver shutdown token.
async fn race_cancel<T, F>(abort: &AbortToken, fut: F) -> Startup<T>
where
  F: Future<Output = T>,
{
  match select(abort.aborted(), fut).await {
    Either::Left(()) => Startup::Cancelled,
    Either::Right(out) => Startup::Done(out),
  }
}

/// Races one resume step against both the driver and the parked session tokens.
async fn race_cancel_pair<T, F>(driver: &AbortToken, parked: &AbortToken, fut: F) -> Startup<T>
where
  F: Future<Output = T>,
{
  match select(driver.aborted(), select(parked.aborted(), fut)).await {
    Either::Left(()) | Either::Right(Either::Left(())) => Startup::Cancelled,
    Either::Right(Either::Right(out)) => Startup::Done(out),
  }
}

/// Maps a login resolution failure to its PostgreSQL wire diagnostic.
fn auth_error_diag(err: BaseError) -> PgDiag {
  match err {
    BaseError::Catalog(_) => PgDiag::new(SQLSTATE_INVALID_CATALOG_NAME, "database does not exist"),
    other => other.to_diag(),
  }
}

/// Maps an admission failure to its PostgreSQL wire diagnostic.
fn lease_error_diag(err: BaseError) -> PgDiag {
  match err {
    BaseError::LimitExceeded(_) => {
      PgDiag::new(SQLSTATE_TOO_MANY_CONNECTIONS, "too many connections")
    }
    other => other.to_diag(),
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

/// Converts a PostgreSQL server failure into the shared engine error without
/// flattening every category into an opaque string.
fn to_base(err: Error) -> BaseError {
  match err {
    Error::Net(err) => BaseError::Io(IoError::other(err.to_string())),
    Error::Proto(_) => BaseError::Protocol("wire protocol failure"),
    Error::Scram(_) => BaseError::Auth,
    Error::Buf(_) => BaseError::Codec("buffer"),
    Error::Io(err) => BaseError::Io(IoError::other(err.to_string())),
    Error::Startup(_) => BaseError::Protocol("startup failed"),
    Error::Login(_) => BaseError::Auth,
    Error::State(_) => BaseError::Internal("session state"),
    Error::CorruptRow(_) => BaseError::Codec("corrupt row"),
    Error::PayloadTooLong { .. } | Error::SavepointDepth => {
      BaseError::LimitExceeded("notification limit")
    }
    Error::InvalidChannel { .. } | Error::EmbeddedNul { .. } => {
      BaseError::InvalidParameter("notification field")
    }
    Error::MissingSavepoint => BaseError::Protocol("notification savepoint"),
    Error::Mesh(_) | Error::Wake => BaseError::Internal("worker wake"),
    Error::Store(err) => BaseError::Io(IoError::other(err.to_string())),
    Error::Cdc(err) => BaseError::Io(IoError::other(err.to_string())),
  }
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
  encode::send_parameter(conn, "scram_iterations", SCRAM_ITERATION_CNT)?;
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

/// Sends one diagnostic and closes the connection, bounded by a write timeout.
async fn reject(conn: &mut Conn, diag: &PgDiag) -> Result<()> {
  let write = async {
    encode::send_error(conn, diag)?;
    conn.flush().await?;
    Ok::<(), Error>(())
  };
  match timeout(REJECT_TIMEOUT, write).await {
    Ok(res) => res,
    Err(_) => Err(Error::State("rejection write timed out")),
  }
}

//! Per-core PostgreSQL listener front end.
//!
//! The server owns login routing, the SCRAM exchange, the startup parameter
//! burst, the cancel plane and the idle connection store. Every session runs on
//! the core that accepted it and never crosses a lock.

use core::{
  cell::{Cell, RefCell},
  future::Future,
  marker::PhantomData,
  time::Duration,
};
use std::{borrow::Cow, collections::VecDeque, rc::Rc, time::Instant};

use anydb_base::{TimeoutKind, now_us};
use anydb_pg_err::{PgDiag, SQLSTATE_ADMIN_SHUTDOWN, SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION};
use anydb_pg_net::{CancelRegistry, Conn, IdleState, Incoming, IoStream, Listener, Shutdown};
use anydb_pg_proto::{
  BeMessage, CLIENT_ENCODING, DATE_STYLE, INTEGER_DATETIMES, SERVER_ENCODING, SERVER_VERSION,
  SERVER_VERSION_NUM, STANDARD_CONFORMING_STRINGS, Severity, TIME_ZONE,
};
use anydb_pg_spi::{
  AuthLookup, AuthLookupSpi, ConnSlotGuard, PgResult, ReplHandlerSpi, SessionAuth, SqlSessionSpi,
  TxnState,
};
use hio::{
  Either, JoinHandle, select, spawn_local,
  sync::{AbortSource, Gate, Notify},
  time::{sleep, sleep_until, timeout},
  yield_now,
};
use ihash::HashMap;

use crate::{
  auth,
  cancel::{
    self, CancelCfg, CancelMatch, IdleCancel, IdleCancelMap, PidAlloc, idle_cancel_map,
    register_active, reregister,
  },
  encode,
  error::Result,
  guc::{GUC_OFF, GucState, ON_CONFLICT_DEFER_AUTOID, SESSION_REPLICATION_ROLE},
  idle::{IdleStore, IdleTake, IdleWake, ParkPart, ResumedIdle},
  query::PrepTable,
  session::{ActiveCancel, ActiveSession, RunEnd, SessionSeed},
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
  fn open_session(&mut self, auth: &SessionAuth) -> impl Future<Output = PgResult<Self::Session>>;

  /// Opens the replication handler.
  fn open_repl(&mut self, auth: &SessionAuth) -> impl Future<Output = PgResult<Self::Repl>>;
}

/// `ParameterStatus` values in the PostgreSQL 19 startup order.
const PARAM_BURST: [(&str, &str); 8] = [
  ("server_version", SERVER_VERSION),
  ("server_version_num", SERVER_VERSION_NUM),
  ("server_encoding", SERVER_ENCODING),
  ("client_encoding", CLIENT_ENCODING),
  ("DateStyle", DATE_STYLE),
  ("TimeZone", TIME_ZONE),
  ("integer_datetimes", INTEGER_DATETIMES),
  ("standard_conforming_strings", STANDARD_CONFORMING_STRINGS),
];

/// Phantom marker binding the session and replication types.
type PairMark<S, R> = PhantomData<fn() -> (S, R)>;

/// Running session tasks keyed by backend pid.
type ActiveTaskMap = Rc<RefCell<HashMap<u32, JoinHandle<()>>>>;

/// How long remaining sessions get to observe an abort after the grace expires.
const ABORT_DRAIN: Duration = Duration::from_secs(1);

/// `FATAL` message sent to every backend during administrator shutdown.
const ADMIN_SHUTDOWN_MSG: &str = "terminating connection due to administrator command";

/// Live connection counts of one server core.
///
/// Counters are plain `Cell` words mutated by the owning core, so a metrics
/// reader on the same reactor observes them without a lock or an atomic.
#[derive(Debug, Clone, Default)]
pub struct ServerStat {
  /// Sessions currently running on this core.
  active: Rc<Cell<u64>>,
  /// Connections parked in the idle set.
  idle: Rc<Cell<u64>>,
}

impl ServerStat {
  /// Creates a zeroed counter pair.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Publishes one observation pair.
  fn publish(&self, active: u64, idle: u64) {
    self.active.set(active);
    self.idle.set(idle);
  }

  /// Sessions currently running.
  #[inline]
  pub fn active(&self) -> u64 {
    self.active.get()
  }

  /// Connections parked in the idle set.
  #[inline]
  pub fn idle(&self) -> u64 {
    self.idle.get()
  }
}

struct ParsedLogin {
  sni: Option<Box<str>>,
  code: u32,
  body: Vec<u8>,
  deadline: Instant,
}

struct AuthedLogin {
  sni: Option<Box<str>>,
  code: u32,
  body: Vec<u8>,
  lookup: Box<AuthLookup>,
  guard: ConnSlotGuard,
  deadline: Instant,
}

/// Active login handshake progress delivered back to the server core loop.
enum LoginReady {
  Parsed {
    conn: Box<Conn>,
    parsed: ParsedLogin,
  },
  ScramOk {
    conn: Box<Conn>,
    authed: AuthedLogin,
  },
  ScramFailed {
    conn: Box<Conn>,
    diag: PgDiag,
    guard: ConnSlotGuard,
  },
}

/// One server core.
pub struct Server<S, R, A> {
  /// Listener and session policy.
  cfg: ServerCfg,
  /// Login metadata resolver.
  auth: A,
  /// Cancel router and inbox.
  cancel: Option<CancelCfg>,
  /// Active cancel registry.
  registry: CancelRegistry,
  /// Cancel entries of parked connections.
  idle_cancel: IdleCancelMap,
  /// Idle connection table.
  idle: IdleStore,
  /// Backend process id allocator.
  pid: PidAlloc,
  /// Finished login stages ready for core-owned `auth` / `open`.
  login_done: Rc<RefCell<VecDeque<LoginReady>>>,
  /// Finished sessions waiting to be parked or released by the core loop.
  done: Rc<RefCell<Vec<RunEnd>>>,
  /// Wake-up for a finished session.
  notify: Rc<Notify>,
  /// In-flight session gate used by graceful shutdown.
  gate: Rc<Gate>,
  /// Reserved slot of every live connection, keyed by backend pid.
  guard_map: Rc<RefCell<HashMap<u32, ConnSlotGuard>>>,
  /// Sessions that ended with an error and still hold a slot.
  release_after: Rc<RefCell<Vec<u32>>>,
  /// Running session tasks, keyed by backend pid, for a forced shutdown.
  active_task: ActiveTaskMap,
  /// Live connection counters published to the daemon.
  stat: ServerStat,
  /// Whether the shutdown drain already started; a session that parks after
  /// this point is terminated instead of parked again.
  shutting_down: Rc<Cell<bool>>,
  /// Session and replication types.
  marker: PairMark<S, R>,
}

impl<S, R, A> Server<S, R, A>
where
  S: SqlSessionSpi + 'static,
  R: ReplHandlerSpi + 'static,
  A: AuthLookupSpi,
{
  /// Creates a server on the calling core.
  ///
  /// # Errors
  ///
  /// Returns the idle-set construction failure.
  pub fn new(cfg: ServerCfg, auth: A, cancel: Option<CancelCfg>) -> Result<Self> {
    let core = cancel.as_ref().map_or(0, |cancel| cancel.core);
    let batch = cfg.idle_batch;
    let sweep = cfg.idle_sweep;
    Ok(Self {
      cfg,
      auth,
      cancel,
      registry: CancelRegistry::new(),
      idle_cancel: idle_cancel_map(),
      idle: IdleStore::new(sweep, batch)?,
      pid: PidAlloc::new(core),
      login_done: Rc::new(RefCell::new(VecDeque::new())),
      done: Rc::new(RefCell::new(Vec::new())),
      notify: Rc::new(Notify::new()),
      gate: Rc::new(Gate::new()),
      guard_map: Rc::new(RefCell::new(HashMap::default())),
      release_after: Rc::new(RefCell::new(Vec::new())),
      active_task: Rc::new(RefCell::new(HashMap::default())),
      stat: ServerStat::new(),
      shutting_down: Rc::new(Cell::new(false)),
      marker: PhantomData,
    })
  }

  /// Number of connections currently parked in the idle set.
  #[inline]
  pub fn idle_len(&self) -> usize {
    self.idle.len()
  }

  /// Live connection counters of this core.
  #[inline]
  pub fn stat(&self) -> ServerStat {
    self.stat.clone()
  }

  /// Serves accepted connections until shutdown.
  ///
  /// # Errors
  ///
  /// Returns only an accept failure; per-connection failures close that
  /// connection and leave the listener running.
  pub async fn run<O>(&mut self, listener: Listener, stop: Shutdown, open: &mut O) -> Result<()>
  where
    O: SessionOpenSpi<Session = S, Repl = R>,
  {
    if let Some(cancel) = self.cancel.clone() {
      let registry = self.registry.clone();
      let idle = Rc::clone(&self.idle_cancel);
      let pump_stop = stop.clone();
      spawn_local(cancel::cancel_pump(cancel.port, registry, idle, pump_stop));
    }
    // The accept future is never cancelled by an idle wake: a dedicated task
    // owns the listener and publishes accepted connections to this core. This
    // keeps a handshake in progress from being aborted when the one-hertz sweep
    // becomes ready at the same time.
    let incoming = Rc::new(RefCell::new(VecDeque::new()));
    let accept_queue = Rc::clone(&incoming);
    let accept_notify = Rc::clone(&self.notify);
    let accept_stop = stop.clone();
    spawn_local(async move {
      loop {
        match select(listener.accept(), accept_stop.wait()).await {
          Either::Right(()) => break,
          Either::Left(Ok(packet)) => {
            accept_queue.borrow_mut().push_back(packet);
            accept_notify.notify_one();
          }
          Either::Left(Err(err)) => {
            // A bad peer must not take the listener down for the whole core.
            log::debug!("anydb_pg_server: accept failed: {err:?}");
            sleep(Duration::from_millis(10)).await;
          }
        }
      }
    });
    loop {
      self.drain_release();
      if let Err(err) = self.drain_done().await {
        log::debug!("anydb_pg_server: completion drain failed: {err:?}");
      }
      if let Err(err) = self.drain_login_done(open, &stop).await {
        log::debug!("anydb_pg_server: login drain failed: {err:?}");
      }
      if let Err(err) = self.drain_incoming(&incoming, &stop).await {
        log::debug!("anydb_pg_server: accept drain failed: {err:?}");
      }
      self.publish_stat();
      // Consume the shared 1 Hz reclaim tick registered by the idle pool.
      let _ = self.idle.reclaim_tick();
      if stop.hit() {
        break;
      }
      if self.idle.is_empty() {
        match select(self.notify.notified(), stop.wait()).await {
          Either::Right(()) => break,
          Either::Left(()) => continue,
        }
      }
      match select(
        self.idle.next_event(),
        select(self.notify.notified(), stop.wait()),
      )
      .await
      {
        Either::Right(Either::Right(())) => break,
        Either::Right(Either::Left(())) => {}
        Either::Left(wake) => match wake {
          Ok(wake) => {
            if let Err(err) = self.handle_wake(wake, open).await {
              log::debug!("anydb_pg_server: idle step failed: {err:?}");
            }
          }
          Err(err) => log::debug!("anydb_pg_server: idle wait failed: {err:?}"),
        },
      }
    }
    // The accept task exits on `stop.wait()`, so no new connection is admitted
    // while the drain below terminates parked sessions and waits for active
    // ones.
    self.shutdown_drain().await;
    Ok(())
  }

  /// Publishes the live active and parked connection counts.
  fn publish_stat(&self) {
    let active = u64::try_from(self.registry.len()).unwrap_or(u64::MAX);
    let idle = u64::try_from(self.idle.len()).unwrap_or(u64::MAX);
    self.stat.publish(active, idle);
  }

  /// Drains active sessions after shutdown.
  ///
  /// Every parked connection receives `FATAL 57P01` and closes. Active sessions
  /// keep running until `shutdown_grace` expires; the rest are aborted through
  /// their `AbortToken` so an executor rolls back instead of leaking locks.
  async fn shutdown_drain(&mut self) {
    self.shutting_down.set(true);
    // Reject any session admitted after this point; active guards drain below.
    drop(self.gate.close());
    // 1. Terminate every parked connection.
    let parked = self.idle.drain_all();
    for resumed in parked.resumed_li {
      self.terminate_idle(resumed).await;
    }
    for pid in parked.lost_pid_li {
      self.release_pid(pid);
    }
    self.drain_login_shutdown().await;
    self.publish_stat();

    // 2. Wait for active completions, bounded by the grace period.
    let deadline = Instant::now() + self.cfg.shutdown_grace;
    loop {
      self.drain_release();
      if let Err(err) = self.drain_done().await {
        log::debug!("anydb_pg_server: shutdown completion failed: {err:?}");
      }
      self.publish_stat();
      if (self.registry.is_empty() && self.gate.active_cnt() == 0) || Instant::now() >= deadline {
        break;
      }
      match select(self.notify.notified(), sleep_until(deadline)).await {
        Either::Left(()) | Either::Right(()) => {}
      }
    }

    // 3. Abort whatever is still registered and let the executors roll back.
    if !self.registry.is_empty() {
      self.registry.abort_all();
      let abort_deadline = Instant::now() + ABORT_DRAIN;
      loop {
        self.drain_release();
        if let Err(err) = self.drain_done().await {
          log::debug!("anydb_pg_server: aborted completion failed: {err:?}");
        }
        self.publish_stat();
        if self.registry.is_empty() || Instant::now() >= abort_deadline {
          break;
        }
        match select(self.notify.notified(), sleep_until(abort_deadline)).await {
          Either::Left(()) | Either::Right(()) => {}
        }
      }
    }

    // 4. A session blocked on a read cannot observe its abort token; cancel its
    // task so shutdown never hangs. The socket drops with the task.
    let pid_li: Vec<u32> = {
      let mut task = self.active_task.borrow_mut();
      for handle in task.values() {
        handle.cancel();
      }
      let pid_li = task.keys().copied().collect();
      task.clear();
      pid_li
    };
    for pid in pid_li {
      self.registry.remove(pid);
      self.release_pid(pid);
    }
    self.drain_login_shutdown().await;
    self.drain_release();
    if let Err(err) = self.drain_done().await {
      log::debug!("anydb_pg_server: final completion failed: {err:?}");
    }
    self.publish_stat();
  }

  /// Drops any pending login handshakes and releases slot guards on shutdown.
  async fn drain_login_shutdown(&mut self) {
    loop {
      let next = self.login_done.borrow_mut().pop_front();
      let Some(ready) = next else {
        break;
      };
      match ready {
        LoginReady::Parsed { mut conn, .. } => {
          let _ = conn.shutdown().await;
        }
        LoginReady::ScramFailed {
          mut conn, guard, ..
        }
        | LoginReady::ScramOk {
          mut conn,
          authed: AuthedLogin { guard, .. },
        } => {
          self.auth.release_conn_slot(guard);
          let _ = conn.shutdown().await;
        }
      }
    }
  }

  /// Sends `FATAL 57P01` to one parked connection and closes it.
  async fn terminate_idle(&mut self, resumed: ResumedIdle) {
    let ResumedIdle { state, meta } = resumed;
    let _entry = self.idle_cancel.borrow_mut().remove(&meta.pid);
    self.release_pid(meta.pid);
    let mut conn = Conn::from_idle(meta.peer, state);
    let diag = PgDiag::new(SQLSTATE_ADMIN_SHUTDOWN, ADMIN_SHUTDOWN_MSG);
    let _ = encode::send_diag(&mut conn, &diag, Severity::Fatal);
    let _ = conn.flush().await;
    let _ = conn.shutdown().await;
  }

  /// Spawns non-blocking startup handshakes for every connection accepted since the last drain.
  async fn drain_incoming(
    &mut self,
    incoming: &Rc<RefCell<VecDeque<Incoming>>>,
    stop: &Shutdown,
  ) -> Result<()> {
    loop {
      let next = incoming.borrow_mut().pop_front();
      let Some(packet) = next else {
        break;
      };
      if let Err(err) = self.handle_incoming(packet, stop) {
        log::debug!("anydb_pg_server: connection ended: {err:?}");
      }
    }
    Ok(())
  }

  /// Advances completed non-blocking startup / SCRAM handshakes without
  /// stalling the core loop on peer socket I/O.
  async fn drain_login_done<O>(&mut self, open: &mut O, stop: &Shutdown) -> Result<()>
  where
    O: SessionOpenSpi<Session = S, Repl = R>,
  {
    loop {
      let next = self.login_done.borrow_mut().pop_front();
      let Some(ready) = next else {
        break;
      };
      match ready {
        LoginReady::Parsed { conn, parsed } => {
          self.advance_parsed_login(conn, parsed, stop).await?;
        }
        LoginReady::ScramFailed { conn, diag, guard } => {
          self.auth.release_conn_slot(guard);
          spawn_reject(conn, diag);
        }
        LoginReady::ScramOk { conn, authed } => {
          self.finish_authed_login(conn, authed, open).await?;
        }
      }
    }
    Ok(())
  }

  async fn advance_parsed_login(
    &mut self,
    conn: Box<Conn>,
    parsed: ParsedLogin,
    stop: &Shutdown,
  ) -> Result<()> {
    let ParsedLogin {
      sni,
      code,
      body,
      deadline,
    } = parsed;
    let is_tls = conn.stream.io().is_tls();
    let req = match StartupReq::parse(code, &body, is_tls, sni.as_deref()) {
      Ok(req) => req,
      Err(err) => {
        spawn_reject(conn, err.diag());
        return Ok(());
      }
    };
    let user = match req.user() {
      Ok(user) => user,
      Err(err) => {
        spawn_reject(conn, err.diag());
        return Ok(());
      }
    };
    let rem = deadline.saturating_duration_since(Instant::now());
    if rem.is_zero() {
      spawn_reject(conn, startup_timeout_diag());
      return Ok(());
    }
    let default_tenant = self.cfg.default_tenant.as_deref();
    let login_req = req.login_req(default_tenant);
    let lookup = match timeout(rem, self.auth.lookup(&login_req)).await {
      Ok(Ok(lookup)) => lookup,
      Ok(Err(diag)) => {
        spawn_reject(conn, diag);
        return Ok(());
      }
      Err(_) => {
        spawn_reject(conn, startup_timeout_diag());
        return Ok(());
      }
    };
    if lookup.require_tls && !is_tls {
      spawn_reject(
        conn,
        PgDiag::new(
          SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION,
          "tenant requires TLS",
        ),
      );
      return Ok(());
    }
    if lookup
      .role
      .valid_until_us
      .is_some_and(|valid_until| valid_until <= now_us())
    {
      spawn_reject(conn, auth::auth_failure(user));
      return Ok(());
    }
    let rem = deadline.saturating_duration_since(Instant::now());
    let guard = match timeout(
      rem,
      self.auth.acquire_conn_slot(
        lookup.tenant.tenant_id,
        lookup.database.db_id,
        lookup.role.role_id,
      ),
    )
    .await
    {
      Ok(Ok(guard)) => guard,
      Ok(Err(diag)) => {
        spawn_reject(conn, diag);
        return Ok(());
      }
      Err(_) => {
        spawn_reject(conn, startup_timeout_diag());
        return Ok(());
      }
    };
    let Some(verifier) = lookup.scram_verifier() else {
      self.auth.release_conn_slot(guard);
      spawn_reject(conn, auth::auth_failure(user));
      return Ok(());
    };
    let verifier = verifier.to_vec();
    let login_done = Rc::clone(&self.login_done);
    let notify = Rc::clone(&self.notify);
    let login_stop = stop.clone();
    spawn_local(async move {
      let mut conn = conn;
      let rem = deadline.saturating_duration_since(Instant::now());
      let outcome = select(
        timeout(rem, auth::scram_handshake(&mut conn, &verifier)),
        login_stop.wait(),
      )
      .await;
      match outcome {
        Either::Left(Ok(Ok(()))) => {
          login_done.borrow_mut().push_back(LoginReady::ScramOk {
            conn,
            authed: AuthedLogin {
              sni,
              code,
              body,
              lookup: Box::new(lookup),
              guard,
              deadline,
            },
          });
        }
        Either::Left(Ok(Err(err))) => {
          login_done.borrow_mut().push_back(LoginReady::ScramFailed {
            conn,
            diag: err.diag(),
            guard,
          });
        }
        Either::Left(Err(_)) | Either::Right(()) => {
          login_done.borrow_mut().push_back(LoginReady::ScramFailed {
            conn,
            diag: startup_timeout_diag(),
            guard,
          });
        }
      }
      notify.notify_one();
    });
    Ok(())
  }

  async fn finish_authed_login<'a, O>(
    &'a mut self,
    conn: Box<Conn>,
    authed: AuthedLogin,
    open: &'a mut O,
  ) -> Result<()>
  where
    O: SessionOpenSpi<Session = S, Repl = R>,
  {
    let AuthedLogin {
      sni,
      code,
      body,
      lookup,
      guard,
      deadline,
    } = authed;
    let is_tls = conn.stream.io().is_tls();
    let req = match StartupReq::parse(code, &body, is_tls, sni.as_deref()) {
      Ok(req) => req,
      Err(err) => {
        self.auth.release_conn_slot(guard);
        spawn_reject(conn, err.diag());
        return Ok(());
      }
    };
    let session_auth = SessionAuth::new(&lookup);
    let mut session = match open.open_session(&session_auth).await {
      Ok(session) => session,
      Err(diag) => {
        self.auth.release_conn_slot(guard);
        spawn_reject(conn, diag);
        return Ok(());
      }
    };
    if let Some(role) = req.opt.session_replication_role
      && let Err(diag) = session.set_guc(SESSION_REPLICATION_ROLE, role).await
    {
      self.auth.release_conn_slot(guard);
      spawn_reject(conn, diag);
      return Ok(());
    }
    let repl = if req.replication() {
      match open.open_repl(&session_auth).await {
        Ok(repl) => Some(repl),
        Err(diag) => {
          self.auth.release_conn_slot(guard);
          spawn_reject(conn, diag);
          return Ok(());
        }
      }
    } else {
      None
    };
    let pid = self
      .pid
      .next(self.cancel.as_ref().map(|cancel| &cancel.hub));
    let conn_epoch = fastrand::u64(..);
    let (secret, token) = register_active(&self.registry, pid, conn_epoch, req.proto_ver);
    self.guard_map.borrow_mut().insert(pid, guard);
    let can_park = self.cfg.idle_park && !matches!(conn.stream.io(), IoStream::Uds(_));
    let seed = SessionSeed {
      conn: *conn,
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
    };
    self.spawn_session_with_startup(seed, deadline);
    Ok(())
  }

  /// Moves one finished session out of the completion queue.
  async fn drain_done(&mut self) -> Result<()> {
    loop {
      let next = self.done.borrow_mut().pop();
      let Some(end) = next else {
        break;
      };
      // `finish_session` releases the slot of a closed session and the pid of a
      // failed park itself. Continuing the drain keeps every remaining
      // completion from being stranded.
      if let Err(err) = self.finish_session(end).await {
        log::debug!("anydb_pg_server: completion failed: {err:?}");
      }
    }
    Ok(())
  }

  /// Releases the slots of sessions that ended with a transport error.
  fn drain_release(&mut self) {
    loop {
      let next = self.release_after.borrow_mut().pop();
      let Some(pid) = next else {
        break;
      };
      self.release_pid(pid);
    }
  }

  /// Releases one connection slot and its idle cancel entry.
  fn release_pid(&mut self, pid: u32) {
    let guard = self.guard_map.borrow_mut().remove(&pid);
    self.idle_cancel.borrow_mut().remove(&pid);
    if let Some(guard) = guard {
      self.auth.release_conn_slot(guard);
    }
  }

  /// Spawns one authenticated session on this core.
  fn spawn_session(&self, session: ActiveSession<S, R>) {
    self.spawn_session_task(session, None);
  }

  /// Spawns a freshly authenticated session after streaming its startup burst
  /// inside the session task so the core loop never blocks on client writes.
  fn spawn_session_with_startup(&self, seed: SessionSeed<S, R>, deadline: Instant) {
    let pid = seed.pid;
    let auth = seed.auth.clone();
    let secret = seed.cancel.secret;
    let done = Rc::clone(&self.done);
    let notify = Rc::clone(&self.notify);
    let release_after = Rc::clone(&self.release_after);
    let registry = self.registry.clone();
    let task_map = Rc::clone(&self.active_task);
    let Ok(gate_guard) = self.gate.enter_owned() else {
      self.registry.remove(pid);
      self.release_after.borrow_mut().push(pid);
      log::debug!("anydb_pg_server: session rejected after gate close");
      return;
    };
    let task = spawn_local(async move {
      let _gate_guard = gate_guard;
      let mut seed = seed;
      let rem = deadline.saturating_duration_since(Instant::now());
      match timeout(
        rem,
        write_startup_done(&mut seed.conn, &auth, pid, secret.as_bytes()),
      )
      .await
      {
        Ok(Ok(())) => {
          let session = ActiveSession::new(seed);
          match session.run().await {
            Ok(end) => done.borrow_mut().push(end),
            Err(err) => {
              registry.remove(pid);
              release_after.borrow_mut().push(pid);
              log::debug!("anydb_pg_server: session ended: {err:?}");
            }
          }
        }
        Ok(Err(err)) => {
          registry.remove(pid);
          release_after.borrow_mut().push(pid);
          log::debug!("anydb_pg_server: startup write failed: {err:?}");
        }
        Err(_) => {
          registry.remove(pid);
          release_after.borrow_mut().push(pid);
          log::debug!("anydb_pg_server: startup write timed out");
        }
      }
      task_map.borrow_mut().remove(&pid);
      notify.notify_one();
    });
    self.active_task.borrow_mut().insert(pid, task);
  }

  fn spawn_session_task(&self, session: ActiveSession<S, R>, _unused: Option<()>) {
    let done = Rc::clone(&self.done);
    let notify = Rc::clone(&self.notify);
    let release_after = Rc::clone(&self.release_after);
    let registry = self.registry.clone();
    let task_map = Rc::clone(&self.active_task);
    let pid = session.pid();
    let Ok(gate_guard) = self.gate.enter_owned() else {
      self.registry.remove(pid);
      self.release_after.borrow_mut().push(pid);
      log::debug!("anydb_pg_server: session rejected after gate close");
      return;
    };
    let task = spawn_local(async move {
      let _gate_guard = gate_guard;
      match session.run().await {
        Ok(end) => done.borrow_mut().push(end),
        Err(err) => {
          // The session consumed its socket and returned before releasing the
          // slot, so the core loop owns that release from here.
          registry.remove(pid);
          release_after.borrow_mut().push(pid);
          log::debug!("anydb_pg_server: session ended: {err:?}");
        }
      }
      task_map.borrow_mut().remove(&pid);
      notify.notify_one();
    });
    self.active_task.borrow_mut().insert(pid, task);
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
    let Some(session) = self.login_conn(conn, sni_host, open).await? else {
      return Ok(());
    };
    let end = session.run().await?;
    self.finish_session(end).await
  }

  /// Authenticates one connection and returns its active session.
  async fn login_conn<O>(
    &mut self,
    conn: Conn,
    sni_host: Option<&str>,
    open: &mut O,
  ) -> Result<Option<ActiveSession<S, R>>>
  where
    O: SessionOpenSpi<Session = S, Repl = R>,
  {
    let mut conn = conn;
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
    let lookup = match self.auth.lookup(&login_req).await {
      Ok(lookup) => lookup,
      Err(diag) => {
        reject(&mut conn, &diag).await?;
        return Ok(None);
      }
    };
    if lookup.require_tls && !is_tls {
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
      .role
      .valid_until_us
      .is_some_and(|valid_until| valid_until <= now_us())
    {
      reject(&mut conn, &auth::auth_failure(user)).await?;
      return Ok(None);
    }

    let guard = match self
      .auth
      .acquire_conn_slot(
        lookup.tenant.tenant_id,
        lookup.database.db_id,
        lookup.role.role_id,
      )
      .await
    {
      Ok(guard) => guard,
      Err(diag) => {
        reject(&mut conn, &diag).await?;
        return Ok(None);
      }
    };

    let Some(verifier) = lookup.scram_verifier() else {
      self.auth.release_conn_slot(guard);
      reject(&mut conn, &auth::auth_failure(user)).await?;
      return Ok(None);
    };
    let rem = deadline.saturating_duration_since(Instant::now());
    match timeout(rem, auth::scram_handshake(&mut conn, verifier)).await {
      Ok(Ok(())) => {}
      Ok(Err(err)) => {
        self.auth.release_conn_slot(guard);
        reject(&mut conn, &err.diag()).await?;
        return Ok(None);
      }
      Err(_) => {
        self.auth.release_conn_slot(guard);
        reject(&mut conn, &startup_timeout_diag()).await?;
        return Ok(None);
      }
    }

    let session_auth = SessionAuth::new(&lookup);
    let pid = self
      .pid
      .next(self.cancel.as_ref().map(|cancel| &cancel.hub));
    let conn_epoch = fastrand::u64(..);
    let (secret, token) = register_active(&self.registry, pid, conn_epoch, req.proto_ver);
    if let Err(err) = self
      .startup_done(&mut conn, &session_auth, pid, secret.as_bytes())
      .await
    {
      self.registry.remove(pid);
      self.auth.release_conn_slot(guard);
      return Err(err);
    }

    let mut session = match open.open_session(&session_auth).await {
      Ok(session) => session,
      Err(diag) => {
        self.registry.remove(pid);
        self.auth.release_conn_slot(guard);
        reject(&mut conn, &diag).await?;
        return Ok(None);
      }
    };
    // `session_replication_role` is a libpq `options -c` setting, so it must
    // reach the executor before the first statement runs.
    if let Some(role) = req.opt.session_replication_role
      && let Err(diag) = session.set_guc(SESSION_REPLICATION_ROLE, role).await
    {
      self.registry.remove(pid);
      self.auth.release_conn_slot(guard);
      reject(&mut conn, &diag).await?;
      return Ok(None);
    }
    let repl = if req.replication() {
      match open.open_repl(&session_auth).await {
        Ok(repl) => Some(repl),
        Err(diag) => {
          self.registry.remove(pid);
          self.auth.release_conn_slot(guard);
          reject(&mut conn, &diag).await?;
          return Ok(None);
        }
      }
    } else {
      None
    };

    self.guard_map.borrow_mut().insert(pid, guard);
    // A local socket has no idle parking path in `pg/net`, so it stays active.
    let can_park = self.cfg.idle_park && !matches!(conn.stream.io(), IoStream::Uds(_));
    let seed = SessionSeed {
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
    };
    Ok(Some(ActiveSession::new(seed)))
  }

  /// Sends the parameter burst, cancel key and first `ReadyForQuery`.
  async fn startup_done(
    &self,
    conn: &mut Conn,
    auth: &SessionAuth,
    pid: u32,
    secret: &[u8],
  ) -> Result<()> {
    write_startup_done(conn, auth, pid, secret).await
  }

  /// Handles one accepted packet without blocking the core loop on network I/O.
  fn handle_incoming(&mut self, incoming: Incoming, stop: &Shutdown) -> Result<()> {
    match incoming {
      Incoming::Conn(mut conn) => {
        let sni = conn.take_sni();
        let startup_timeout = self.cfg.startup_timeout;
        let tls_required = self.cfg.requires_tls();
        let login_done = Rc::clone(&self.login_done);
        let notify = Rc::clone(&self.notify);
        let login_stop = stop.clone();
        spawn_local(async move {
          let mut conn = conn;
          let deadline = Instant::now() + startup_timeout;
          let outcome = select(
            timeout(
              startup_timeout,
              read_startup_stage(&mut conn, sni.as_deref(), tls_required),
            ),
            login_stop.wait(),
          )
          .await;
          match outcome {
            Either::Left(Ok(Ok(Some((code, body))))) => {
              login_done.borrow_mut().push_back(LoginReady::Parsed {
                conn,
                parsed: ParsedLogin {
                  sni,
                  code,
                  body,
                  deadline,
                },
              });
              notify.notify_one();
            }
            Either::Left(Ok(Ok(None))) => {
              let _ = conn.shutdown().await;
            }
            Either::Left(Ok(Err(err))) => {
              log::debug!("anydb_pg_server: startup read failed: {err:?}");
              let _ = conn.shutdown().await;
            }
            Either::Left(Err(_)) | Either::Right(()) => {
              let _ = reject(&mut conn, &startup_timeout_diag()).await;
              let _ = conn.shutdown().await;
            }
          }
        });
        Ok(())
      }
      Incoming::Cancel(req) => {
        if matches!(
          cancel::dispatch(&req, &self.registry, &self.idle_cancel),
          CancelMatch::Miss
        ) {
          // The pid may belong to another core; the hub addresses the core that
          // owns it. Without a hub the request is local-only.
          match &self.cancel {
            Some(cancel) if cancel.hub.route(&req) => {}
            _ => log::debug!(
              "anydb_pg_server: rejected cancel request for pid {}",
              req.pid
            ),
          }
        }
        Ok(())
      }
    }
  }

  /// Handles one idle readiness or sweep result.
  async fn handle_wake<O>(&mut self, wake: IdleWake, open: &mut O) -> Result<()>
  where
    O: SessionOpenSpi<Session = S, Repl = R>,
  {
    match wake {
      IdleWake::Sweep => {
        let outcome = self.idle.sweep(Instant::now());
        for resumed in outcome.resumed_li {
          if let Err(err) = self.expire_idle(resumed).await {
            log::debug!("anydb_pg_server: idle expiry failed: {err:?}");
          }
        }
        // Every entry whose unpark failed was removed from the store, so its
        // slot and idle cancel entry must be released even though no socket
        // came back.
        for pid in outcome.lost_pid_li {
          self.release_pid(pid);
        }
        if let Some(err) = outcome.first_err {
          log::debug!("anydb_pg_server: idle sweep failed: {err:?}");
        }
        self.idle.reclaim_idle();
      }
      IdleWake::Ready(event_li) => {
        for event in event_li {
          let outcome = self.idle.resume_event(event);
          if let Some(pid) = outcome.lost_pid {
            self.release_pid(pid);
          }
          match outcome.take {
            Some(IdleTake::Resumed(resumed)) => {
              if let Err(err) = self.resume_idle(*resumed, open).await {
                log::debug!("anydb_pg_server: idle resume failed: {err:?}");
              }
            }
            Some(IdleTake::Closed(pid)) => self.release_pid(pid),
            None => {}
          }
          if let Some(err) = outcome.err {
            log::debug!("anydb_pg_server: idle unpark failed: {err:?}");
          }
        }
      }
    }
    Ok(())
  }

  /// Rehydrates one parked connection and runs it again.
  async fn resume_idle<O>(&mut self, resumed: ResumedIdle, open: &mut O) -> Result<()>
  where
    O: SessionOpenSpi<Session = S, Repl = R>,
  {
    let ResumedIdle { state, meta } = resumed;
    let idle_entry = self.idle_cancel.borrow_mut().remove(&meta.pid);
    drop(idle_entry);
    if meta.abort.is_aborted() {
      let pid = meta.pid;
      self.release_pid(pid);
      let mut conn = Conn::from_idle(meta.peer, state);
      let _ = encode::send_error(&mut conn, &cancel_diag());
      let _ = conn.flush().await;
      let _ = conn.shutdown().await;
      return Ok(());
    }

    let mut conn = Conn::from_idle(meta.peer, state);
    let mut session = match open.open_session(&meta.auth).await {
      Ok(session) => session,
      Err(diag) => {
        self.release_pid(meta.pid);
        reject(&mut conn, &diag).await?;
        return Ok(());
      }
    };
    if let Some(delta) = meta.guc.as_deref()
      && let Err(diag) = session.restore_guc_delta(delta).await
    {
      self.release_pid(meta.pid);
      reject(&mut conn, &diag).await?;
      return Ok(());
    }
    if let Some(prep) = meta.prep.as_deref() {
      for (name, entry) in prep {
        if let Err(diag) = session
          .parse(name.as_str(), &entry.sql, &entry.param_oid_li)
          .await
        {
          log::debug!("anydb_pg_server: could not reparse {name}: {diag:?}");
        }
      }
    }
    let prep = meta.prep.map(|prep| *prep).unwrap_or_default();
    let repl = if meta.replication {
      match open.open_repl(&meta.auth).await {
        Ok(repl) => Some(repl),
        Err(diag) => {
          self.release_pid(meta.pid);
          reject(&mut conn, &diag).await?;
          return Ok(());
        }
      }
    } else {
      None
    };
    let mut server_guc = GucState::new();
    if session.get_guc(ON_CONFLICT_DEFER_AUTOID).as_deref() == Some(GUC_OFF) {
      server_guc.on_conflict_defer_autoid = false;
    }
    let token = reregister(
      &self.registry,
      meta.pid,
      meta.conn_epoch,
      meta.proto_ver,
      meta.secret,
    );
    let seed = SessionSeed {
      conn,
      auth: *meta.auth,
      session,
      repl,
      pid: meta.pid,
      conn_epoch: meta.conn_epoch,
      proto_ver: meta.proto_ver,
      cancel: ActiveCancel {
        secret: meta.secret,
        token,
      },
      registry: self.registry.clone(),
      replication: meta.replication,
      deep_idle: self.cfg.deep_idle,
      idle_park: self.cfg.idle_park,
      idle_park_delay: self.cfg.idle_park_delay,
      shutting_down: Rc::clone(&self.shutting_down),
      resumed: true,
      guc: server_guc,
      prep,
      managed_read: !self.cfg.idle_park,
    };
    self.spawn_session(ActiveSession::new(seed));
    Ok(())
  }

  /// Sends `FATAL 57P05` to one expired idle connection.
  async fn expire_idle(&mut self, resumed: ResumedIdle) -> Result<()> {
    let ResumedIdle { state, meta } = resumed;
    let entry = self.idle_cancel.borrow_mut().remove(&meta.pid);
    drop(entry);
    let pid = meta.pid;
    let aborted = meta.abort.is_aborted();
    self.release_pid(pid);
    let mut conn = Conn::from_idle(meta.peer, state);
    let (diag, severity) = if aborted {
      (cancel_diag(), Severity::Error)
    } else {
      (timeout_diag(TimeoutKind::IdleSession), Severity::Fatal)
    };
    let _ = encode::send_diag(&mut conn, &diag, severity);
    let _ = conn.flush().await;
    let _ = conn.shutdown().await;
    Ok(())
  }

  /// Parks or releases one finished session.
  async fn finish_session(&mut self, end: RunEnd) -> Result<()> {
    match end {
      RunEnd::Closed { pid } => {
        self.release_pid(pid);
      }
      RunEnd::Idle(park_part) => {
        let park_part = *park_part;
        let pid = park_part.pid;
        if self.shutting_down.get() {
          // A session that goes idle after shutdown started is closed, not
          // parked again, and receives the same `FATAL 57P01`.
          self.release_pid(pid);
          let mut conn = conn_from_park_part(park_part);
          let diag = PgDiag::new(SQLSTATE_ADMIN_SHUTDOWN, ADMIN_SHUTDOWN_MSG);
          let _ = encode::send_diag(&mut conn, &diag, Severity::Fatal);
          let _ = conn.flush().await;
          let _ = conn.shutdown().await;
          return Ok(());
        }
        let secret = park_part.secret;
        let source = AbortSource::new();
        let token = source.token();
        self
          .idle_cancel
          .borrow_mut()
          .insert(pid, IdleCancel { source, secret });
        yield_now().await;
        if let Err(err) = self.idle.park(park_part, token) {
          // The store copies the pid out before parking, so the slot is always
          // released even when `hio_idle` already dropped the metadata.
          self.release_pid(pid);
          return Err(err);
        }
      }
    }
    Ok(())
  }
}

/// Rebuilds the connection of a session that just dehydrated.
fn conn_from_park_part(park_part: ParkPart) -> Conn {
  let ParkPart {
    state, tls, peer, ..
  } = park_part;
  let IdleState { io, cfg, pool, .. } = state;
  Conn::from_idle(
    peer,
    IdleState {
      io,
      tls: tls.map(|state| *state),
      cfg,
      pool,
    },
  )
}

/// Sends the parameter burst, cancel key and first `ReadyForQuery`.
async fn write_startup_done(
  conn: &mut Conn,
  auth: &SessionAuth,
  pid: u32,
  secret: &[u8],
) -> Result<()> {
  for (name, value) in PARAM_BURST {
    encode::send_parameter(conn, name, value)?;
  }
  encode::send_parameter(
    conn,
    "is_superuser",
    if auth.is_superuser { "on" } else { "off" },
  )?;
  encode::send_be(
    conn,
    &BeMessage::BackendKeyData {
      process_id: pid as i32,
      secret: Cow::Owned(secret.to_vec()),
    },
  )?;
  encode::send_ready(conn, TxnState::Idle)?;
  conn.flush().await?;
  Ok(())
}

/// Reads and validates the startup packet before catalog lookup, returning
/// `None` if a startup-level error was already sent back to the client.
async fn read_startup_stage(
  conn: &mut Conn,
  sni_host: Option<&str>,
  tls_required: bool,
) -> Result<Option<(u32, Vec<u8>)>> {
  let is_tls = conn.stream.io().is_tls();
  let (code, body) = {
    let packet = conn.read_startup().await?;
    (packet.code, packet.body.to_vec())
  };
  let req = match StartupReq::parse(code, &body, is_tls, sni_host) {
    Ok(req) => req,
    Err(err) => {
      reject(conn, &err.diag()).await?;
      return Ok(None);
    }
  };
  if let Some(version) = req.negotiate_version() {
    encode::send_be(
      conn,
      &BeMessage::NegotiateProtocolVersion {
        version,
        unrecognized_option_li: Cow::Owned(req.unrecognized_option_li.clone()),
      },
    )?;
    conn.flush().await?;
  }
  if tls_required && !is_tls {
    let diag = PgDiag::new(
      SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION,
      "TLS connection required",
    );
    reject(conn, &diag).await?;
    return Ok(None);
  }
  if let Err(err) = req.user() {
    reject(conn, &err.diag()).await?;
    return Ok(None);
  }
  Ok(Some((code, body)))
}

fn startup_timeout_diag() -> PgDiag {
  PgDiag::new(
    SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION,
    "authentication timed out",
  )
}

fn spawn_reject(mut conn: Box<Conn>, diag: PgDiag) {
  spawn_local(async move {
    let _ = reject(&mut conn, &diag).await;
    let _ = conn.shutdown().await;
  });
}

/// Sends one diagnostic and closes the connection.
async fn reject(conn: &mut Conn, diag: &PgDiag) -> Result<()> {
  encode::send_error(conn, diag)?;
  conn.flush().await?;
  Ok(())
}

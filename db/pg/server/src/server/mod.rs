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
  net::IpAddr,
  time::Duration,
};
use std::{borrow::Cow, io::Error as IoError, rc::Rc, time::Instant};

use anydb_base::{Error as BaseError, TimeoutBudget, TimeoutKind, now_us};
use anydb_engine_spi::{ConnLease, EngineAuthSpi, ResumedConn as NetResumedConn, SessionIdentity};
use anydb_net::{
  CancelRegistry, CancelReq, CoreCfg, CoreServer, CoreStat, IoStream, PID_NODE_MASK, Shutdown,
  is_local_pid, is_valid_session_pid, pid_node_id,
};
use anydb_pg_err::{
  PgDiag, SQLSTATE_ADMIN_SHUTDOWN, SQLSTATE_CANNOT_CONNECT_NOW,
  SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION, SQLSTATE_INVALID_CATALOG_NAME,
  SQLSTATE_TOO_MANY_CONNECTIONS,
};
use anydb_pg_net::{Conn, Error as AnydbPgNetError, IdleState, Listener, StreamCfg};
use anydb_pg_proto::{
  AuthLookup, BeMessage, CLIENT_ENCODING, DATE_STYLE, INTEGER_DATETIMES, PgResult, ReplHandlerSpi,
  SERVER_ENCODING, SERVER_VERSION, SERVER_VERSION_NUM, STANDARD_CONFORMING_STRINGS, Severity,
  SqlSessionSpi, TIME_ZONE, TransactionStatus,
};
use hio::{
  Either,
  net::current_net_core,
  select, spawn_local,
  sync::{AbortSource, AbortToken, Mutex},
  time::{sleep, timeout},
};
use ihash::HashMap;

use crate::{
  ADMIN_SHUTDOWN_MSG, auth,
  cancel::{
    self, CancelCfg, CancelMatch, CancelRateLimiter, IdleCancelMap, IdleSweepSlot, PidAlloc,
    idle_cancel_map, register_active,
  },
  cluster::{CancelListenerSpi, ClusterHookSpi, NotifyListenerSpi},
  encode,
  error::{Error, Result},
  guc,
  idle::PgIdleSession,
  query::PrepTable,
  session::{
    ActiveSession,
    seed::{ActiveCancel, RunEnd, SessionSeed},
  },
  startup::{ServerCfg, StartupReq},
};

mod handler;
mod login;

pub use handler::PgHandler;
use handler::PgHook;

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
  ("IntervalStyle", guc::INTERVAL_STYLE),
];

/// SCRAM iteration count reported in `ParameterStatus`.
const SCRAM_ITERATION_CNT: &str = "4096";

/// Startup parameters forwarded to the executor as session GUCs.
const STARTUP_GUC_LI: &[&str] = &[
  "application_name",
  "client_encoding",
  "DateStyle",
  "TimeZone",
  "search_path",
  "standard_conforming_strings",
  "extra_float_digits",
  "session_replication_role",
  "statement_timeout",
  "lock_timeout",
  "idle_in_transaction_session_timeout",
  "default_transaction_read_only",
  "IntervalStyle",
];

/// `ReadyForQuery('I')` frame emitted by an in-place `Sync`.
const READY_IDLE: [u8; 6] = *b"Z\0\0\0\x05I";
/// Smallest valid frame length field, which covers only itself.
const MIN_FRAME_LEN: usize = 4;
/// Bounded time allowed to write a rejection diagnostic to a slow peer.
const REJECT_TIMEOUT: Duration = Duration::from_secs(5);
/// Bounded backoff after a cluster listener fails and marks itself invalid.
///
/// The listener rebuilds itself on its next poll, so the driver only waits out
/// a failed rebuild instead of re-polling a dead stream in a tight loop.
const LISTENER_BACKOFF: Duration = Duration::from_millis(500);

/// Phantom marker binding the session and replication types.
type PairMark<S, R> = PhantomData<fn() -> (S, R)>;

/// One server core.
pub struct Server<S, R, A, H> {
  /// Listener and session policy.
  cfg: ServerCfg,
  /// Compute node id stamped into wire backend pids.
  node_id: u32,
  /// Login metadata resolver shared by every handshake of this core.
  auth: A,
  /// Cancel router and inbox.
  cancel: Option<CancelCfg>,
  /// Active cancel registry.
  registry: CancelRegistry,
  /// Cancel entries of parked connections.
  idle_cancel: IdleCancelMap,
  /// Per-source limit on cross-node cancel forwarding.
  cancel_rate: Rc<RefCell<CancelRateLimiter>>,
  /// Wakers triggering immediate idle-pool sweeps across listeners of this engine.
  idle_sweep: IdleSweepSlot,
  /// Frame-channel tuning of the listener, reused when a parked transport is
  /// rehydrated by the shutdown or idle-timeout sweep.
  stream: Cell<StreamCfg>,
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
  /// Node-level cluster listener builder.
  cluster: H,
  /// Session and replication types.
  marker: PairMark<S, R>,
}

impl<S, R, A, H> Server<S, R, A, H>
where
  S: SqlSessionSpi + 'static,
  R: ReplHandlerSpi + 'static,
  A: EngineAuthSpi<Lookup = AuthLookup> + 'static,
  H: ClusterHookSpi + 'static,
{
  /// Creates a server on the calling core with the mandatory cluster hook.
  ///
  /// # Errors
  ///
  /// Returns a state failure when the node id is outside `1..=PID_NODE_MASK`,
  /// when the listener core exceeds the pid core field, or when the
  /// operating-system CSPRNG cannot produce the per-process cancel key.
  pub fn new(cfg: ServerCfg, auth: A, cancel: Option<CancelCfg>, cluster: H) -> Result<Self> {
    if !(1..=PID_NODE_MASK).contains(&cfg.node_id) {
      return Err(Error::State(
        "server node id is outside the wire node field",
      ));
    }
    let core = cancel.as_ref().map_or(0, |cancel| cancel.core);
    let node_id = cfg.node_id;
    let registry =
      CancelRegistry::new().map_err(|_| Error::State("operating-system CSPRNG unavailable"))?;
    let pid = PidAlloc::new(core, node_id)?;
    Ok(Self {
      cfg,
      node_id,
      auth,
      cancel,
      registry,
      idle_cancel: idle_cancel_map(),
      cancel_rate: Rc::new(RefCell::new(CancelRateLimiter::default())),
      idle_sweep: IdleSweepSlot::default(),
      stream: Cell::new(StreamCfg::default()),
      pid: RefCell::new(pid),
      guard_map: Rc::new(RefCell::new(HashMap::default())),
      id_pid: Rc::new(RefCell::new(HashMap::default())),
      stat: CoreStat::new(),
      shutting_down: Rc::new(Cell::new(false)),
      cluster,
      marker: PhantomData,
    })
  }

  /// Shares one cancel registry across sibling listeners of the same core.
  ///
  /// Plain TCP, TLS TCP and the Unix socket of one worker core run on one
  /// engine. Sharing the registry lets a cancel row consumed by any of their
  /// listeners wake a session registered by another, and keeps their wire pid
  /// spaces disjoint.
  #[must_use]
  pub fn with_cancel_registry(mut self, registry: CancelRegistry) -> Self {
    self.registry = registry;
    self
  }

  /// Cancel registry shared with the sibling listeners of this core.
  #[doc(hidden)]
  #[must_use]
  pub fn cancel_registry(&self) -> CancelRegistry {
    self.registry.clone()
  }

  /// Shares an idle-cancel map and sweep waker across sibling listeners of one core.
  #[must_use]
  pub fn with_idle_cancel(mut self, idle_cancel: IdleCancelMap, idle_sweep: IdleSweepSlot) -> Self {
    self.idle_cancel = idle_cancel;
    self.idle_sweep = idle_sweep;
    self
  }

  /// Builds the node-level notification listener, or `None` when unwired.
  ///
  /// # Errors
  ///
  /// Returns the listener construction failure of the application hook.
  pub async fn build_notify_listener(&mut self) -> Result<Option<H::Notify>> {
    self.cluster.notify_listener().await
  }

  /// Builds the cross-node cancel-signal listener, or `None` when unwired.
  ///
  /// # Errors
  ///
  /// Returns the listener construction failure of the application hook.
  pub async fn build_cancel_listener(&mut self) -> Result<Option<H::Cancel>> {
    self.cluster.cancel_listener().await
  }

  /// Compute node id stamped into every wire backend pid.
  #[inline]
  pub const fn node_id(&self) -> u32 {
    self.node_id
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
  pub async fn run<O>(mut self, listener: Listener, stop: Shutdown, open: O) -> Result<()>
  where
    O: SessionOpenSpi<Session = S, Repl = R> + 'static,
  {
    let notify_listener = self.build_notify_listener().await?;
    let cancel_listener = self.build_cancel_listener().await?;
    let (net_listener, net_cfg) = listener.into_raw();
    let cancel_port = self.cancel.as_mut().and_then(|cancel| cancel.port.take());
    let stat = self.stat.clone();
    let core_cfg = CoreCfg {
      idle_park_delay: self.cfg.idle_park_delay,
      deep_idle: self.cfg.deep_idle,
      idle_sweep: self.cfg.idle_sweep,
      idle_batch: self.cfg.idle_batch,
      shutdown_grace: self.cfg.shutdown_grace,
    };
    let listener_stop = stop.clone();
    self.stream.set(net_cfg.stream);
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
      CoreServer::build(net_listener, handler, hook, core_cfg, stop).map_err(from_net_err)?;
    if let Some(port) = cancel_port {
      core = core.with_cancel(port);
    }
    core = core.with_stat(stat);
    server.idle_sweep.register(core.idle_sweep_waker());
    spawn_notify_listener(notify_listener, listener_stop.clone());
    spawn_cancel_listener(cancel_listener, Rc::clone(&server), listener_stop);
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

  /// Sends `FATAL 57P01` to one parked connection and closes it.
  pub(super) async fn terminate_idle(
    &self,
    resumed: NetResumedConn<PgIdleSession>,
    stream: StreamCfg,
  ) {
    let diag = PgDiag::new(SQLSTATE_ADMIN_SHUTDOWN, ADMIN_SHUTDOWN_MSG);
    self.drain_idle(resumed, &diag, stream).await;
  }

  /// Sends `FATAL 57P05` to one parked connection whose idle deadline elapsed.
  ///
  /// The executor session is never reopened: the parked connection is only
  /// rehydrated to carry the fatal diagnostic and is then closed.
  pub(super) async fn timeout_idle(
    &self,
    resumed: NetResumedConn<PgIdleSession>,
    stream: StreamCfg,
  ) {
    let kind = TimeoutKind::IdleSession;
    let diag = PgDiag::new(kind.sqlstate(), kind.message());
    self.drain_idle(resumed, &diag, stream).await;
  }

  /// Rehydrates one parked transport, sends `diag` and closes it.
  async fn drain_idle(
    &self,
    resumed: NetResumedConn<PgIdleSession>,
    diag: &PgDiag,
    stream: StreamCfg,
  ) {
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
        cfg: stream,
        pool: current_net_core().shared_pool(),
      },
      &rx_prefix,
    );
    let _ = encode::send_diag(&mut conn, diag, Severity::Fatal);
    let _ = conn.flush().await;
    let _ = conn.shutdown().await;
  }

  /// Dispatches one cancel request against this core's tables.
  pub(super) fn dispatch_cancel(&self, req: &CancelReq) -> CancelMatch {
    let matched = cancel::dispatch(req, &self.registry, &self.idle_cancel);
    if matched == CancelMatch::Idle {
      // A parked match is only observed by the idle sweep, so request one now
      // instead of waiting for the coarse one-hertz pass.
      self.idle_sweep.wake_all();
    }
    if matched == CancelMatch::Miss {
      log::debug!(
        "anydb_pg_server: rejected cancel request for pid {}",
        req.pid
      );
    }
    matched
  }

  /// Routes one protocol-level cancel frame that arrived on this core.
  ///
  /// A request already owned by this core is never forwarded through the hub,
  /// which would only loop back into the same mailbox. A pid stamped with
  /// another compute node must not be routed into this node's hub either.
  pub(super) fn route_cancel(&self, req: &CancelReq) -> bool {
    if self.dispatch_cancel(req) != CancelMatch::Miss {
      return true;
    }
    let Some(cancel) = &self.cancel else {
      return false;
    };
    if !is_local_pid(self.node_id, req.pid) {
      return false;
    }
    cancel.hub.owner_of(req.pid) != cancel.core && cancel.hub.route(req)
  }

  /// Compute node addressed by one wire pid, when it is not this node.
  ///
  /// The wire pid allocator stamps the node into the high bit field, so the
  /// decoder recovers it with a single shift and mask.
  pub(super) fn remote_cancel_node(&self, req: &CancelReq) -> Option<u32> {
    // A negative value (bit 31 set), a zero node field or the reserved
    // broadcast sequence can never name a remote session, so it is rejected
    // before it reaches the durable signal table.
    if !is_valid_session_pid(req.pid) {
      return None;
    }
    let target = pid_node_id(req.pid);
    (target != self.node_id).then_some(target)
  }

  /// Whether one source address may forward another cross-node cancel.
  ///
  /// A Unix-socket peer is local and trusted; a TCP flood is counted per source
  /// and shed once its window is exhausted.
  pub(super) fn cancel_rate_allow(&self, source: Option<IpAddr>) -> bool {
    source.is_none_or(|ip| self.cancel_rate.borrow_mut().allow(ip, Instant::now()))
  }

  /// Persists one authenticated wire cancel request for another compute node.
  pub(super) async fn forward_cancel(&self, target_node_id: u32, req: &CancelReq) -> Result<()> {
    self
      .cluster
      .forward_cancel(target_node_id, req.pid, req.secret_slice())
      .await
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

/// Drives one optional node-level notification listener until shutdown.
fn spawn_notify_listener<N>(listener: Option<N>, stop: Shutdown)
where
  N: NotifyListenerSpi + 'static,
{
  let Some(mut listener) = listener else {
    return;
  };
  spawn_local(async move {
    loop {
      // The listener itself waits for the next CDC change, so the loop needs no
      // timer: a quiet node performs no periodic catalog scan.
      let poll = Box::pin(listener.poll());
      match select(poll, stop.wait()).await {
        Either::Left(Ok(())) => {}
        Either::Left(Err(err)) => {
          // The listener marked itself invalid and rebuilds on the next poll;
          // a bounded backoff absorbs a failed rebuild without a poll timer.
          log::debug!("anydb_pg_server: notify listener poll failed: {err:?}");
          if let Either::Left(()) = select(stop.wait(), sleep(LISTENER_BACKOFF)).await {
            break;
          }
        }
        Either::Right(()) => break,
      }
      if stop.hit() {
        break;
      }
      // A listener that returned without a change yields once instead of
      // spinning the worker core.
      hio::yield_now().await;
    }
  });
}

/// Drives one optional cross-node cancel listener and forwards its pids.
fn spawn_cancel_listener<S, R, A, H, C>(
  listener: Option<C>,
  server: Rc<Server<S, R, A, H>>,
  stop: Shutdown,
) where
  S: SqlSessionSpi + 'static,
  R: ReplHandlerSpi + 'static,
  A: EngineAuthSpi<Lookup = AuthLookup> + 'static,
  H: ClusterHookSpi + 'static,
  C: CancelListenerSpi + 'static,
{
  let Some(mut listener) = listener else {
    return;
  };
  spawn_local(async move {
    loop {
      // The catalog scan and delete futures are large; box them so the task
      // state machine stays within a default worker stack frame.
      let poll = Box::pin(listener.poll());
      match select(poll, stop.wait()).await {
        Either::Left(Ok(())) => {
          if drain_cancel_batch(&mut listener, &server) {
            server.idle_sweep.wake_all();
          }
          hio::yield_now().await;
        }
        Either::Left(Err(err)) => {
          log::debug!("anydb_pg_server: cancel listener poll failed: {err:?}");
          // Every signal decoded before the failing delete must still reach
          // the tables instead of waiting for the retry after the backoff.
          if drain_cancel_batch(&mut listener, &server) {
            server.idle_sweep.wake_all();
          }
          if let Either::Left(()) = select(stop.wait(), sleep(LISTENER_BACKOFF)).await {
            break;
          }
        }
        Either::Right(()) => break,
      }
      if stop.hit() {
        break;
      }
    }
  });
}

/// Dispatches every cancel signal queued by the latest listener poll.
///
/// Returns whether an idle connection matched, so the caller can request an
/// immediate idle-pool sweep instead of waiting for the coarse one-hertz pass.
fn drain_cancel_batch<S, R, A, H, C>(listener: &mut C, server: &Server<S, R, A, H>) -> bool
where
  S: SqlSessionSpi + 'static,
  R: ReplHandlerSpi + 'static,
  A: EngineAuthSpi<Lookup = AuthLookup> + 'static,
  H: ClusterHookSpi + 'static,
  C: CancelListenerSpi,
{
  let mut woke_idle = false;
  // A wire-secret signal carries no registry entry of its own; the server
  // verifies it against the active and idle cancel tables.
  for wire in listener.take_wire_cancel_li() {
    let len = usize::from(wire.secret.len);
    let Some(secret) = wire.secret.bytes.get(..len) else {
      continue;
    };
    let Some(req) = CancelReq::new(wire.pid, secret) else {
      continue;
    };
    if server.dispatch_cancel(&req) == CancelMatch::Idle {
      woke_idle = true;
    }
  }
  for pid in listener.take_pid_li() {
    // The engine already delivered the signal to the parked entry with its
    // reason, so a plain cancel never closes a connection here; only an active
    // wire registration still needs its abort broadcast.
    server.registry.abort(pid);
  }
  woke_idle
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

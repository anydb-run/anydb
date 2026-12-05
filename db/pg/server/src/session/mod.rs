//! Active PostgreSQL session state machine.
//!
//! One session owns its socket, its executor handle and its replication handler.
//! It processes simple and extended query messages, routes replication commands
//! per frame, enforces the five session timeout through [`timeout::race`], and
//! dehydrates itself as soon as it reaches `ReadyForQuery('I')` with empty
//! buffers.

use core::{
  future::Future,
  mem::take,
  pin::{Pin, pin},
  slice,
  time::Duration,
};
use std::{borrow::Cow, cell::Cell, rc::Rc, time::Instant};

use anydb_base::{Oid, SQLSTATE_ACTIVE_SQL_TXN, SqlType, TimeoutBudget, TimeoutKind};
use anydb_engine_spi::{IdleParkReq, SessionIdentity};
use anydb_net::{CancelRegistry, unix_now_ms};
use anydb_pg_err::{
  PgDiag, SQLSTATE_ADMIN_SHUTDOWN, SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_PROTOCOL_VIOLATION,
  SQLSTATE_QUERY_CANCELED,
};
use anydb_pg_net::{Conn, IdleState};
use anydb_pg_proto::{
  AuthKind, BeMessage, BindReq, CopyResponse, DataRowFieldList, ExecOutput, FeMessage,
  FieldDescription, FormatCode, PROTOCOL_VERSION_3, ReplFrame, ReplHandlerSpi, ReplOutcome,
  ReplStreamSpi, Severity, SqlSessionSpi, StatementOrPortal, TransactionStatus,
};
use hio::{
  Either,
  net::AsyncReadable,
  select,
  sync::{AbortSource, AbortToken},
  time::{sleep, sleep_until, timeout},
};
use hipstr::LocalHipStr;
use ihash::HashMap;

use crate::{
  ADMIN_SHUTDOWN_MSG,
  cancel::{CancelSecret, IdleCancel, IdleCancelMap, idle_cancel_map, reregister},
  encode,
  error::Result,
  guc::{self, GUC_OFF, GUC_ON, GucCmd, GucState, ON_CONFLICT_DEFER_AUTOID},
  idle::PgIdleSession,
  query::{self, PrepEntry, PrepTable},
  timeout::{self, TimeoutState},
};

/// Time allowed for the driver to retire a cancelled readiness poll before the
/// idle socket is detached.
const GRACE_SETTLE: Duration = Duration::from_millis(1);
/// Flush the row set once the pending write buffer reaches this size.
const RESULT_FLUSH_BYTES: usize = 256 * 1024;
/// Upper bound of bound portals kept for `Describe`.
const PORTAL_LIMIT: usize = 4096;
/// Reclaim a reusable frame buffer above this capacity after one large message.
const BUF_HIGH_WATER: usize = 256 * 1024;
/// Capacity a reclaimed buffer shrinks back to.
const BUF_LOW_WATER: usize = 64 * 1024;

/// Whether one simple-query fragment may join an implicit batch transaction.
fn sql_is_batchable(sql: &str) -> bool {
  let first = sql
    .trim_start()
    .split(|ch: char| ch.is_whitespace() || ch == '(')
    .next()
    .unwrap_or("");
  ![
    "begin",
    "start",
    "commit",
    "end",
    "rollback",
    "savepoint",
    "release",
    "copy",
  ]
  .iter()
  .any(|verb| first.eq_ignore_ascii_case(verb))
}

/// Whether one statement changes a session GUC or transaction-local set.
fn sql_syncs_guc(sql: &str) -> bool {
  let text = sql.trim_start();
  [
    "SET",
    "RESET",
    "DISCARD",
    "ROLLBACK",
    "COMMIT",
    "RELEASE",
    "SAVEPOINT",
  ]
  .iter()
  .any(|verb| {
    text
      .get(..verb.len())
      .is_some_and(|head| head.eq_ignore_ascii_case(verb))
  })
}

/// Whether one executor output changes a session GUC or transaction-local set.
fn output_syncs_guc(out: &ExecOutput<'_>) -> bool {
  let ExecOutput::Command { cmd_tag } = out else {
    return false;
  };
  [
    "SET",
    "RESET",
    "DISCARD",
    "ROLLBACK",
    "COMMIT",
    "RELEASE",
    "SAVEPOINT",
  ]
  .iter()
  .any(|prefix| cmd_tag.starts_with(prefix))
}

/// Builds and boxes one session hand-off outside the caller's async frame.
///
/// A debug-profile frame dispatch (simple query, parse, bind, execute) spans
/// several hundred kilobytes because every message arm carries its own future
/// state. Boxing the hand-off keeps the driver's poll frames within the default
/// 2 MiB test-thread stack.
#[inline(never)]
pub(crate) fn pinned<'a, F, Fut>(make: F) -> Pin<Box<Fut>>
where
  F: FnOnce() -> Fut + 'a,
  Fut: Future + 'a,
{
  Box::pin(make())
}

/// Converts an absolute instant into a coarse Unix millisecond deadline.
fn deadline_ms(at: Option<Instant>, now: Instant, now_ms: u64) -> u64 {
  at.map_or(0, |deadline| {
    if deadline <= now {
      now_ms
    } else {
      let delta = u64::try_from(deadline.duration_since(now).as_millis()).unwrap_or(u64::MAX);
      now_ms.saturating_add(delta)
    }
  })
}

/// Cancel material of one active session.
pub struct ActiveCancel {
  /// Secret the client may echo.
  pub secret: CancelSecret,
  /// Abort broadcast registered for the session.
  pub token: AbortToken,
}

/// Everything needed to start one active session.
pub struct SessionSeed<S, R> {
  /// Negotiated transport.
  pub conn: Conn,
  /// Immutable authentication facts.
  pub auth: SessionIdentity,
  /// Executor handle.
  pub session: S,
  /// Replication handler, present only for `replication=database`.
  pub repl: Option<R>,
  /// Backend process id.
  pub pid: u32,
  /// Cancellation generation.
  pub conn_epoch: u64,
  /// Negotiated protocol version.
  pub proto_ver: u32,
  /// Cancel registration.
  pub cancel: ActiveCancel,
  /// Cancel registry used to re-arm after a cancel.
  pub registry: CancelRegistry,
  /// Whether replication commands are accepted.
  pub replication: bool,
  /// Deep-idle threshold.
  pub deep_idle: Duration,
  /// Whether the session parks after `ReadyForQuery('I')`.
  pub idle_park: bool,
  /// Hot-connection grace period served in place before dehydration.
  pub idle_park_delay: Duration,
  /// Shared flag set when the core enters graceful shutdown.
  pub shutting_down: Rc<Cell<bool>>,
  /// Whether this run was rehydrated from the idle set.
  pub resumed: bool,
  /// Server-owned GUC values restored from the idle overlay.
  pub guc: GucState,
  /// Prepared statements restored from the idle overlay.
  pub prep: PrepTable,
  /// Whether reads use the driver's managed receive window.
  pub managed_read: bool,
  /// Cancel entries of the connections parked in this core.
  pub idle_cancel: IdleCancelMap,
  /// Abort broadcast owned by the core driver for graceful shutdown.
  pub driver_abort: AbortToken,
}

/// What the session loop must do after one message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Control {
  /// Continue reading messages.
  Continue,
  /// Stop the current batch but keep the connection.
  StopBatch,
  /// Close the connection.
  Close,
}

/// Internal loop outcome before the consuming cleanup runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LoopEnd {
  /// The session reached a clean idle boundary.
  Idle,
  /// The session closed.
  Closed,
}

/// Outcome of a session run.
pub enum RunEnd {
  /// The session dehydrated into an idle connection.
  Idle(Box<IdleParkReq<PgIdleSession>>),
  /// The session closed; the core loop releases the slot of `pid`.
  Closed {
    /// Backend process id whose slot must be released.
    pid: u32,
  },
}

/// One guarded read result.
enum ReadOut {
  /// A complete frame whose payload sits in `read_buf`.
  Frame(u8),
  /// Clean end of stream.
  Eof,
  /// A session deadline expired.
  Deadline(TimeoutKind),
  /// The cancel or shutdown token aborted the pending read.
  Abort,
}

/// Result of one bounded read before the idle/transaction classification.
enum ReadWait {
  /// One frame tag, or a clean end of stream; body is in `read_buf`.
  Frame(Option<u8>),
  /// The read deadline expired.
  Deadline,
  /// The abort token fired.
  Abort,
}

/// One active PostgreSQL session.
pub struct ActiveSession<S: SqlSessionSpi, R: ReplHandlerSpi> {
  /// Negotiated transport.
  conn: Conn,
  /// Immutable authentication facts.
  auth: SessionIdentity,
  /// Executor handle.
  session: S,
  /// Replication handler.
  repl: Option<R>,
  /// Backend process id.
  pid: u32,
  /// Cancellation generation.
  conn_epoch: u64,
  /// Negotiated protocol version.
  proto_ver: u32,
  /// Cancel registration.
  cancel: ActiveCancel,
  /// Cancel registry used to re-arm.
  registry: CancelRegistry,
  /// Resolved deadlines.
  timeout: TimeoutState,
  /// Server-owned GUCs.
  guc: GucState,
  /// Prepared statements.
  prep: PrepTable,
  /// Portal-to-statement bindings used when describing utility statements.
  portal_stmt: HashMap<LocalHipStr<'static>, LocalHipStr<'static>>,
  /// Current transaction state.
  txn: TransactionStatus,
  /// Whether an extended-query batch is incomplete.
  in_pipeline: bool,
  /// Whether errors are skipped until the next `Sync`.
  skip_until_sync: bool,
  /// Whether replication commands are accepted.
  replication: bool,
  /// Last moment the client produced a message.
  last_activity: Instant,
  /// Deep-idle threshold.
  deep_idle: Duration,
  /// Whether the session parks after `ReadyForQuery('I')`.
  idle_park: bool,
  /// Hot-connection grace period served in place before dehydration.
  idle_park_delay: Duration,
  /// Shared flag set when the core enters graceful shutdown.
  shutting_down: Rc<Cell<bool>>,
  /// Whether the first read must run before the session may park again.
  resumed: bool,
  /// Whether reads use the driver's managed receive window.
  managed_read: bool,
  /// Cancel entries of the connections parked in this core.
  idle_cancel: IdleCancelMap,
  /// Abort broadcast owned by the core driver for graceful shutdown.
  driver_abort: AbortToken,
  /// Open `COPY FROM STDIN`; `true` when started by the extended protocol.
  copy_in: Option<bool>,
  /// Reusable scratch buffer holding the current inbound frame payload.
  read_buf: Vec<u8>,
}

mod copy;
mod extended;
mod repl;
mod simple;

impl<S: SqlSessionSpi, R: ReplHandlerSpi> ActiveSession<S, R> {
  /// Builds a session after authentication.
  #[must_use]
  pub fn new(seed: SessionSeed<S, R>) -> Self {
    let SessionSeed {
      conn,
      auth,
      session,
      repl,
      pid,
      conn_epoch,
      proto_ver,
      cancel,
      registry,
      replication,
      deep_idle,
      idle_park,
      idle_park_delay,
      shutting_down,
      resumed,
      guc,
      prep,
      managed_read,
      idle_cancel,
      driver_abort,
    } = seed;
    let timeout = TimeoutState::resolve(
      session.timeout_cfg(),
      auth.tenant_ceiling,
      auth.db_ceiling,
      auth.role_ceiling,
    );
    Self {
      conn,
      auth,
      session,
      repl,
      pid,
      conn_epoch,
      proto_ver,
      cancel,
      registry,
      timeout,
      guc,
      prep,
      portal_stmt: HashMap::default(),
      txn: TransactionStatus::Idle,
      in_pipeline: false,
      skip_until_sync: false,
      replication,
      last_activity: Instant::now(),
      deep_idle,
      idle_park,
      idle_park_delay,
      shutting_down,
      resumed,
      managed_read,
      idle_cancel,
      driver_abort,
      copy_in: None,
      read_buf: Vec::new(),
    }
  }

  /// Builds a managed-read session over an already negotiated connection.
  ///
  /// Hidden: harness seam used by the allocation gate to drive decoded frames
  /// directly, without the idle-park overlay owned by the core driver.
  #[doc(hidden)]
  #[must_use]
  pub fn for_gate(conn: Conn, auth: SessionIdentity, session: S) -> Self {
    Self::new(SessionSeed {
      conn,
      auth,
      session,
      repl: None,
      pid: 1,
      conn_epoch: 0,
      proto_ver: PROTOCOL_VERSION_3 as u32,
      cancel: ActiveCancel {
        secret: CancelSecret::Mac([0; 4]),
        token: AbortSource::new().token(),
      },
      registry: CancelRegistry::new(),
      replication: false,
      deep_idle: Duration::ZERO,
      idle_park: false,
      idle_park_delay: Duration::ZERO,
      shutting_down: Rc::new(Cell::new(false)),
      resumed: false,
      guc: GucState::new(),
      prep: PrepTable::default(),
      managed_read: true,
      idle_cancel: idle_cancel_map(),
      driver_abort: AbortSource::new().token(),
    })
  }

  /// Dispatches one frontend frame whose body excludes the tag and length.
  ///
  /// Hidden: harness seam for drivers that own framing. Returns `true` when
  /// the session must close the connection.
  #[doc(hidden)]
  pub async fn dispatch_frame(&mut self, tag: u8, body: &[u8]) -> Result<bool> {
    Ok(matches!(
      self.handle_frame_bytes(tag, body).await?,
      Control::Close
    ))
  }

  /// Flushes queued backend frames to the transport.
  #[doc(hidden)]
  pub async fn flush(&mut self) -> Result<()> {
    Ok(self.conn.flush().await?)
  }

  /// Sends every notification queued for this session and reports whether any
  /// frame was written.
  fn send_notification_li(&mut self) -> Result<bool> {
    let notification_li = self.session.take_notification_li();
    for item in &notification_li {
      encode::send_be(
        &mut self.conn,
        &BeMessage::NotificationResponse {
          process_id: item.process_id,
          channel: item.channel.as_str(),
          payload: item.payload.as_str(),
        },
      )?;
    }
    Ok(!notification_li.is_empty())
  }

  /// Runs the session until it dehydrates or closes.
  ///
  /// # Errors
  ///
  /// Returns a transport or protocol failure that ends the connection.
  pub async fn run(mut self) -> Result<RunEnd> {
    match self.run_loop().await {
      Ok(LoopEnd::Idle) => self.finish_idle().await,
      Ok(LoopEnd::Closed) => self.finish_closed().await,
      Err(err) => {
        // Any error leaves the loop without running the normal close path;
        // clean up here so no TiKV lock or connection quota leaks.
        self.cleanup_closed().await;
        Err(err)
      }
    }
  }

  /// Drives the message loop and reports how it ended.
  async fn run_loop(&mut self) -> Result<LoopEnd> {
    loop {
      if self.copy_in.is_none()
        && !self.in_pipeline
        && !self.skip_until_sync
        && self.txn == TransactionStatus::Idle
        && self.conn.stream.buffered_in() == 0
        && !self.conn.stream.io().has_buffered_read()
        && self.session.has_listen()
      {
        if self.send_notification_li()? {
          self.conn.flush().await?;
        }
        let abort = self.cancel.token.clone();
        let driver_abort = self.driver_abort.clone();
        let deadline = self.timeout.idle_session_deadline(self.last_activity);
        let waited = {
          let wait = pin!(async {
            select(
              self.conn.wait_readable(),
              select(
                self.session.wait_notification(&abort),
                driver_abort.aborted(),
              ),
            )
            .await
          });
          match deadline {
            Some(deadline) => timeout(deadline.saturating_duration_since(Instant::now()), wait)
              .await
              .ok(),
            None => Some(wait.await),
          }
        };
        match waited {
          None => {
            // An idle listener is still subject to `idle_session_timeout`.
            self.registry.abort(self.pid);
            let diag = timeout::timeout_diag(TimeoutKind::IdleSession);
            let _ = encode::send_diag(&mut self.conn, &diag, Severity::Fatal);
            let _ = self.conn.flush().await;
            return Ok(LoopEnd::Closed);
          }
          Some(Either::Left(res)) => res?,
          Some(Either::Right(Either::Right(()))) => {
            self.registry.abort(self.pid);
          }
          Some(Either::Right(Either::Left(()))) => {
            if self.shutting_down.get() {
              return Ok(LoopEnd::Idle);
            }
            encode::send_error(&mut self.conn, &timeout::cancel_diag())?;
            self.conn.flush().await?;
            return Ok(LoopEnd::Closed);
          }
        }
      }
      if self.idle_park
        && !self.resumed
        && self.txn == TransactionStatus::Idle
        && !self.in_pipeline
        && !self.skip_until_sync
        && self.copy_in.is_none()
        && !self.session.has_listen()
        && self.conn.stream.buffered_in() == 0
        && !self.conn.stream.io().has_buffered_read()
        && self.session.can_dehydrate()
      {
        if self.conn.stream.pending_out() > 0 {
          self.conn.flush().await?;
        }
        if self.conn.stream.pending_out() == 0 && !self.conn.stream.is_poisoned() {
          let idle_deadline = self.timeout.idle_session_deadline(self.last_activity);
          let park_delay = idle_deadline.map_or(self.idle_park_delay, |deadline| {
            self
              .idle_park_delay
              .min(deadline.saturating_duration_since(Instant::now()))
          });
          if park_delay.is_zero() {
            return Ok(LoopEnd::Idle);
          }
          // Keep the hot session for a short grace period: a follow-up query
          // is answered in place instead of paying park/unpark and overlay
          // serialization. A cancel during the wait closes the connection.
          let abort = self.cancel.token.clone();
          let driver_abort = self.driver_abort.clone();
          match select(
            timeout(park_delay, self.conn.wait_readable()),
            select(abort.aborted(), driver_abort.aborted()),
          )
          .await
          {
            Either::Left(Ok(Ok(()))) => {}
            Either::Left(Ok(Err(err))) => return Err(err.into()),
            Either::Left(Err(_)) => {
              // The cancelled readiness poll is retired by the driver on its
              // next tick; let that tick run before the socket is detached.
              sleep(GRACE_SETTLE).await;
              return Ok(LoopEnd::Idle);
            }
            Either::Right(Either::Left(())) | Either::Right(Either::Right(())) => {
              if self.shutting_down.get() || self.driver_abort.is_aborted() {
                // The session sends `FATAL 57P01` itself instead of parking.
                return Ok(LoopEnd::Idle);
              }
              // A cancel on an idle hot session is reported like a cancelled
              // statement and closes the connection.
              encode::send_error(&mut self.conn, &timeout::cancel_diag())?;
              self.conn.flush().await?;
              return Ok(LoopEnd::Closed);
            }
          }
        }
      }

      match self.read_frame().await? {
        ReadOut::Frame(tag) => {
          self.resumed = false;
          self.last_activity = Instant::now();
          let control = self.handle_payload(tag).await?;
          let notified = self.send_notification_li()?;
          if notified || self.conn.stream.buffered_in() == 0 {
            self.conn.flush().await?;
          }
          // Idle-in-transaction time is measured from the end of the response,
          // not from the moment the request arrived.
          self.last_activity = Instant::now();
          if self.read_buf.capacity() > BUF_HIGH_WATER {
            self.read_buf.shrink_to(BUF_LOW_WATER);
          }
          if self.conn.scratch.capacity() > BUF_HIGH_WATER {
            self.conn.scratch.shrink_to(BUF_LOW_WATER);
          }
          match control {
            Control::Continue => {}
            Control::StopBatch => {}
            Control::Close => return Ok(LoopEnd::Closed),
          }
        }
        ReadOut::Eof => return Ok(LoopEnd::Closed),
        ReadOut::Abort => {
          // A blocked read awakened by the shutdown grace token simply closes;
          // the driver already owns the socket lifecycle at that point.
          return Ok(LoopEnd::Closed);
        }
        ReadOut::Deadline(kind) => {
          // The deadline kills the statement before the rollback observes it,
          // so an executor waiting on the token sees the abort too.
          self.registry.abort(self.pid);
          self.rollback().await;
          // A deadline that fires while a partial frame is in flight drops the
          // pending read, which poisons the channel. The diagnostic is then
          // best effort: the connection closes either way.
          let _ = encode::send_diag(
            &mut self.conn,
            &timeout::timeout_diag(kind),
            timeout::timeout_severity(kind),
          );
          let _ = self.conn.flush().await;
          return Ok(LoopEnd::Closed);
        }
      }
    }
  }

  /// Handles one complete frontend frame stored in `self.read_buf`.
  async fn handle_payload(&mut self, tag: u8) -> Result<Control> {
    let payload = take(&mut self.read_buf);
    let outcome = self.handle_frame_bytes(tag, &payload).await;
    self.read_buf = payload;
    outcome
  }

  /// Parses and dispatches one frontend frame without reallocating `read_buf`.
  async fn handle_frame_bytes(&mut self, tag: u8, payload: &[u8]) -> Result<Control> {
    let message = match encode::parse_fe_body(tag, payload, AuthKind::Password) {
      Ok(message) => message,
      Err(err) => {
        let diag = err.diag();
        encode::send_error(&mut self.conn, &diag)?;
        self.skip_until_sync = true;
        return Ok(Control::StopBatch);
      }
    };
    if self.copy_in.is_some() {
      return pinned(|| self.handle_copy_in_frame(message)).await;
    }
    if self.skip_until_sync {
      return match message {
        FeMessage::Sync => self.do_sync().await,
        FeMessage::Terminate => Ok(Control::Close),
        FeMessage::Flush => {
          self.conn.flush().await?;
          Ok(Control::Continue)
        }
        _ => Ok(Control::Continue),
      };
    }
    match message {
      // Only the simple-query and `COPY` arms are boxed: they carry the large
      // executor futures, while the extended-query pipeline must stay
      // allocation-free in steady state.
      FeMessage::Query { query } => pinned(|| self.simple_query(query)).await,
      FeMessage::Parse(parse) => {
        self.in_pipeline = true;
        self
          .do_parse(parse.statement, parse.query, &parse.param_oid_li)
          .await
      }
      FeMessage::Bind(bind) => {
        self.in_pipeline = true;
        self
          .do_bind(
            bind.portal,
            bind.statement,
            &bind.param_format_li,
            &bind.param_li,
            &bind.result_format_li,
          )
          .await
      }
      FeMessage::Describe(describe) => {
        self.in_pipeline = true;
        self.do_describe(describe.target, describe.name).await
      }
      FeMessage::Execute(execute) => {
        self.in_pipeline = true;
        self.do_execute(execute.portal, execute.max_row).await
      }
      FeMessage::Close(close) => {
        self.in_pipeline = true;
        self.do_close(close.target, close.name).await
      }
      FeMessage::Sync => self.do_sync().await,
      FeMessage::Flush => {
        self.conn.flush().await?;
        Ok(Control::Continue)
      }
      FeMessage::Terminate => Ok(Control::Close),
      FeMessage::CopyData(_)
      | FeMessage::CopyDone
      | FeMessage::CopyFail { .. }
      | FeMessage::PasswordMessage(_)
      | FeMessage::SaslInitialResponse(_)
      | FeMessage::SaslResponse(_) => {
        let diag = PgDiag::new(SQLSTATE_PROTOCOL_VIOLATION, "unexpected frontend message");
        encode::send_error(&mut self.conn, &diag)?;
        self.skip_until_sync = true;
        Ok(Control::StopBatch)
      }
    }
  }

  /// Reads the next frame, applying the deadlines and the abort token.
  async fn read_frame(&mut self) -> Result<ReadOut> {
    let abort = self.cancel.token.clone();
    if abort.is_aborted() {
      return Ok(ReadOut::Abort);
    }
    if self.txn == TransactionStatus::Idle {
      let deadline = self.timeout.idle_session_deadline(self.last_activity);
      return match self.read_bounded(deadline, &abort).await? {
        ReadWait::Frame(Some(tag)) => Ok(ReadOut::Frame(tag)),
        ReadWait::Frame(None) => Ok(ReadOut::Eof),
        ReadWait::Deadline => Ok(ReadOut::Deadline(TimeoutKind::IdleSession)),
        ReadWait::Abort => Ok(ReadOut::Abort),
      };
    }
    // Waiting for the next command inside a transaction.
    let (deadline, kind) = match self.timeout.wait_deadline(self.last_activity) {
      Some((deadline, kind)) => (Some(deadline), Some(kind)),
      None => (None, None),
    };
    match self.read_bounded(deadline, &abort).await? {
      ReadWait::Frame(Some(tag)) => Ok(ReadOut::Frame(tag)),
      ReadWait::Frame(None) => Ok(ReadOut::Eof),
      ReadWait::Deadline => Ok(ReadOut::Deadline(
        kind.unwrap_or(TimeoutKind::IdleInTransaction),
      )),
      ReadWait::Abort => Ok(ReadOut::Abort),
    }
  }

  /// Races one frame read against an optional deadline and the abort token.
  async fn read_bounded(
    &mut self,
    deadline: Option<Instant>,
    abort: &AbortToken,
  ) -> Result<ReadWait> {
    let driver_abort = self.driver_abort.clone();
    match deadline {
      Some(deadline) => {
        // A deadline that already passed must not wait for another readiness
        // event before the timeout fires.
        if deadline <= Instant::now() {
          return Ok(ReadWait::Deadline);
        }
        match select(
          self.read_one(),
          select(
            abort.aborted(),
            select(sleep_until(deadline), driver_abort.aborted()),
          ),
        )
        .await
        {
          Either::Left(frame) => frame.map(ReadWait::Frame),
          Either::Right(Either::Left(())) => Ok(ReadWait::Abort),
          Either::Right(Either::Right(Either::Left(()))) => Ok(ReadWait::Deadline),
          Either::Right(Either::Right(Either::Right(()))) => {
            self.registry.abort(self.pid);
            Ok(ReadWait::Abort)
          }
        }
      }
      None => match select(
        self.read_one(),
        select(abort.aborted(), driver_abort.aborted()),
      )
      .await
      {
        Either::Left(frame) => frame.map(ReadWait::Frame),
        Either::Right(Either::Left(())) => Ok(ReadWait::Abort),
        Either::Right(Either::Right(())) => {
          self.registry.abort(self.pid);
          Ok(ReadWait::Abort)
        }
      },
    }
  }

  /// Reads one complete frame through the selected receive path.
  async fn read_one(&mut self) -> Result<Option<u8>> {
    encode::read_payload_into(&mut self.conn, self.managed_read, &mut self.read_buf).await
  }

  /// Rolls back uncommitted work and releases pessimistic locks.
  async fn rollback(&mut self) {
    if let Err(err) = self.session.abort_and_rollback().await {
      log::debug!("anydb_pg_server: rollback failed: {err:?}");
    }
  }

  /// Terminates the session with `FATAL 57P01` when shutdown already began.
  ///
  /// Returns `true` when the control flow must close the connection.
  async fn shutdown_terminate(&mut self) -> Result<bool> {
    if !self.shutting_down.get() && !self.driver_abort.is_aborted() {
      return Ok(false);
    }
    self.rollback().await;
    let diag = PgDiag::new(SQLSTATE_ADMIN_SHUTDOWN, ADMIN_SHUTDOWN_MSG);
    let _ = encode::send_diag(&mut self.conn, &diag, Severity::Fatal);
    let _ = self.conn.flush().await;
    Ok(true)
  }

  /// Marks an active explicit transaction aborted or rolls back an implicit statement.
  async fn mark_failed(&mut self) {
    if let Err(err) = self.session.mark_failed().await {
      log::debug!("anydb_pg_server: mark_failed failed: {err:?}");
    }
  }

  /// Replaces an aborted registration so a later statement starts cleanly.
  fn rearm_cancel(&mut self) {
    self.registry.remove(self.pid);
    self.cancel.token = reregister(
      &self.registry,
      self.pid,
      self.conn_epoch,
      self.proto_ver,
      self.cancel.secret,
    );
  }

  /// Mirrors the executor value of the server-owned GUC into the front end.
  fn sync_guc_from_session(&mut self) {
    self.guc.on_conflict_defer_autoid = !matches!(
      self.session.get_guc(ON_CONFLICT_DEFER_AUTOID).as_deref(),
      Some(GUC_OFF)
    );
  }

  /// Refreshes the transaction state from the executor.
  fn sync_txn(&mut self) {
    let status = self.session.txn_status();
    match status {
      TransactionStatus::Idle => self.timeout.end_txn(),
      TransactionStatus::InTransaction | TransactionStatus::FailedTransaction => {
        self.timeout.begin_txn(Instant::now())
      }
    }
    self.txn = status;
  }

  /// Re-resolves the timeout policy after a GUC change.
  fn refresh_timeout(&mut self) {
    let cfg = self.session.timeout_cfg();
    self.timeout.refresh(
      cfg,
      self.auth.tenant_ceiling,
      self.auth.db_ceiling,
      self.auth.role_ceiling,
    );
  }

  /// Dehydrates the session into an idle connection.
  async fn finish_idle(mut self) -> Result<RunEnd> {
    if self.shutting_down.get() {
      // A session that goes idle after shutdown started is closed with the
      // same `FATAL 57P01` the driver sends to every parked connection.
      let pid = self.pid;
      self.registry.remove(pid);
      let diag = PgDiag::new(SQLSTATE_ADMIN_SHUTDOWN, ADMIN_SHUTDOWN_MSG);
      let _ = encode::send_diag(&mut self.conn, &diag, Severity::Fatal);
      let _ = self.conn.flush().await;
      let _ = self.conn.shutdown().await;
      return Ok(RunEnd::Closed { pid });
    }
    let Self {
      conn,
      auth,
      session,
      repl,
      pid,
      conn_epoch,
      proto_ver,
      cancel,
      timeout,
      replication,
      guc,
      prep,
      deep_idle,
      registry,
      idle_cancel,
      ..
    } = self;
    registry.remove(pid);
    drop(repl);
    let mut guc_delta = session.guc_delta();
    if !guc.on_conflict_defer_autoid {
      guc::push_setting(&mut guc_delta, ON_CONFLICT_DEFER_AUTOID, GUC_OFF);
    }
    drop(session);
    let secret = cancel.secret;
    let peer = conn.peer;
    let Ok(state) = conn.into_idle() else {
      return Ok(RunEnd::Closed { pid });
    };
    let IdleState { io, tls, cfg, pool } = state;
    let idle_since = self.last_activity;
    let now_ms = unix_now_ms();
    let idle_deadline_ms = deadline_ms(
      timeout.idle_session_deadline(idle_since),
      idle_since,
      now_ms,
    );
    let deep_at_ms =
      now_ms.saturating_add(u64::try_from(deep_idle.as_millis()).unwrap_or(u64::MAX));
    let prep = (!prep.is_empty()).then(|| Box::new(prep));
    let source = AbortSource::new();
    let abort = source.token();
    idle_cancel
      .borrow_mut()
      .insert(pid, IdleCancel { source, secret });
    Ok(RunEnd::Idle(Box::new(IdleParkReq {
      id: 0,
      io,
      tls,
      abort,
      session: PgIdleSession {
        pid,
        conn_epoch,
        proto_ver,
        replication,
        secret,
        auth: Rc::new(auth),
        guc: (!guc_delta.setting_li.is_empty()).then(|| Box::new(guc_delta)),
        prep,
        peer,
        cfg,
        pool,
        idle_deadline_ms,
        idle_timeout_ms: timeout.effective.idle_session_ms,
      },
      deep_at_ms,
    })))
  }

  /// Ends a closed session.
  async fn finish_closed(mut self) -> Result<RunEnd> {
    self.cleanup_closed().await;
    Ok(RunEnd::Closed { pid: self.pid })
  }

  /// Releases every resource of a session that is ending for any reason.
  async fn cleanup_closed(&mut self) {
    // A disconnect aborts in-flight work before the rollback can observe it,
    // matching the cancel plane so no executor call keeps running.
    self.registry.abort(self.pid);
    if self.copy_in.is_some() {
      let _ = self.session.copy_in_abort().await;
      self.copy_in = None;
    }
    self.rollback().await;
    self.registry.remove(self.pid);
    let _ = self.conn.shutdown().await;
  }
}

/// Inserts or updates one prepared-statement entry.
///
/// The existing entry is probed before the owned key is built, so a client that
/// re-parses the same name performs no heap work even when the statement text
/// is longer than the inline string capacity.
#[doc(hidden)]
pub fn prep_upsert(prep: &mut PrepTable, stmt: &str, sql: &str, param_oid_li: &[Oid]) {
  match prep.get_mut(stmt) {
    Some(entry) => {
      entry.sql.clear();
      entry.sql.push_str(sql);
      entry.param_oid_li.clear();
      entry.param_oid_li.extend_from_slice(param_oid_li);
    }
    None => {
      prep.insert(
        LocalHipStr::from(stmt),
        PrepEntry {
          sql: sql.to_owned(),
          param_oid_li: param_oid_li.to_vec(),
        },
      );
    }
  }
}

/// Sends a row description or `NoData` for one described object.
fn send_field_list(conn: &mut Conn, field_li: &[FieldDescription<'_>]) -> Result<Control> {
  if field_li.is_empty() {
    encode::send_no_data(conn)?;
  } else {
    encode::send_row_description(conn, field_li)?;
  }
  Ok(Control::Continue)
}

/// Extracts the setting name from a `SHOW name` statement.
///
/// Returns `None` for other statements and for `SHOW ALL`, which returns a
/// two-column row set that the executor still describes itself.
#[must_use]
pub fn show_setting_key(sql: &str) -> Option<String> {
  let text = strip_sql_comments(sql);
  let text = text.trim().trim_end_matches(';').trim();
  let mut word_iter = text.split_whitespace();
  if !word_iter.next()?.eq_ignore_ascii_case("show") {
    return None;
  }
  let setting: Vec<&str> = word_iter.collect();
  if setting.is_empty() || (setting.len() == 1 && setting[0].eq_ignore_ascii_case("all")) {
    return None;
  }
  // PostgreSQL canonicalizes these multi-word names in its column header.
  let joined = setting.join(" ").to_ascii_lowercase();
  Some(match joined.as_str() {
    "time zone" => String::from("timezone"),
    "transaction isolation level" => String::from("transaction_isolation"),
    _ => joined,
  })
}

/// Removes SQL line and block comments before a cheap word scan.
fn strip_sql_comments(sql: &str) -> String {
  let raw = sql.as_bytes();
  let mut out = String::with_capacity(sql.len());
  let mut pos = 0;
  while pos < raw.len() {
    if raw[pos] == b'-' && raw.get(pos + 1) == Some(&b'-') {
      while pos < raw.len() && raw[pos] != b'\n' {
        pos += 1;
      }
    } else if raw[pos] == b'/' && raw.get(pos + 1) == Some(&b'*') {
      pos += 2;
      while pos + 1 < raw.len() && !(raw[pos] == b'*' && raw[pos + 1] == b'/') {
        pos += 1;
      }
      pos = (pos + 2).min(raw.len());
    } else {
      out.push(raw[pos] as char);
      pos += 1;
    }
  }
  out
}

/// Sends the single text column a `SHOW` statement returns.
fn send_show_description(conn: &mut Conn, name: &str) -> Result<Control> {
  let field = FieldDescription::new(name, SqlType::Text, FormatCode::Text);
  encode::send_row_description(conn, slice::from_ref(&field))?;
  Ok(Control::Continue)
}

/// Returns true if `sql` contains `;` outside single- or double-quoted strings.
fn has_unquoted_semicolon(sql: &str) -> bool {
  let mut quote = 0_u8;
  let raw = sql.as_bytes();
  let mut idx = 0;
  while idx < raw.len() {
    let ch = raw[idx];
    if quote != 0 {
      if ch == quote {
        if raw.get(idx + 1) == Some(&quote) {
          idx += 2;
          continue;
        }
        quote = 0;
      }
    } else if ch == b'\'' || ch == b'"' {
      quote = ch;
    } else if ch == b';' {
      return true;
    }
    idx += 1;
  }
  false
}

//! Active PostgreSQL session state machine.
//!
//! One session owns its socket, its executor handle and its replication handler.
//! It processes simple and extended query messages, routes replication commands
//! per frame, enforces the five session timeout through [`timeout::race`], and
//! dehydrates itself as soon as it reaches `ReadyForQuery('I')` with empty
//! buffers.

use core::{future::Future, mem::take, pin::Pin, slice, time::Duration};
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
  cancel::{CancelSecret, IdleCancel, IdleCancelMap, idle_cancel_map},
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

/// `FATAL` message sent to every backend during administrator shutdown.
const ADMIN_SHUTDOWN_MSG: &str = "terminating connection due to administrator command";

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
  /// Open `COPY FROM STDIN`; `true` when started by the extended protocol.
  copy_in: Option<bool>,
  /// Reusable scratch buffer holding the current inbound frame payload.
  read_buf: Vec<u8>,
}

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
        match pinned(|| {
          select(
            self.conn.wait_readable(),
            self.session.wait_notification(&abort),
          )
        })
        .await
        {
          Either::Left(res) => res?,
          Either::Right(()) => {
            if abort.is_aborted() {
              if self.shutting_down.get() {
                return self.finish_idle().await;
              }
              encode::send_error(&mut self.conn, &timeout::cancel_diag())?;
              self.conn.flush().await?;
              return self.finish_closed().await;
            }
            // A delivered notification wakes the loop; the next iteration
            // drains it and re-arms the event-driven waiter.
          }
        }
      }
      if self.idle_park
        && !self.resumed
        && self.txn == TransactionStatus::Idle
        && !self.in_pipeline
        && !self.skip_until_sync
        && self.conn.stream.buffered_in() == 0
        && !self.conn.stream.io().has_buffered_read()
        && self.session.can_dehydrate()
      {
        if self.conn.stream.pending_out() > 0 {
          self.conn.flush().await?;
        }
        if self.conn.stream.pending_out() == 0 && !self.conn.stream.is_poisoned() {
          if self.idle_park_delay.is_zero() {
            return self.finish_idle().await;
          }
          // Keep the hot session for a short grace period: a follow-up query
          // is answered in place instead of paying park/unpark and overlay
          // serialization. A cancel during the wait closes the connection.
          let abort = self.cancel.token.clone();
          match pinned(|| {
            select(
              timeout(self.idle_park_delay, self.conn.wait_readable()),
              abort.aborted(),
            )
          })
          .await
          {
            Either::Left(Ok(Ok(()))) => {}
            Either::Left(Ok(Err(err))) => return Err(err.into()),
            Either::Left(Err(_)) => {
              // The cancelled readiness poll is retired by the driver on its
              // next tick; let that tick run before the socket is detached.
              sleep(GRACE_SETTLE).await;
              return self.finish_idle().await;
            }
            Either::Right(()) => {
              if self.shutting_down.get() {
                // The session sends `FATAL 57P01` itself instead of parking.
                return self.finish_idle().await;
              }
              // A cancel on an idle hot session is reported like a cancelled
              // statement and closes the connection.
              encode::send_error(&mut self.conn, &timeout::cancel_diag())?;
              self.conn.flush().await?;
              return self.finish_closed().await;
            }
          }
        }
      }

      match pinned(|| self.read_frame()).await? {
        ReadOut::Frame(tag) => {
          self.resumed = false;
          self.last_activity = Instant::now();
          let control = pinned(|| self.handle_payload(tag)).await?;
          let notified = self.send_notification_li()?;
          if notified || self.conn.stream.buffered_in() == 0 {
            self.conn.flush().await?;
          }
          // Idle-in-transaction time is measured from the end of the response,
          // not from the moment the request arrived.
          self.last_activity = Instant::now();
          match control {
            Control::Continue => {}
            Control::StopBatch => {}
            Control::Close => return self.finish_closed().await,
          }
        }
        ReadOut::Eof => return self.finish_closed().await,
        ReadOut::Abort => {
          // `finish_closed` aborts the cancel registry and rolls back any open
          // transaction cleanly in one pass.
          return self.finish_closed().await;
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
          return self.finish_closed().await;
        }
      }
    }
  }

  /// Handles one complete frontend frame stored in `self.read_buf`.
  async fn handle_payload(&mut self, tag: u8) -> Result<Control> {
    let payload = take(&mut self.read_buf);
    let outcome = pinned(|| self.handle_frame_bytes(tag, &payload)).await;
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

  /// Handles one frontend frame of an open `COPY FROM STDIN` stream.
  async fn handle_copy_in_frame(&mut self, message: FeMessage<'_>) -> Result<Control> {
    let extended = self.copy_in.unwrap_or(false);
    match message {
      FeMessage::CopyData(data) => {
        let budget = self.timeout.statement_budget(Instant::now());
        let abort = self.cancel.token.clone();
        match self.session.copy_in_data(data, budget, &abort).await {
          Ok(()) => Ok(Control::Continue),
          Err(diag) => self.copy_in_failed(diag, extended).await,
        }
      }
      FeMessage::CopyDone => {
        let budget = self.timeout.statement_budget(Instant::now());
        let abort = self.cancel.token.clone();
        let raced =
          timeout::race(self.session.copy_in_finish(budget, &abort), budget, &abort).await;
        match raced {
          timeout::Race::Done(Ok(row_cnt)) => {
            self.copy_in = None;
            let tag = format!("COPY {row_cnt}");
            encode::send_command(&mut self.conn, &tag)?;
            self.refresh_timeout();
            self.sync_txn();
            if extended {
              Ok(Control::Continue)
            } else {
              encode::send_ready(&mut self.conn, self.txn)?;
              Ok(Control::StopBatch)
            }
          }
          timeout::Race::Done(Err(diag)) => self.copy_in_failed(diag, extended).await,
          timeout::Race::Abort => {
            self.copy_in = None;
            self.mark_failed().await;
            self.rearm_cancel();
            encode::send_error(&mut self.conn, &timeout::cancel_diag())?;
            self.sync_txn();
            self.finish_copy_in_error(extended)
          }
          timeout::Race::Timeout(kind) => {
            self.copy_in = None;
            self.registry.abort(self.pid);
            if kind.is_fatal() {
              self.rollback().await;
            } else {
              self.mark_failed().await;
            }
            let diag = timeout::timeout_diag(kind);
            encode::send_diag(&mut self.conn, &diag, timeout::timeout_severity(kind))?;
            if kind.is_fatal() {
              return Ok(Control::Close);
            }
            self.rearm_cancel();
            self.sync_txn();
            self.finish_copy_in_error(extended)
          }
        }
      }
      FeMessage::CopyFail { message } => {
        let _ = self.session.copy_in_abort().await;
        self.copy_in = None;
        self.mark_failed().await;
        let diag = PgDiag::new(
          SQLSTATE_QUERY_CANCELED,
          format!("COPY from stdin failed: {message}"),
        );
        encode::send_error(&mut self.conn, &diag)?;
        self.sync_txn();
        self.finish_copy_in_error(extended)
      }
      FeMessage::Terminate => Ok(Control::Close),
      _ => {
        let diag = PgDiag::new(
          SQLSTATE_PROTOCOL_VIOLATION,
          "unexpected frontend message during COPY FROM STDIN",
        );
        let _ = self.session.copy_in_abort().await;
        self.copy_in = None;
        self.skip_until_sync = true;
        encode::send_error(&mut self.conn, &diag)?;
        self.sync_txn();
        Ok(Control::Continue)
      }
    }
  }

  /// Reports one `COPY FROM STDIN` failure and restores the protocol state.
  async fn copy_in_failed(&mut self, diag: Box<PgDiag>, extended: bool) -> Result<Control> {
    self.copy_in = None;
    if self.txn == TransactionStatus::InTransaction {
      self.mark_failed().await;
    }
    encode::send_error(&mut self.conn, &diag)?;
    self.sync_txn();
    self.finish_copy_in_error(extended)
  }

  /// Emits `ReadyForQuery` for a simple query or waits for `Sync` otherwise.
  fn finish_copy_in_error(&mut self, extended: bool) -> Result<Control> {
    if extended {
      self.skip_until_sync = true;
      Ok(Control::Continue)
    } else {
      encode::send_ready(&mut self.conn, self.txn)?;
      Ok(Control::StopBatch)
    }
  }

  /// Executes one `SimpleQuery` message.
  async fn simple_query(&mut self, sql: &str) -> Result<Control> {
    self.in_pipeline = false;
    let trimmed = sql.trim().trim_end_matches(';').trim();
    if self.replication && R::is_repl_cmd(trimmed) && !has_unquoted_semicolon(trimmed) {
      let control = self.repl_query(trimmed).await?;
      if matches!(control, Control::Close) {
        return Ok(Control::Close);
      }
      self.sync_txn();
      encode::send_ready(&mut self.conn, self.txn)?;
      return Ok(Control::StopBatch);
    }
    let frag_li = match query::split_simple(sql) {
      Ok(frag_li) => frag_li,
      Err(diag) => {
        encode::send_error(&mut self.conn, &diag)?;
        self.sync_txn();
        encode::send_ready(&mut self.conn, self.txn)?;
        return Ok(Control::StopBatch);
      }
    };
    if frag_li.is_empty() {
      encode::send_be(&mut self.conn, &BeMessage::EmptyQueryResponse)?;
    } else {
      for frag in frag_li {
        match pinned(|| self.run_fragment(frag.text, frag.char_base)).await? {
          Control::Continue => {}
          Control::StopBatch => break,
          Control::Close => return Ok(Control::Close),
        }
      }
    }
    if self.copy_in.is_some() {
      return Ok(Control::StopBatch);
    }
    self.sync_txn();
    encode::send_ready(&mut self.conn, self.txn)?;
    Ok(Control::StopBatch)
  }

  /// Runs one fragment of a simple query.
  async fn run_fragment(&mut self, sql: &str, char_base: u32) -> Result<Control> {
    // A failed transaction must reach the executor so it answers `25P02`
    // instead of the front end silently applying a server-owned GUC.
    if self.txn != TransactionStatus::FailedTransaction
      && let Some(cmd) = guc::detect_guc_cmd(sql)
    {
      return pinned(|| self.apply_guc(cmd)).await;
    }
    if let Some(_snapshot) = query::set_transaction_snapshot(sql)
      && self.txn == TransactionStatus::Idle
    {
      let diag = PgDiag::new(
        SQLSTATE_ACTIVE_SQL_TXN,
        "SET TRANSACTION SNAPSHOT can only be used in a transaction block",
      )
      .with_hint("Start a transaction block with BEGIN first.");
      encode::send_error(&mut self.conn, &diag)?;
      self.sync_txn();
      return Ok(Control::StopBatch);
    }
    if self.replication && R::is_repl_cmd(sql) {
      return pinned(|| self.repl_query(sql)).await;
    }
    pinned(|| self.run_statement(sql, char_base)).await
  }

  /// Runs one SQL statement through the executor.
  async fn run_statement(&mut self, sql: &str, char_base: u32) -> Result<Control> {
    let budget = self.timeout.statement_budget(Instant::now());
    let abort = self.cancel.token.clone();
    let raced = pinned(|| {
      timeout::race(
        self.session.execute_simple(sql, budget, &abort),
        budget,
        &abort,
      )
    })
    .await;
    match raced {
      timeout::Race::Done(Ok(out_li)) => {
        let mut copy_tag = None;
        for out in &out_li {
          encode::send_output(&mut self.conn, out)?;
          match out {
            ExecOutput::CopyIn { .. } => {
              self.copy_in = Some(false);
              self.refresh_timeout();
              self.sync_txn();
              return Ok(Control::StopBatch);
            }
            ExecOutput::CopyOut(start) => copy_tag = Some(start.cmd_tag.to_string()),
            ExecOutput::RowSet(_) | ExecOutput::Command { .. } => {}
          }
        }
        drop(out_li);
        if let Some(tag) = copy_tag {
          let control = self.stream_copy_out(&tag, budget, &abort).await?;
          self.refresh_timeout();
          self.sync_txn();
          return Ok(control);
        }
        self.refresh_timeout();
        self.sync_txn();
        Ok(Control::Continue)
      }
      timeout::Race::Done(Err(diag)) => {
        encode::send_error(&mut self.conn, &query::offset_diag(*diag, char_base))?;
        self.sync_txn();
        Ok(Control::StopBatch)
      }
      timeout::Race::Abort => {
        self.mark_failed().await;
        self.rearm_cancel();
        encode::send_error(&mut self.conn, &timeout::cancel_diag())?;
        self.sync_txn();
        Ok(Control::StopBatch)
      }
      timeout::Race::Timeout(kind) => {
        self.registry.abort(self.pid);
        if kind.is_fatal() {
          self.rollback().await;
        } else {
          self.mark_failed().await;
        }
        encode::send_diag(
          &mut self.conn,
          &timeout::timeout_diag(kind),
          timeout::timeout_severity(kind),
        )?;
        if kind.is_fatal() {
          return Ok(Control::Close);
        }
        self.rearm_cancel();
        self.sync_txn();
        Ok(Control::StopBatch)
      }
    }
  }

  /// Streams the active `COPY TO STDOUT` chunks and emits its terminator.
  async fn stream_copy_out(
    &mut self,
    tag: &str,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<Control> {
    loop {
      match timeout::race(self.session.next_copy_out(budget, abort), budget, abort).await {
        timeout::Race::Done(Ok(Some(chunk))) => {
          encode::send_be(&mut self.conn, &BeMessage::CopyData(&chunk))?;
        }
        timeout::Race::Done(Ok(None)) => {
          encode::send_copy_out_end(&mut self.conn, tag)?;
          return Ok(Control::Continue);
        }
        timeout::Race::Done(Err(diag)) => {
          encode::send_error(&mut self.conn, &diag)?;
          self.sync_txn();
          return Ok(Control::StopBatch);
        }
        timeout::Race::Abort => {
          self.mark_failed().await;
          self.rearm_cancel();
          encode::send_error(&mut self.conn, &timeout::cancel_diag())?;
          self.sync_txn();
          return Ok(Control::StopBatch);
        }
        timeout::Race::Timeout(kind) => {
          self.registry.abort(self.pid);
          if kind.is_fatal() {
            self.rollback().await;
          } else {
            self.mark_failed().await;
          }
          encode::send_diag(
            &mut self.conn,
            &timeout::timeout_diag(kind),
            timeout::timeout_severity(kind),
          )?;
          if kind.is_fatal() {
            return Ok(Control::Close);
          }
          self.rearm_cancel();
          self.sync_txn();
          return Ok(Control::StopBatch);
        }
      }
    }
  }

  /// Applies a server-owned GUC command.
  async fn apply_guc(&mut self, cmd: GucCmd) -> Result<Control> {
    match cmd {
      GucCmd::Show => self.send_show_guc()?,
      GucCmd::Set(value) => {
        let text = if value { GUC_ON } else { GUC_OFF };
        if let Err(diag) = self.session.set_guc(ON_CONFLICT_DEFER_AUTOID, text).await {
          encode::send_error(&mut self.conn, &diag)?;
          return Ok(Control::StopBatch);
        }
        self.guc.apply(cmd);
        self.refresh_timeout();
        encode::send_command(&mut self.conn, cmd.tag())?;
      }
      GucCmd::Reset => {
        if let Err(diag) = self.session.set_guc(ON_CONFLICT_DEFER_AUTOID, GUC_ON).await {
          encode::send_error(&mut self.conn, &diag)?;
          return Ok(Control::StopBatch);
        }
        self.guc.apply(cmd);
        self.refresh_timeout();
        encode::send_command(&mut self.conn, cmd.tag())?;
      }
    }
    Ok(Control::Continue)
  }

  /// Replies to `SHOW anydb.on_conflict_defer_autoid`.
  fn send_show_guc(&mut self) -> Result<()> {
    let field = FieldDescription::new(ON_CONFLICT_DEFER_AUTOID, SqlType::Text, FormatCode::Text);
    encode::send_row_description(&mut self.conn, slice::from_ref(&field))?;
    let value = self.guc.defer_autoid_text();
    let field_li = [Some(value.as_bytes())];
    let row: DataRowFieldList<'_> = Cow::Borrowed(&field_li);
    encode::send_row_list(&mut self.conn, slice::from_ref(&row))?;
    encode::send_command(&mut self.conn, GucCmd::Show.tag())
  }

  /// Handles `Parse`.
  async fn do_parse(&mut self, stmt: &str, sql: &str, param_oid_li: &[Oid]) -> Result<Control> {
    if self.skip_until_sync {
      return Ok(Control::Continue);
    }
    let budget = self.timeout.statement_budget(Instant::now());
    let abort = self.cancel.token.clone();
    match self
      .session
      .parse(stmt, sql, param_oid_li, budget, &abort)
      .await
    {
      Ok(()) => {
        prep_upsert(&mut self.prep, stmt, sql, param_oid_li);
        encode::send_be(&mut self.conn, &BeMessage::ParseComplete)?;
        Ok(Control::Continue)
      }
      Err(diag) => self.pipeline_error(diag),
    }
  }

  /// Handles `Bind`.
  async fn do_bind(
    &mut self,
    portal: &str,
    stmt: &str,
    param_format_li: &[FormatCode],
    param_li: &[Option<&[u8]>],
    result_format_li: &[FormatCode],
  ) -> Result<Control> {
    if self.skip_until_sync {
      return Ok(Control::Continue);
    }
    let req = BindReq {
      portal,
      stmt,
      param_format_li,
      param_val_li: param_li,
      result_format_li,
    };
    match self.session.bind(req).await {
      Ok(()) => {
        self
          .portal_stmt
          .insert(LocalHipStr::from(portal), LocalHipStr::from(stmt));
        encode::send_be(&mut self.conn, &BeMessage::BindComplete)?;
        Ok(Control::Continue)
      }
      Err(diag) => self.pipeline_error(diag),
    }
  }

  /// Handles `Describe`.
  async fn do_describe(&mut self, target: StatementOrPortal, name: &str) -> Result<Control> {
    if self.skip_until_sync {
      return Ok(Control::Continue);
    }
    match target {
      StatementOrPortal::Statement => match self.session.describe_stmt(name).await {
        Ok(desc) => {
          let field_li = desc.field_li;
          let show_key = if field_li.is_empty() {
            self.show_key_for(name, false)
          } else {
            None
          };
          encode::send_be(
            &mut self.conn,
            &BeMessage::ParameterDescription(Cow::Borrowed(&desc.param_oid_li)),
          )?;
          if let Some(key) = show_key {
            send_show_description(&mut self.conn, &key)
          } else {
            send_field_list(&mut self.conn, &field_li)
          }
        }
        Err(diag) => self.pipeline_error(diag),
      },
      StatementOrPortal::Portal => match self.session.describe_portal(name).await {
        Ok(field_li) => {
          let show_key = if field_li.is_empty() {
            self.show_key_for(name, true)
          } else {
            None
          };
          if let Some(key) = show_key {
            send_show_description(&mut self.conn, &key)
          } else {
            send_field_list(&mut self.conn, &field_li)
          }
        }
        Err(diag) => self.pipeline_error(diag),
      },
    }
  }

  /// Returns the setting name when `name` refers to a `SHOW` statement.
  ///
  /// Utility statements are not planned by the executor, so the embedded
  /// session cannot describe them at `Parse` time. The wire front end supplies
  /// the single text column PostgreSQL promises for `SHOW`, keeping the
  /// extended-query flow valid for drivers that bind before describing.
  fn show_key_for(&self, name: &str, portal: bool) -> Option<String> {
    let key = LocalHipStr::from(name);
    let stmt = if portal {
      self.portal_stmt.get(&key)?
    } else {
      &key
    };
    let entry = self.prep.get(stmt)?;
    show_setting_key(&entry.sql)
  }

  /// Handles `Execute`.
  async fn do_execute(&mut self, portal: &str, max_row: u32) -> Result<Control> {
    if self.skip_until_sync {
      return Ok(Control::Continue);
    }
    let budget = self.timeout.statement_budget(Instant::now());
    let abort = self.cancel.token.clone();
    let raced = timeout::race(
      self.session.execute_portal(portal, max_row, budget, &abort),
      budget,
      &abort,
    )
    .await;
    match raced {
      timeout::Race::Done(Ok(out)) => {
        encode::send_extended_output(&mut self.conn, &out)?;
        let copy_tag = match &out {
          ExecOutput::CopyIn { .. } => {
            self.copy_in = Some(true);
            None
          }
          ExecOutput::CopyOut(start) => Some(start.cmd_tag.to_string()),
          ExecOutput::RowSet(_) | ExecOutput::Command { .. } => None,
        };
        drop(out);
        if let Some(tag) = copy_tag {
          let control = self.stream_copy_out(&tag, budget, &abort).await?;
          self.sync_guc_from_session();
          self.refresh_timeout();
          self.sync_txn();
          return Ok(control);
        }
        // An extended-protocol `SET` bypasses `apply_guc`, so mirror the
        // executor value into the front-end state used by `SHOW`.
        self.sync_guc_from_session();
        self.refresh_timeout();
        self.sync_txn();
        Ok(Control::Continue)
      }
      timeout::Race::Done(Err(diag)) => self.pipeline_error(diag),
      timeout::Race::Abort => {
        self.mark_failed().await;
        self.rearm_cancel();
        encode::send_error(&mut self.conn, &timeout::cancel_diag())?;
        self.skip_until_sync = true;
        self.sync_txn();
        Ok(Control::Continue)
      }
      timeout::Race::Timeout(kind) => {
        self.registry.abort(self.pid);
        if kind.is_fatal() {
          self.rollback().await;
        } else {
          self.mark_failed().await;
        }
        encode::send_diag(
          &mut self.conn,
          &timeout::timeout_diag(kind),
          timeout::timeout_severity(kind),
        )?;
        if kind.is_fatal() {
          return Ok(Control::Close);
        }
        self.rearm_cancel();
        self.skip_until_sync = true;
        self.sync_txn();
        Ok(Control::Continue)
      }
    }
  }

  /// Handles `Close`.
  async fn do_close(&mut self, target: StatementOrPortal, name: &str) -> Result<Control> {
    if self.skip_until_sync {
      return Ok(Control::Continue);
    }
    let result = match target {
      StatementOrPortal::Statement => {
        self.prep.remove(name);
        self.session.close_stmt(name).await
      }
      StatementOrPortal::Portal => {
        self.portal_stmt.remove(&LocalHipStr::from(name));
        self.session.close_portal(name).await
      }
    };
    match result {
      Ok(()) => {
        encode::send_be(&mut self.conn, &BeMessage::CloseComplete)?;
        Ok(Control::Continue)
      }
      Err(diag) => self.pipeline_error(diag),
    }
  }

  /// Handles `Sync`.
  async fn do_sync(&mut self) -> Result<Control> {
    self.skip_until_sync = false;
    self.in_pipeline = false;
    self.sync_txn();
    if self.txn == TransactionStatus::Idle {
      // Named portals end with their transaction, so the binding hints go too.
      self.portal_stmt.clear();
    }
    encode::send_ready(&mut self.conn, self.txn)?;
    Ok(Control::StopBatch)
  }

  /// Reports an extended-protocol failure and skips until `Sync`.
  fn pipeline_error(&mut self, diag: Box<PgDiag>) -> Result<Control> {
    encode::send_error(&mut self.conn, &diag)?;
    self.skip_until_sync = true;
    self.sync_txn();
    Ok(Control::Continue)
  }

  /// Runs one replication command.
  async fn repl_query(&mut self, sql: &str) -> Result<Control> {
    let Some(mut repl) = self.repl.take() else {
      let diag = PgDiag::new(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "replication handler is not available",
      );
      encode::send_error(&mut self.conn, &diag)?;
      return Ok(Control::StopBatch);
    };
    let budget = self.timeout.statement_budget(Instant::now());
    let abort = self.cancel.token.clone();
    let raced = timeout::race(
      repl.handle_command(&self.auth, sql, budget, &abort),
      budget,
      &abort,
    )
    .await;
    let control = match raced {
      timeout::Race::Done(Ok(outcome)) => self.repl_outcome(outcome, &abort).await?,
      timeout::Race::Done(Err(diag)) => {
        encode::send_error(&mut self.conn, &diag)?;
        Control::StopBatch
      }
      timeout::Race::Abort => {
        let _ = self.session.abort_and_rollback().await;
        self.rearm_cancel();
        encode::send_error(&mut self.conn, &timeout::cancel_diag())?;
        Control::StopBatch
      }
      timeout::Race::Timeout(kind) => {
        self.registry.abort(self.pid);
        let _ = self.session.abort_and_rollback().await;
        encode::send_diag(
          &mut self.conn,
          &timeout::timeout_diag(kind),
          timeout::timeout_severity(kind),
        )?;
        if kind.is_fatal() {
          Control::Close
        } else {
          self.rearm_cancel();
          Control::StopBatch
        }
      }
    };
    self.repl = Some(repl);
    Ok(control)
  }

  /// Encodes one replication command result.
  async fn repl_outcome<'s>(
    &mut self,
    outcome: ReplOutcome<'s, R::Stream>,
    abort: &AbortToken,
  ) -> Result<Control> {
    match outcome {
      ReplOutcome::Done { tag } => {
        encode::send_command(&mut self.conn, tag)?;
        Ok(Control::Continue)
      }
      ReplOutcome::RowSet {
        col_li,
        row_li,
        tag,
      } => {
        encode::send_row_description(&mut self.conn, &col_li)?;
        encode::send_row_list(&mut self.conn, &row_li)?;
        encode::send_command(&mut self.conn, tag)?;
        Ok(Control::Continue)
      }
      ReplOutcome::Stream(mut stream) => self.stream_loop(&mut stream, abort).await,
    }
  }

  /// Drains one `CopyBoth` replication stream while reading subscriber feedback.
  ///
  /// Outbound frames are flushed before the loop waits for more input, so a
  /// subscriber receives `CopyBothResponse` and small `CopyData` frames without
  /// waiting for the 64 KiB batch threshold.
  ///
  /// The inbound path uses the same managed receive style as the command loop;
  /// mixing the pooled and managed read styles would leave the readiness cache
  /// and the driver window out of step. A frame that is already partially
  /// buffered is drained before the outbound stream is polled again, so a
  /// cancelled read can only have been parked in the readiness wait, never in
  /// the middle of a transfer that `TransferGuard` would poison.
  async fn stream_loop(&mut self, stream: &mut R::Stream, abort: &AbortToken) -> Result<Control> {
    loop {
      // Flushing before either branch keeps `CopyBothResponse` and every small
      // `CopyData` below the 64 KiB batch threshold from waiting on the next
      // client frame, including while subscriber feedback is already buffered.
      if self.conn.stream.pending_out() > 0 {
        self.conn.flush().await?;
      }
      if self.conn.stream.buffered_in() > 0 || self.conn.stream.io().has_buffered_read() {
        let inbound = self.read_inbound().await?;
        if let Some(control) = self.handle_repl_inbound(inbound, stream, abort).await? {
          return Ok(control);
        }
        continue;
      }
      // Only the pure readiness wait runs inside `select`. Once `wait_readable`
      // signals (or bytes are already buffered), `read_inbound_ready` reads the
      // complete frame unconditionally outside `select`, so `TransferGuard` can
      // never be dropped mid-transfer.
      match select(self.conn.wait_readable(), stream.next_frame(abort)).await {
        Either::Left(res) => {
          res?;
          let inbound = self.read_inbound_ready().await?;
          if let Some(control) = self.handle_repl_inbound(inbound, stream, abort).await? {
            return Ok(control);
          }
        }
        Either::Right(Ok(Some(frame))) => {
          if self.send_repl_frame(frame)? {
            self.finish_copy(stream, abort).await?;
            return Ok(Control::Continue);
          }
        }
        Either::Right(Ok(None)) => {
          self.finish_copy(stream, abort).await?;
          return Ok(Control::Continue);
        }
        Either::Right(Err(diag)) => {
          encode::send_error(&mut self.conn, &diag)?;
          let _ = stream.finish(abort).await;
          return Ok(Control::StopBatch);
        }
      }
    }
  }

  /// Applies one inbound frontend frame of a replication stream.
  ///
  /// Returns `Some(control)` when the copy session ends; `None` continues.
  async fn handle_repl_inbound(
    &mut self,
    inbound: Option<(u8, Vec<u8>)>,
    stream: &mut R::Stream,
    abort: &AbortToken,
  ) -> Result<Option<Control>> {
    match inbound {
      Some((b'd', body)) => {
        if let Err(diag) = stream.on_standby_status(&body, abort).await {
          encode::send_error(&mut self.conn, &diag)?;
          let _ = stream.finish(abort).await;
          return Ok(Some(Control::StopBatch));
        }
      }
      Some((b'X', _)) => {
        let _ = stream.finish(abort).await;
        return Ok(Some(Control::Close));
      }
      Some((b'c' | b'f', _)) => {
        self.finish_copy(stream, abort).await?;
        return Ok(Some(Control::Continue));
      }
      Some(_) => {}
      None => {
        let _ = stream.finish(abort).await;
        return Ok(Some(Control::Close));
      }
    }
    Ok(None)
  }

  /// Reads one complete frontend frame of the replication stream.
  async fn read_inbound(&mut self) -> Result<Option<(u8, Vec<u8>)>> {
    encode::read_payload(&mut self.conn, self.managed_read).await
  }

  /// Completes reading one inbound replication frame after readiness was observed.
  async fn read_inbound_ready(&mut self) -> Result<Option<(u8, Vec<u8>)>> {
    encode::read_payload_ready(&mut self.conn, self.managed_read).await
  }

  /// Ends the copy session with `CopyDone` and the `COPY 0` tag.
  async fn finish_copy(&mut self, stream: &mut R::Stream, abort: &AbortToken) -> Result<()> {
    let _ = stream.finish(abort).await;
    encode::send_be(&mut self.conn, &BeMessage::CopyDone)?;
    encode::send_command(&mut self.conn, "COPY 0")?;
    Ok(())
  }

  /// Encodes one outbound replication frame; `true` means the stream is done.
  fn send_repl_frame(&mut self, frame: ReplFrame<'_>) -> Result<bool> {
    match frame {
      ReplFrame::CopyBothStart => {
        encode::send_be(
          &mut self.conn,
          &BeMessage::CopyBothResponse(CopyResponse {
            binary: false,
            column_format_li: Cow::Owned(Vec::new()),
          }),
        )?;
        Ok(false)
      }
      ReplFrame::CopyData(data) => {
        encode::send_be(&mut self.conn, &BeMessage::CopyData(data))?;
        Ok(false)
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
    match deadline {
      Some(deadline) => {
        match select(
          self.read_one(),
          select(abort.aborted(), sleep_until(deadline)),
        )
        .await
        {
          Either::Left(frame) => frame.map(ReadWait::Frame),
          Either::Right(Either::Left(())) => Ok(ReadWait::Abort),
          Either::Right(Either::Right(())) => Ok(ReadWait::Deadline),
        }
      }
      None => match select(self.read_one(), abort.aborted()).await {
        Either::Left(frame) => frame.map(ReadWait::Frame),
        Either::Right(()) => Ok(ReadWait::Abort),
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

  /// Marks an active explicit transaction aborted or rolls back an implicit statement.
  async fn mark_failed(&mut self) {
    if let Err(err) = self.session.mark_failed().await {
      log::debug!("anydb_pg_server: mark_failed failed: {err:?}");
    }
  }

  /// Replaces an aborted registration so a later statement starts cleanly.
  fn rearm_cancel(&mut self) {
    self.registry.remove(self.pid);
    let token = match self.cancel.secret {
      CancelSecret::Mac(secret) => self.registry.register(self.pid, &secret),
      CancelSecret::Derived(_) => {
        self
          .registry
          .register_derived(self.pid, self.conn_epoch, self.proto_ver)
          .1
      }
    };
    self.cancel.token = token;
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
    let idle_since = Instant::now();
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
        auth: Box::new(auth),
        guc: (!guc_delta.setting_li.is_empty()).then(|| Box::new(guc_delta)),
        prep,
        peer,
        cfg,
        pool,
        idle_deadline_ms,
      },
      deep_at_ms,
    })))
  }

  /// Ends a closed session.
  async fn finish_closed(mut self) -> Result<RunEnd> {
    // A disconnect aborts in-flight work before the rollback can observe it,
    // matching the cancel plane so no executor call keeps running.
    self.registry.abort(self.pid);
    self.rollback().await;
    self.registry.remove(self.pid);
    let _ = self.conn.shutdown().await;
    Ok(RunEnd::Closed { pid: self.pid })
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
fn show_setting_key(sql: &str) -> Option<String> {
  let text = sql.trim().trim_end_matches(';').trim_end();
  let bytes = text.as_bytes();
  if bytes.len() < 5 || !bytes.get(..4)?.eq_ignore_ascii_case(b"show") {
    return None;
  }
  if !bytes.get(4)?.is_ascii_whitespace() {
    return None;
  }
  let rest = text.get(4..)?.trim();
  if rest.is_empty() || rest.eq_ignore_ascii_case("all") {
    return None;
  }
  if rest.eq_ignore_ascii_case("time zone") {
    return Some(String::from("timezone"));
  }
  Some(rest.to_ascii_lowercase())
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

#[cfg(test)]
mod tests {
  use super::show_setting_key;

  #[test]
  fn show_setting_key_extracts_the_guc_name() {
    assert_eq!(
      show_setting_key("SHOW TRANSACTION ISOLATION LEVEL;").as_deref(),
      Some("transaction isolation level")
    );
    assert_eq!(
      show_setting_key("  show TIME ZONE  ").as_deref(),
      Some("timezone")
    );
    assert_eq!(
      show_setting_key("SHOW server_version").as_deref(),
      Some("server_version")
    );
    assert_eq!(show_setting_key("SHOW ALL"), None);
    assert_eq!(show_setting_key("SHOW"), None);
    assert_eq!(show_setting_key("SHOWCASE"), None);
    assert_eq!(show_setting_key("SELECT 1"), None);
  }
}

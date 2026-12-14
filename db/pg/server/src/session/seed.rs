//! Session construction inputs, loop control and loop outcome types.

use core::{future::Future, pin::Pin, time::Duration};
use std::{cell::Cell, rc::Rc};

use anydb_base::TimeoutKind;
use anydb_engine_spi::{IdleParkReq, SessionIdentity};
use anydb_net::CancelRegistry;
use anydb_pg_net::Conn;
use anydb_sql_dialect::{PgDialect, SessionVarStore};
use hio::sync::AbortToken;
use hipstr::LocalHipStr;
use ihash::HashSet;

use crate::{
  cancel::{CancelSecret, IdleCancelMap},
  idle::PgIdleSession,
  query::PrepTable,
};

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
  /// Immutable authentication facts shared by dehydration and resume.
  pub auth: Rc<SessionIdentity>,
  /// PostgreSQL row-level security bypass privilege of the role.
  pub bypass_rls: bool,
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
  /// Protocol front-end GUC values restored from the idle overlay.
  pub guc: SessionVarStore<PgDialect>,
  /// Prepared statements restored from the idle overlay.
  pub prep: PrepTable,
  /// Restored statements still awaiting their lazy re-parse.
  pub pending_parse: HashSet<LocalHipStr<'static>>,
  /// Cancel entries of the connections parked in this core.
  pub idle_cancel: IdleCancelMap,
  /// Abort broadcast owned by the core driver for graceful shutdown.
  pub driver_abort: AbortToken,
}

/// What the session loop must do after one message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Control {
  /// Continue reading messages.
  Continue,
  /// Stop the current batch but keep the connection.
  StopBatch,
  /// Close the connection.
  Close,
}

/// Internal loop outcome before the consuming cleanup runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum LoopEnd {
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
pub(super) enum ReadOut {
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
pub(super) enum ReadWait {
  /// One frame tag, or a clean end of stream; body is in `read_buf`.
  Frame(Option<u8>),
  /// The read deadline expired.
  Deadline,
  /// The abort token fired.
  Abort,
}

//! SQL session and result-batch boundary.

use core::future::Future;

use anydb_base::{TimeoutBudget, TimeoutCfg};
use anydb_pg_proto::{DataRowFieldList, FieldDescription, FormatCode};
use hio_sync::AbortToken;

use crate::PgResult;

/// Parameter OIDs and result columns of one prepared statement.
pub type StmtDescription<'a> = (Vec<u32>, Vec<FieldDescription<'a>>);

/// One `LISTEN`/`NOTIFY` notification ready for the wire.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NotificationItem {
  /// Backend process id that raised the notification.
  pub process_id: i32,
  /// Channel name.
  pub channel: String,
  /// Payload.
  pub payload: String,
}

/// One result produced by a statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExecOutput<'a> {
  /// A row set, possibly suspended on a portal.
  RowSet(RowBatch<'a>),
  /// A statement that produced no row set.
  Command {
    /// Completion tag, for example `INSERT 0 1`.
    cmd_tag: String,
  },
  /// A `COPY ... TO STDOUT` byte stream.
  CopyOut {
    /// `true` for binary `PGCOPY` stream, `false` for text/CSV.
    binary: bool,
    /// Per-column wire format codes advertised in `CopyOutResponse`.
    col_format_li: Vec<FormatCode>,
    /// Framed `CopyData` payloads ending with `b"\\n"` (text) or PG binary trailer.
    chunk_li: Vec<Vec<u8>>,
    /// Completion tag, for example `COPY 3`.
    cmd_tag: String,
  },
  /// A `COPY ... FROM STDIN` stream waiting for client data.
  CopyIn {
    /// `true` for binary `PGCOPY` stream, `false` for text/CSV.
    binary: bool,
    /// Per-column wire format codes advertised in `CopyInResponse`.
    col_format_li: Vec<FormatCode>,
  },
}

/// One row set plus its completion tag.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowBatch<'a> {
  /// Column descriptions in result order.
  pub col_li: Vec<FieldDescription<'a>>,
  /// Rows in record order; each field is `None` for SQL NULL.
  pub row_li: Vec<DataRowFieldList<'a>>,
  /// Completion tag, for example `SELECT 3`.
  pub cmd_tag: String,
  /// Whether a portal still holds unread rows.
  pub suspended: bool,
}

/// PostgreSQL transaction status reported in `ReadyForQuery`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum TxnState {
  /// No transaction is open.
  #[default]
  Idle,
  /// A transaction is open.
  InTxn,
  /// A transaction failed and only `ROLLBACK` may be accepted.
  Failed,
}

impl TxnState {
  /// Wire status byte: `I`, `T` or `E`.
  #[inline]
  pub const fn tag(self) -> u8 {
    match self {
      Self::Idle => b'I',
      Self::InTxn => b'T',
      Self::Failed => b'E',
    }
  }
}

/// One session-level GUC assignment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GucSetting {
  /// GUC name.
  pub key: String,
  /// Assigned value in normalized form.
  pub val: String,
}

/// Session GUC overlay saved by an idle connection.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GucDelta {
  /// Assignments that differ from the tenant and database defaults.
  pub setting_li: Vec<GucSetting>,
}

/// Executes SQL for one PostgreSQL session on one core.
///
/// Every future is `!Send` and borrowed from the session: the server encodes a
/// batch to the wire and drops it before the next command. All methods that can
/// reach storage take a [`TimeoutBudget`] and an [`AbortToken`] so a timeout,
/// `CancelRequest` or broken socket interrupts the work immediately.
pub trait SqlSessionSpi {
  /// Current transaction status.
  fn txn_status(&self) -> TxnState;

  /// Executes one fragment produced by the server's simple-query splitter.
  ///
  /// The server splits a multi-statement `SimpleQuery` on top-level semicolons
  /// and calls this once per fragment, so every earlier fragment's output has
  /// already been sent before a later fragment can fail. The returned vector
  /// holds this fragment's outputs (normally one).
  fn execute_simple<'s>(
    &'s mut self,
    sql: &str,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> impl Future<Output = PgResult<Vec<ExecOutput<'s>>>>;

  /// Parses a named prepared statement.
  fn parse(
    &mut self,
    name: &str,
    sql: &str,
    param_oid_li: &[u32],
  ) -> impl Future<Output = PgResult<()>>;

  /// Binds a portal from a prepared statement.
  fn bind(
    &mut self,
    portal: &str,
    stmt: &str,
    param_format_li: &[i16],
    param_val_li: &[Option<Vec<u8>>],
    result_format_li: &[i16],
  ) -> impl Future<Output = PgResult<()>>;

  /// Describes a prepared statement's parameter OIDs and result columns.
  fn describe_stmt<'s>(&'s self, stmt: &str)
  -> impl Future<Output = PgResult<StmtDescription<'s>>>;

  /// Describes a bound portal's result columns.
  fn describe_portal<'s>(
    &'s self,
    portal: &str,
  ) -> impl Future<Output = PgResult<Vec<FieldDescription<'s>>>>;

  /// Executes a portal, exposing at most `max_row` rows.
  fn execute_portal<'s>(
    &'s mut self,
    portal: &str,
    max_row: u32,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> impl Future<Output = PgResult<ExecOutput<'s>>>;

  /// Buffers one `CopyData` payload of a `COPY ... FROM STDIN` stream.
  ///
  /// The session keeps the decoded rows private until
  /// [`Self::copy_in_finish`], so a transport failure leaves no partial row
  /// set behind.
  fn copy_in_data(&mut self, _data: &[u8]) -> impl Future<Output = PgResult<()>> {
    async { Ok(()) }
  }

  /// Completes a `COPY ... FROM STDIN` stream and returns the row count.
  fn copy_in_finish(
    &mut self,
    _timeout: TimeoutBudget,
    _abort: &AbortToken,
  ) -> impl Future<Output = PgResult<u64>> {
    async { Ok(0) }
  }

  /// Discards a failed `COPY ... FROM STDIN` stream.
  fn copy_in_abort(&mut self) -> impl Future<Output = PgResult<()>> {
    async { Ok(()) }
  }

  /// Notifications delivered to this session and not yet consumed.
  fn take_notification_li(&mut self) -> Vec<NotificationItem> {
    Vec::new()
  }

  /// Whether the session listens on at least one notification channel.
  fn has_listen(&self) -> bool {
    false
  }

  /// Publishes the wire backend process id to the session.
  fn set_backend_pid(&mut self, _pid: u32) {}

  /// Closes a prepared statement.
  fn close_stmt(&mut self, stmt: &str) -> impl Future<Output = PgResult<()>>;

  /// Closes a portal.
  fn close_portal(&mut self, portal: &str) -> impl Future<Output = PgResult<()>>;

  /// Applies a session-level GUC assignment.
  fn set_guc(&mut self, key: &str, val: &str) -> impl Future<Output = PgResult<()>>;

  /// Reads the effective value of a session-level GUC.
  fn get_guc(&self, key: &str) -> Option<String>;

  /// Session-requested timeouts before the policy layers are resolved.
  fn timeout_cfg(&self) -> TimeoutCfg;

  /// Aborts the running statement and rolls back uncommitted work.
  ///
  /// The server calls this on a timeout, a `CancelRequest` or an abrupt socket
  /// disconnect so pessimistic locks and partial writes are released at once.
  fn abort_and_rollback(&mut self) -> impl Future<Output = PgResult<()>>;

  /// Marks the current explicit transaction aborted without rolling back
  /// prior savepoint state, or rolls back an implicit statement transaction.
  fn mark_failed(&mut self) -> impl Future<Output = PgResult<()>> {
    self.abort_and_rollback()
  }

  /// Immutable epoch that changes whenever the session state is rebuilt.
  fn session_epoch(&self) -> u64;

  /// GUC overlay for dehydrating a session into an idle connection.
  fn guc_delta(&self) -> GucDelta;

  /// Rehydrates a GUC overlay saved by [`Self::guc_delta`].
  fn restore_guc_delta(&mut self, delta: &GucDelta) -> impl Future<Output = PgResult<()>>;
}

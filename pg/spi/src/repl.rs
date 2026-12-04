//! PostgreSQL logical-replication command and stream boundary.

use core::future::Future;

use anydb_pg_proto::{DataRowFieldList, FieldDescription};
use hio_sync::AbortToken;

use crate::{PgResult, auth::SessionAuth};

/// Replication commands accepted on a `replication=database` connection.
const REPL_CMD_LI: [&str; 6] = [
  "IDENTIFY_SYSTEM",
  "TIMELINE_HISTORY",
  "CREATE_REPLICATION_SLOT",
  "DROP_REPLICATION_SLOT",
  "START_REPLICATION",
  "READ_REPLICATION_SLOT",
];

/// Whether a simple-query string is a replication command.
///
/// The match is case-insensitive and requires a word boundary after the
/// command name, so `START_REPLICATION` does not match `START_REPLICATION_X`.
/// Physical replication (`BASE_BACKUP`, `UPLOAD_MANIFEST`) is not supported, so
/// those commands are deliberately not classified as replication commands.
#[must_use]
pub fn is_repl_cmd(sql: &str) -> bool {
  detect_repl_cmd(sql)
}

/// Shared detection used by the free function and the trait default.
fn detect_repl_cmd(sql: &str) -> bool {
  let head = sql.trim_start().as_bytes();
  REPL_CMD_LI.iter().any(|cmd| {
    let cmd = cmd.as_bytes();
    head
      .get(..cmd.len())
      .is_some_and(|prefix| prefix.eq_ignore_ascii_case(cmd))
      && head
        .get(cmd.len())
        .is_none_or(|next| !next.is_ascii_alphanumeric() && *next != b'_')
  })
}

/// One frame produced by an outbound replication stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplFrame<'a> {
  /// The stream starts with `CopyBothResponse`.
  CopyBothStart,
  /// One `CopyData` payload.
  CopyData(Vec<u8>),
  /// A command completed with a row set, for example `IDENTIFY_SYSTEM`.
  ResultRowSet {
    /// Column descriptions.
    col_li: Vec<FieldDescription<'a>>,
    /// Rows in record order.
    row_li: Vec<DataRowFieldList<'a>>,
    /// Command completion tag.
    tag: String,
  },
  /// The stream finished.
  Done,
}

/// Outbound replication stream owned by one session.
pub trait ReplStreamSpi {
  /// Produces the next frame, or `None` when the stream finished.
  fn next_frame<'s>(
    &'s mut self,
    abort: &AbortToken,
  ) -> impl Future<Output = PgResult<Option<ReplFrame<'s>>>>;

  /// Consumes one `StandbyStatusUpdate` payload from the subscriber.
  fn on_standby_status(&mut self, data: &[u8]) -> impl Future<Output = PgResult<()>>;

  /// Flushes the slot position and releases the stream lease.
  fn finish(&mut self) -> impl Future<Output = PgResult<()>>;
}

/// Result of one replication command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplOutcome<'a, S> {
  /// The command started a `CopyBoth` stream.
  Stream(S),
  /// The command completed with a row set.
  RowSet {
    /// Column descriptions.
    col_li: Vec<FieldDescription<'a>>,
    /// Rows in record order.
    row_li: Vec<DataRowFieldList<'a>>,
    /// Command completion tag.
    tag: String,
  },
  /// The command completed without a row set; `tag` feeds `CommandComplete`.
  Done {
    /// Command completion tag.
    tag: String,
  },
}

/// Handles replication commands routed by the PostgreSQL session.
pub trait ReplHandlerSpi {
  /// Stream type returned by `START_REPLICATION`.
  type Stream: ReplStreamSpi;

  /// Whether a simple-query string is a replication command.
  fn is_repl_cmd(sql: &str) -> bool {
    detect_repl_cmd(sql)
  }

  /// Executes one replication command parsed from `cmd`.
  fn handle_command<'s>(
    &'s mut self,
    session: &SessionAuth,
    cmd: &str,
    abort: &AbortToken,
  ) -> impl Future<Output = PgResult<ReplOutcome<'s, Self::Stream>>>;
}

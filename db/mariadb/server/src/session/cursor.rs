//! Prepared statement descriptors and open read-only result cursors.

use std::collections::VecDeque;

/// One prepared statement retained by a session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Prepared {
  /// Original SQL text.
  pub sql: Vec<u8>,
  /// Placeholder count bound at prepare time.
  pub param_cnt: u16,
  /// Wire type list of the most recent execution.
  pub param_type: Vec<u8>,
}

/// One row of a materialized result set, with `None` marking SQL `NULL`.
pub type Row = Vec<Option<Vec<u8>>>;

/// One open read-only cursor of a prepared statement.
///
/// The metadata is kept as encoded packets so a fetch batch can resend the
/// column definitions without borrowing the opening execution outcome, and the
/// remaining rows are drained batch by batch so a fully fetched result set
/// releases its memory while the cursor stays open.
#[derive(Debug, Clone)]
pub struct Cursor {
  /// Encoded column definition packet bodies.
  pub column_packet_li: Vec<Vec<u8>>,
  /// Rows not fetched yet.
  pub row_li: VecDeque<Row>,
  /// Whether rows are encoded in the binary prepared statement form.
  pub binary: bool,
}

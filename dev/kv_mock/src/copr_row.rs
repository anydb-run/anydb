//! Owned coprocessor row used by the in-memory simulator and test fixtures.

use anydb_kv::CoprValue;

/// One owned row used by the in-memory simulator's seeded tables.
#[derive(Debug, Clone, PartialEq)]
pub struct CoprRow {
  /// Row handle bytes.
  pub handle: Vec<u8>,
  /// Column values in projection order.
  pub col_li: Vec<CoprValue>,
}

impl CoprRow {
  /// Builds a row from a handle and its columns.
  pub fn new(handle: Vec<u8>, col_li: Vec<CoprValue>) -> Self {
    Self { handle, col_li }
  }
}

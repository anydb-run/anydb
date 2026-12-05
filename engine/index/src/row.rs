//! Materialized row views used by index maintenance and backfill.
//!
//! The index layer is intentionally independent of the physical row format: a
//! caller delivers the columns already decoded, and the primary-key bytes are
//! passed separately as a [`Handle`](crate::Handle). [`RowView`] is a static
//! dispatch seam so a caller can expose its own decoded row without building a
//! [`Row`].

use anydb_base::{ColId, OwnedDatum};

/// Read-only access to the decoded columns an index maintenance step needs.
pub trait RowView {
  /// Value of `col_id`, if present.
  fn get(&self, col_id: ColId) -> Option<&OwnedDatum>;
}

/// One materialized row of column values.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Row {
  /// Column values in declaration order.
  field_li: Vec<(ColId, OwnedDatum)>,
}

impl Row {
  /// Builds an empty row.
  ///
  /// The handle is passed to every index method separately, so the legacy
  /// primary-key argument is accepted for call-site symmetry but never stored.
  #[inline]
  pub fn new(_pk_tuple: impl Into<Vec<u8>>) -> Self {
    Self {
      field_li: Vec::new(),
    }
  }

  /// Builds a row from already decoded `(column, value)` pairs.
  #[inline]
  pub const fn from_field_li(field_li: Vec<(ColId, OwnedDatum)>) -> Self {
    Self { field_li }
  }

  /// Appends one column value.
  #[inline]
  pub fn with_field(mut self, col_id: ColId, value: impl Into<OwnedDatum>) -> Self {
    self.field_li.push((col_id, value.into()));
    self
  }

  /// Borrows every decoded column.
  #[inline]
  pub fn field_li(&self) -> &[(ColId, OwnedDatum)] {
    &self.field_li
  }

  /// Consumes the row into its decoded columns.
  #[inline]
  pub fn into_field_li(self) -> Vec<(ColId, OwnedDatum)> {
    self.field_li
  }
}

impl RowView for Row {
  #[inline]
  fn get(&self, col_id: ColId) -> Option<&OwnedDatum> {
    self
      .field_li
      .iter()
      .find_map(|(col, value)| (*col == col_id).then_some(value))
  }
}

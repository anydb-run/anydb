//! Materialized row views used by index maintenance and backfill.
//!
//! The index layer is intentionally independent of the physical row format: a
//! caller delivers the columns already decoded, and the primary-key bytes are
//! the exact handle suffix of the base-table key.

use anydb_base::{ColId, Datum, OwnedDatum};
use smallvec::SmallVec;

use crate::error::{Error, Result};

/// Inline capacity for the columns one index reads from a row.
const ROW_SLOT_INLINE: usize = 8;

/// One materialized row plus its primary-key handle bytes.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Row {
  /// Memcomparable primary-key bytes carried by the base-table key.
  pub pk_tuple: Vec<u8>,
  /// Column values in declaration order.
  pub field_li: Vec<(ColId, OwnedDatum)>,
}

impl Row {
  /// Builds an empty row for `pk_tuple`.
  #[inline]
  pub fn new(pk_tuple: impl Into<Vec<u8>>) -> Self {
    Self {
      pk_tuple: pk_tuple.into(),
      field_li: Vec::new(),
    }
  }

  /// Appends one column value.
  #[inline]
  pub fn with_field(mut self, col_id: ColId, value: impl Into<OwnedDatum>) -> Self {
    self.field_li.push((col_id, value.into()));
    self
  }

  /// Value of `col_id`, if present.
  #[inline]
  pub fn get(&self, col_id: ColId) -> Option<&OwnedDatum> {
    self
      .field_li
      .iter()
      .find_map(|(col, value)| (*col == col_id).then_some(value))
  }

  /// Borrows the requested columns in order.
  pub fn datum_li<'a>(
    &'a self,
    col_li: &[ColId],
  ) -> Result<SmallVec<[Datum<'a>; ROW_SLOT_INLINE]>> {
    col_li
      .iter()
      .map(|&col_id| {
        self
          .get(col_id)
          .map(OwnedDatum::as_datum)
          .ok_or(Error::MissingColumn(col_id))
      })
      .collect()
  }
}

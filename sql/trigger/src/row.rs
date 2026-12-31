//! Row images exchanged with the host, plus the result of a row trigger.

use core::mem::size_of;

use anydb_base::{ColId, OwnedDatum, SqlDecimal};
use anydb_catalog::TableMeta;

use crate::error::EngineError;

/// Old and new images of one fired row.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RowView<'a> {
  /// Pre-statement row; absent for `INSERT`.
  pub old: Option<&'a RowImage>,
  /// Post-statement row; absent for `DELETE`.
  pub new: Option<&'a RowImage>,
}

impl<'a> RowView<'a> {
  /// Builds one pair from optional images.
  pub const fn new(old: Option<&'a RowImage>, new: Option<&'a RowImage>) -> Self {
    Self { old, new }
  }
}

/// One tuple in catalog column order.
///
/// `val_li[i]` is the value of `TableMeta::column_li[i]`. Dropped columns keep
/// their slot so ordinals stay stable across catalog versions.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct RowImage {
  /// Column values in `col_id` order.
  pub val_li: Vec<OwnedDatum>,
}

impl RowImage {
  /// Wraps a full tuple.
  pub fn new(val_li: Vec<OwnedDatum>) -> Self {
    Self { val_li }
  }

  /// Ordinal of `col_id` in the table shape.
  ///
  /// `TableMeta::column_li` is stored in `col_id` order, so this is a binary
  /// search over the catalog vector.
  pub fn ordinal(meta: &TableMeta, col_id: ColId) -> Option<usize> {
    meta
      .column_li
      .binary_search_by_key(&col_id.get(), |column| column.col_id.get())
      .ok()
  }

  /// Value of `col_id`.
  pub fn get(&self, meta: &TableMeta, col_id: ColId) -> Option<&OwnedDatum> {
    self.val_li.get(Self::ordinal(meta, col_id)?)
  }

  /// Mutable value of `col_id`.
  pub fn get_mut(&mut self, meta: &TableMeta, col_id: ColId) -> Option<&mut OwnedDatum> {
    let ordinal = Self::ordinal(meta, col_id)?;
    self.val_li.get_mut(ordinal)
  }

  /// Replaces the value of `col_id`.
  pub fn set(
    &mut self,
    meta: &TableMeta,
    col_id: ColId,
    value: OwnedDatum,
  ) -> Result<(), EngineError> {
    let ordinal = Self::ordinal(meta, col_id)
      .ok_or(EngineError::RowShape("column is not part of the table"))?;
    let slot = self
      .val_li
      .get_mut(ordinal)
      .ok_or(EngineError::RowShape("row is shorter than the table shape"))?;
    *slot = value;
    Ok(())
  }

  /// Number of stored values.
  pub fn len(&self) -> usize {
    self.val_li.len()
  }

  /// Whether the image holds no columns.
  pub fn is_empty(&self) -> bool {
    self.val_li.is_empty()
  }

  /// Checks that the image matches the current table shape.
  pub fn check_shape(&self, meta: &TableMeta) -> Result<(), EngineError> {
    if self.val_li.len() != meta.column_li.len() {
      return Err(EngineError::RowShape(
        "row length does not match the table shape",
      ));
    }
    Ok(())
  }

  /// Approximate in-memory size, used to bound the transition buffer.
  ///
  /// Only RAM actually owned by the image is counted: the inline header, the
  /// value vector capacity and heap bytes of oversized strings, blobs, vectors
  /// and numerics. No `Display` formatting runs here.
  pub fn approx_byte_cnt(&self) -> usize {
    let base = size_of::<Self>().saturating_add(
      self
        .val_li
        .capacity()
        .saturating_mul(size_of::<OwnedDatum>()),
    );
    self.val_li.iter().fold(base, |acc, value| {
      acc.saturating_add(external_byte_cnt(value))
    })
  }
}

/// Heap and fixed payload bytes accounted for one datum beyond `size_of::<OwnedDatum>()`.
fn external_byte_cnt(value: &OwnedDatum) -> usize {
  match value {
    OwnedDatum::Text(text) if !text.is_inline() => text.capacity(),
    OwnedDatum::Bytea(raw) if !raw.is_inline() => raw.capacity(),
    OwnedDatum::Jsonb(doc) => doc.as_bytes().len(),
    OwnedDatum::Vector(vec) => vec.capacity().saturating_mul(size_of::<f32>()),
    OwnedDatum::Numeric(SqlDecimal::Big(_)) => 64,
    OwnedDatum::Array(array) => array.as_bytes().len(),
    OwnedDatum::MacAddr(_) => 6,
    OwnedDatum::MacAddr8(_) => 8,
    OwnedDatum::Hash32(_) => 32,
    OwnedDatum::Bit(bit) => bit.as_bytes().len(),
    OwnedDatum::TsVector(vector) => vector.as_bytes().len(),
    OwnedDatum::TsQuery(query) => query.as_bytes().len(),
    _ => 0,
  }
}

/// Outcome of a row trigger chain.
#[derive(Debug, Clone, PartialEq)]
pub enum Action {
  /// The operation continues with this image, possibly rewritten.
  Proceed(RowImage),
  /// A row-less operation such as `DELETE` continues.
  Continue,
  /// A `BEFORE` trigger returned `NULL`; the row is dropped.
  Skip,
}

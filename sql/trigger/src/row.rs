//! Row images exchanged with the host, plus the result of a row trigger.

use core::{
  fmt::{self, Write as _},
  mem::size_of,
};

use anydb_base::{ColId, IndexId, OwnedDatum, PgInterval, TableId};
use anydb_catalog::{GeneratedKind, TableMeta};

use crate::error::EngineError;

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
  pub fn approx_byte_cnt(&self) -> usize {
    size_of::<u32>() + self.val_li.iter().map(datum_byte_cnt).sum::<usize>()
  }
}

/// Sink that counts the bytes a `Display` value would write.
struct LengthSink(usize);

impl fmt::Write for LengthSink {
  fn write_str(&mut self, text: &str) -> fmt::Result {
    self.0 = self.0.saturating_add(text.len());
    Ok(())
  }
}

/// Encoded byte count of a text-encoded scalar without allocating.
fn text_len(value: &impl fmt::Display) -> usize {
  let mut sink = LengthSink(0);
  let _ = write!(sink, "{value}");
  sink.0
}

/// Approximate encoded size of one datum.
pub(crate) fn datum_byte_cnt(value: &OwnedDatum) -> usize {
  let head = 1;
  match value {
    OwnedDatum::Null => head,
    OwnedDatum::Bool(_)
    | OwnedDatum::Int1(_)
    | OwnedDatum::Uint1(_)
    | OwnedDatum::Int2(_)
    | OwnedDatum::Uint2(_)
    | OwnedDatum::Int4(_)
    | OwnedDatum::Uint4(_)
    | OwnedDatum::Float4(_)
    | OwnedDatum::Oid(_)
    | OwnedDatum::Date(_) => head + 4,
    OwnedDatum::Int8(_) | OwnedDatum::Uint8(_) | OwnedDatum::Float8(_) | OwnedDatum::Time(_) => {
      head + 8
    }
    OwnedDatum::Timestamp(value) => head + 4 + text_len(value),
    OwnedDatum::Int128(_) | OwnedDatum::Uint128(_) => head + 16,
    OwnedDatum::TimeTz(..) => head + 12,
    OwnedDatum::Interval(PgInterval { .. }) => head + 16,
    OwnedDatum::Uuid(_) => head + 16,
    OwnedDatum::Text(text) => head + 4 + text.len(),
    OwnedDatum::Bytea(raw) | OwnedDatum::Jsonb(raw) => head + 4 + raw.len(),
    OwnedDatum::Vector(vec) => head + 4 + vec.len() * size_of::<f32>(),
    OwnedDatum::Inet(value) => head + 4 + text_len(value),
    OwnedDatum::Numeric(value) => head + 4 + text_len(value),
    OwnedDatum::Array(value) => head + 4 + value.as_bytes().len(),
  }
}

/// Column ids whose stored value differs between `old` and `new`.
pub fn changed_col_li(meta: &TableMeta, old: &RowImage, new: &RowImage) -> Vec<ColId> {
  let mut changed = Vec::new();
  for (ordinal, column) in meta.column_li.iter().enumerate() {
    if column.dropped {
      continue;
    }
    if old.val_li.get(ordinal) != new.val_li.get(ordinal) {
      changed.push(column.col_id);
    }
  }
  changed
}

/// Whether the table carries any generated column.
///
/// Virtual columns are included because `CHECK` and `NOT NULL` validate the
/// computed value even when it is not stored.
pub fn needs_generated(meta: &TableMeta) -> bool {
  meta
    .column_li
    .iter()
    .any(|column| !column.dropped && column.attgenerated != GeneratedKind::None)
}

/// One secondary-index key change produced by a row rewrite.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexMutation {
  /// Affected index.
  pub index_id: IndexId,
  /// Old key, absent for an insert.
  pub old_key: Option<Vec<u8>>,
  /// New key, absent when the partial predicate excludes the row.
  pub new_key: Option<Vec<u8>>,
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

/// [`Action`] plus the work the executor must apply alongside the row.
#[derive(Debug, Clone, PartialEq)]
pub struct RowAction {
  /// Continue or suppress the row.
  pub action: Action,
  /// Columns the executor must treat as modified, including trigger rewrites.
  pub changed_col_li: Vec<ColId>,
  /// Secondary index keys to maintain.
  pub index_li: Vec<IndexMutation>,
  /// Partition the row must be routed to, when it moved.
  pub route: Option<TableId>,
}

impl RowAction {
  /// The row is suppressed; no index or routing work follows.
  pub fn skip() -> Self {
    Self {
      action: Action::Skip,
      changed_col_li: Vec::new(),
      index_li: Vec::new(),
      route: None,
    }
  }

  /// The row proceeds with the given side effects.
  pub fn proceed(
    row: RowImage,
    changed_col_li: Vec<ColId>,
    index_li: Vec<IndexMutation>,
    route: Option<TableId>,
  ) -> Self {
    Self {
      action: Action::Proceed(row),
      changed_col_li,
      index_li,
      route,
    }
  }
}

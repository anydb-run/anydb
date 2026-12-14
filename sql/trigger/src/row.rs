//! Row images exchanged with the host, plus the result of a row trigger.

use core::mem::size_of;

use anydb_base::{ColId, IndexId, OwnedDatum, SqlDecimal, TableId};
use anydb_catalog::{GeneratedKind, TableMeta};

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

/// Heap bytes owned by one datum beyond `size_of::<OwnedDatum>()`.
fn external_byte_cnt(value: &OwnedDatum) -> usize {
  match value {
    OwnedDatum::Text(text) if !text.is_inline() => text.capacity(),
    OwnedDatum::Bytea(raw) if !raw.is_inline() => raw.capacity(),
    OwnedDatum::Jsonb(doc) => doc.as_bytes().len(),
    OwnedDatum::Vector(vec) => vec.capacity().saturating_mul(size_of::<f32>()),
    OwnedDatum::Numeric(SqlDecimal::Big(_)) => 64,
    OwnedDatum::Array(array) => array.as_bytes().len(),
    _ => 0,
  }
}

/// Column ids whose stored value differs between `old` and `new`.
///
/// Floating-point and vector columns compare bitwise so `NaN` is not treated
/// as perpetually dirty.
pub fn changed_col_li(meta: &TableMeta, old: &RowImage, new: &RowImage) -> Vec<ColId> {
  let mut changed = Vec::new();
  for (ordinal, column) in meta.column_li.iter().enumerate() {
    if column.dropped {
      continue;
    }
    if !datum_eq(old.val_li.get(ordinal), new.val_li.get(ordinal)) {
      changed.push(column.col_id);
    }
  }
  changed
}

/// Merges two ascending, duplicate-free column lists in `O(C)`.
///
/// Both inputs must already be sorted; [`changed_col_li`] emits catalog order
/// and the runner sorts the statement target list once before merging.
pub(crate) fn merge_col_li(changed: &mut Vec<ColId>, extra: &[ColId]) {
  if extra.is_empty() {
    return;
  }
  let mut merged = Vec::with_capacity(changed.len().saturating_add(extra.len()));
  let mut left = 0;
  let mut right = 0;
  while left < changed.len() && right < extra.len() {
    let value = if changed[left] <= extra[right] {
      let value = changed[left];
      left += 1;
      value
    } else {
      let value = extra[right];
      right += 1;
      value
    };
    push_unique(&mut merged, value);
  }
  for &value in &changed[left..] {
    push_unique(&mut merged, value);
  }
  for &value in &extra[right..] {
    push_unique(&mut merged, value);
  }
  *changed = merged;
}

/// Appends `col_id` unless it repeats the tail, keeping the list duplicate-free.
fn push_unique(out: &mut Vec<ColId>, col_id: ColId) {
  if out.last() != Some(&col_id) {
    out.push(col_id);
  }
}

/// SQL `IS NOT DISTINCT FROM` for one column pair, with bitwise float equality.
fn datum_eq(left: Option<&OwnedDatum>, right: Option<&OwnedDatum>) -> bool {
  match (left, right) {
    (Some(OwnedDatum::Float4(a)), Some(OwnedDatum::Float4(b))) => a.to_bits() == b.to_bits(),
    (Some(OwnedDatum::Float8(a)), Some(OwnedDatum::Float8(b))) => a.to_bits() == b.to_bits(),
    (Some(OwnedDatum::Vector(a)), Some(OwnedDatum::Vector(b))) => {
      a.len() == b.len() && a.iter().zip(b).all(|(a, b)| a.to_bits() == b.to_bits())
    }
    _ => left == right,
  }
}

/// Whether the table carries any generated column.
///
/// Virtual columns are included because `CHECK` and `NOT NULL` validate the
/// computed value even when it is not stored.
pub(crate) fn needs_generated(meta: &TableMeta) -> bool {
  meta
    .column_li
    .iter()
    .any(|column| !column.dropped && column.attgenerated != GeneratedKind::None)
}

/// Full key and value bytes of one secondary-index entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexEntry {
  /// Encoded index key.
  pub key: Vec<u8>,
  /// Encoded index value, including covering/unique payload bytes.
  pub value: Vec<u8>,
}

/// One secondary-index entry change produced by a row rewrite.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexMutation {
  /// Affected index.
  pub index_id: IndexId,
  /// Old entry, absent for an insert.
  pub old: Option<IndexEntry>,
  /// New entry, absent when the partial predicate excludes the row or the row
  /// left the index's partition.
  pub new: Option<IndexEntry>,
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

//! Row batches exchanged by the pull executor.
//!
//! Rows are owned [`OwnedDatum`] lanes grouped by column, so an operator can
//! project or filter one batch without touching the storage layer. Batches are
//! bounded by [`DEFAULT_CHUNK_ROW_CNT`]; a larger input is split by the source.

use core::mem::take;

use anydb_base::{OwnedDatum, SqlType};

use crate::error::{Error, Result};

/// Preferred row count of one output batch.
pub const DEFAULT_CHUNK_ROW_CNT: usize = 1024;

/// Rejects a blocking operator whose materialized state exceeds `work_mem`.
pub fn ensure_work_mem(used_byte: usize, limit_byte: usize) -> Result<()> {
  if used_byte > limit_byte {
    Err(Error::WorkMemExceeded)
  } else {
    Ok(())
  }
}

/// One materialized row.
pub type DataRow = Vec<OwnedDatum>;

/// Moves the next bounded batch out of a materialized row list.
///
/// `cursor` advances instead of splitting the vector, so draining an operator
/// output is `O(rows)` overall rather than shifting the tail on every batch.
pub(crate) fn take_row_slice(
  row_li: &mut Vec<DataRow>,
  cursor: &mut usize,
) -> Option<Vec<DataRow>> {
  let start = *cursor;
  if start >= row_li.len() {
    return None;
  }
  let end = start
    .saturating_add(DEFAULT_CHUNK_ROW_CNT)
    .min(row_li.len());
  let mut out = Vec::with_capacity(end - start);
  for slot in &mut row_li[start..end] {
    out.push(take(slot));
  }
  *cursor = end;
  if end >= row_li.len() {
    row_li.clear();
    *cursor = 0;
  }
  Some(out)
}

/// Micro-batch produced by an executor.
///
/// Stored row-major (`Vec<DataRow>`) so scans, filters, aggregates and joins
/// exchange batches without per-operator column/row transposes.
#[derive(Debug, Clone, Default)]
pub struct DataChunk {
  /// Declared output types, one per column.
  pub col_ty: Vec<SqlType>,
  /// Materialized rows starting at `cursor`.
  row_li: Vec<DataRow>,
  /// Front cursor enabling O(1) `split_off_front`.
  cursor: usize,
}

impl DataChunk {
  /// Creates an empty batch with the given schema.
  pub fn new(col_ty: Vec<SqlType>) -> Self {
    Self {
      col_ty,
      row_li: Vec::new(),
      cursor: 0,
    }
  }

  /// Creates a batch from rows laid out by column.
  pub fn from_column(col_ty: Vec<SqlType>, col_li: Vec<Vec<OwnedDatum>>) -> Result<Self> {
    let row_len = col_li.first().map_or(0, Vec::len);
    if col_li.len() != col_ty.len() || col_li.iter().any(|col| col.len() != row_len) {
      return Err(Error::RowWidth);
    }
    let col_len = col_ty.len();
    let mut row_li: Vec<DataRow> = (0..row_len).map(|_| Vec::with_capacity(col_len)).collect();
    for col in col_li {
      for (out, value) in row_li.iter_mut().zip(col) {
        out.push(value);
      }
    }
    Ok(Self {
      col_ty,
      row_li,
      cursor: 0,
    })
  }

  /// Builds a batch from rows laid out by record in O(1) without transposing.
  pub fn from_row_li(col_ty: Vec<SqlType>, row_li: Vec<DataRow>) -> Result<Self> {
    let width = col_ty.len();
    if row_li.iter().any(|row| row.len() != width) {
      return Err(Error::RowWidth);
    }
    Ok(Self {
      col_ty,
      row_li,
      cursor: 0,
    })
  }

  /// Number of live rows.
  #[inline]
  pub fn row_len(&self) -> usize {
    self.row_li.len().saturating_sub(self.cursor)
  }

  /// Number of columns.
  #[inline]
  pub fn col_len(&self) -> usize {
    self.col_ty.len()
  }

  /// Whether the batch holds no rows.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.cursor >= self.row_li.len()
  }

  /// Borrows the live rows as a slice.
  #[inline]
  pub fn row_slice(&self) -> &[DataRow] {
    &self.row_li[self.cursor.min(self.row_li.len())..]
  }

  /// Borrows one value.
  #[inline]
  pub fn value(&self, row: usize, col: usize) -> Option<&OwnedDatum> {
    self.row_li.get(self.cursor.saturating_add(row))?.get(col)
  }

  /// Clones one row as a contiguous value list.
  pub fn row(&self, row: usize) -> Option<DataRow> {
    self.row_li.get(self.cursor.saturating_add(row)).cloned()
  }

  /// Moves all live rows out of the batch without transposing or cloning.
  pub fn into_row_li(mut self) -> Vec<DataRow> {
    if self.cursor == 0 {
      return self.row_li;
    }
    if self.cursor >= self.row_li.len() {
      return Vec::new();
    }
    self.row_li.drain(..self.cursor);
    self.row_li
  }

  /// Appends one row after validating its width.
  pub fn push_row(&mut self, row: DataRow) -> Result<()> {
    if row.len() != self.col_ty.len() {
      return Err(Error::RowWidth);
    }
    self.row_li.push(row);
    Ok(())
  }

  /// Replaces the schema of an empty batch.
  pub fn set_schema(&mut self, col_ty: Vec<SqlType>) -> Result<()> {
    if !self.is_empty() {
      return Err(Error::Invalid(
        "cannot change the schema of a non-empty batch",
      ));
    }
    self.row_li.clear();
    self.cursor = 0;
    self.col_ty = col_ty;
    Ok(())
  }

  /// Keeps only rows for which `keep` returns true, preserving order.
  pub fn retain<F: FnMut(usize, &[OwnedDatum]) -> bool>(&mut self, mut keep: F) {
    if self.cursor > 0 {
      if self.cursor >= self.row_li.len() {
        self.row_li.clear();
      } else {
        self.row_li.drain(..self.cursor);
      }
      self.cursor = 0;
    }
    let mut index = 0_usize;
    self.row_li.retain(|row| {
      let ok = keep(index, row);
      index += 1;
      ok
    });
  }

  /// Truncates the batch to `row_len` live rows.
  pub fn truncate(&mut self, row_len: usize) {
    let target = self.cursor.saturating_add(row_len);
    if target < self.row_li.len() {
      self.row_li.truncate(target);
    }
  }

  /// Splits off at most `row_cnt` leading rows into a new batch.
  pub fn split_off_front(&mut self, row_cnt: usize) -> Result<Option<Self>> {
    let live = self.row_len();
    if row_cnt == 0 || live == 0 {
      return Ok(None);
    }
    let take_cnt = row_cnt.min(live);
    let col_ty = self.col_ty.clone();
    if take_cnt == live {
      let row_li = if self.cursor == 0 {
        take(&mut self.row_li)
      } else {
        let mut moved = take(&mut self.row_li);
        moved.drain(..self.cursor);
        self.cursor = 0;
        moved
      };
      return Ok(Some(Self {
        col_ty,
        row_li,
        cursor: 0,
      }));
    }
    let start = self.cursor;
    let end = start + take_cnt;
    let mut head = Vec::with_capacity(take_cnt);
    for slot in &mut self.row_li[start..end] {
      head.push(take(slot));
    }
    self.cursor = end;
    Ok(Some(Self {
      col_ty,
      row_li: head,
      cursor: 0,
    }))
  }
}

impl PartialEq for DataChunk {
  fn eq(&self, other: &Self) -> bool {
    self.col_ty == other.col_ty && self.row_slice() == other.row_slice()
  }
}

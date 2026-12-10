//! Column batches exchanged by the pull executor.
//!
//! Values are owned [`OwnedDatum`] lanes stored one vector per column, so a
//! filter, projection or aggregate reads a whole lane without touching the
//! storage layer or transposing the batch. Batches are bounded by
//! [`DEFAULT_CHUNK_ROW_CNT`]; a larger input is split by the source.

use core::mem::{replace, take};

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
/// Stored column-major so an operator can scan one lane per vector, while the
/// row accessors stay available for expression evaluation. `len` counts every
/// materialized row, including batches whose schema has no columns, and
/// `cursor` marks the first live row.
#[derive(Debug, Clone, Default)]
pub struct DataChunk {
  /// Declared output types, one per column.
  pub col_ty: Vec<SqlType>,
  /// One value lane per column, aligned by row index.
  col_li: Vec<Vec<OwnedDatum>>,
  /// Total materialized rows, including rows before `cursor`.
  len: usize,
  /// Front cursor enabling O(1) draining of the live rows.
  cursor: usize,
}

impl DataChunk {
  /// Creates an empty batch with the given schema.
  pub fn new(col_ty: Vec<SqlType>) -> Self {
    let col_li = (0..col_ty.len()).map(|_| Vec::new()).collect();
    Self {
      col_ty,
      col_li,
      len: 0,
      cursor: 0,
    }
  }

  /// Creates a batch from rows laid out by column.
  pub fn from_column(col_ty: Vec<SqlType>, col_li: Vec<Vec<OwnedDatum>>) -> Result<Self> {
    let row_len = col_li.first().map_or(0, Vec::len);
    if col_li.len() != col_ty.len() || col_li.iter().any(|col| col.len() != row_len) {
      return Err(Error::RowWidth);
    }
    Ok(Self {
      col_ty,
      col_li,
      len: row_len,
      cursor: 0,
    })
  }

  /// Builds a batch from rows laid out by record.
  pub fn from_row_li(col_ty: Vec<SqlType>, row_li: Vec<DataRow>) -> Result<Self> {
    let width = col_ty.len();
    if row_li.iter().any(|row| row.len() != width) {
      return Err(Error::RowWidth);
    }
    let len = row_li.len();
    let mut chunk = Self::new(col_ty);
    for col in &mut chunk.col_li {
      col.reserve(len);
    }
    for row in row_li {
      for (col, value) in chunk.col_li.iter_mut().zip(row) {
        col.push(value);
      }
    }
    chunk.len = len;
    Ok(chunk)
  }

  /// Number of live rows.
  #[inline]
  pub fn row_len(&self) -> usize {
    self.len.saturating_sub(self.cursor)
  }

  /// Number of columns.
  #[inline]
  pub fn col_len(&self) -> usize {
    self.col_ty.len()
  }

  /// Whether the batch holds no rows.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.cursor >= self.len
  }

  /// Borrows the live values of one column.
  #[inline]
  pub fn col_slice(&self, col: usize) -> Option<&[OwnedDatum]> {
    let lane = self.col_li.get(col)?;
    Some(&lane[self.cursor.min(self.len)..self.len])
  }

  /// Copies the live rows at `row_li` into a new batch of this schema.
  ///
  /// Column lanes are gathered by index, so an operator that already knows
  /// which rows matched never rebuilds them as record-oriented vectors.
  pub fn select(&self, row_li: &[usize]) -> Result<Self> {
    let start = self.cursor.min(self.len);
    let mut col_li = Vec::with_capacity(self.col_li.len());
    for lane in &self.col_li {
      let live = &lane[start..self.len];
      let mut out = Vec::with_capacity(row_li.len());
      for &row in row_li {
        let value = live
          .get(row)
          .ok_or(Error::Invalid("chunk select index is out of range"))?;
        out.push(value.clone());
      }
      col_li.push(out);
    }
    Self::from_column(self.col_ty.clone(), col_li)
  }

  /// Borrows one value.
  #[inline]
  pub fn value(&self, row: usize, col: usize) -> Option<&OwnedDatum> {
    let index = self.cursor.checked_add(row)?;
    if index >= self.len {
      return None;
    }
    self.col_li.get(col)?.get(index)
  }

  /// Materializes one row as a contiguous value list.
  pub fn row(&self, row: usize) -> Option<DataRow> {
    let index = self.cursor.checked_add(row)?;
    if index >= self.len {
      return None;
    }
    Some(
      self
        .col_li
        .iter()
        .map(|col| col.get(index).cloned().unwrap_or(OwnedDatum::Null))
        .collect(),
    )
  }

  /// Moves all live rows out of the batch as record-oriented rows.
  pub fn into_row_li(mut self) -> Vec<DataRow> {
    let start = self.cursor.min(self.len);
    let row_len = self.len.saturating_sub(start);
    let col_cnt = self.col_li.len();
    let col_li = take(&mut self.col_li);
    self.len = 0;
    self.cursor = 0;
    if col_cnt == 0 {
      return vec![Vec::new(); row_len];
    }
    let mut out: Vec<DataRow> = (0..row_len).map(|_| Vec::with_capacity(col_cnt)).collect();
    for col in col_li {
      for (row, value) in out.iter_mut().zip(col.into_iter().skip(start)) {
        row.push(value);
      }
    }
    out
  }

  /// Appends one row after validating its width.
  pub fn push_row(&mut self, row: DataRow) -> Result<()> {
    if row.len() != self.col_ty.len() {
      return Err(Error::RowWidth);
    }
    for (col, value) in self.col_li.iter_mut().zip(row) {
      col.push(value);
    }
    self.len = self.len.saturating_add(1);
    Ok(())
  }

  /// Replaces the schema of an empty batch.
  pub fn set_schema(&mut self, col_ty: Vec<SqlType>) -> Result<()> {
    if !self.is_empty() {
      return Err(Error::Invalid(
        "cannot change the schema of a non-empty batch",
      ));
    }
    self.col_li = (0..col_ty.len()).map(|_| Vec::new()).collect();
    self.len = 0;
    self.cursor = 0;
    self.col_ty = col_ty;
    Ok(())
  }

  /// Keeps only rows for which `keep` returns true, preserving order.
  pub fn retain<F: FnMut(usize, &[OwnedDatum]) -> bool>(&mut self, mut keep: F) {
    let live = self.row_len();
    let start = self.cursor.min(self.len);
    let mut kept = Vec::with_capacity(live);
    for row in 0..live {
      let value_li: DataRow = self
        .col_li
        .iter()
        .map(|col| {
          col
            .get(start.saturating_add(row))
            .cloned()
            .unwrap_or(OwnedDatum::Null)
        })
        .collect();
      if keep(row, &value_li) {
        kept.push(start.saturating_add(row));
      }
    }
    let mut col_li: Vec<Vec<OwnedDatum>> = (0..self.col_li.len())
      .map(|_| Vec::with_capacity(kept.len()))
      .collect();
    for index in kept.iter().copied() {
      for (col, out) in self.col_li.iter_mut().zip(&mut col_li) {
        if let Some(value) = col.get_mut(index) {
          out.push(replace(value, OwnedDatum::Null));
        }
      }
    }
    self.col_li = col_li;
    self.len = kept.len();
    self.cursor = 0;
  }

  /// Truncates the batch to `row_len` live rows.
  pub fn truncate(&mut self, row_len: usize) {
    let target = self.cursor.saturating_add(row_len).min(self.len);
    for col in &mut self.col_li {
      col.truncate(target);
    }
    self.len = target;
  }

  /// Splits off at most `row_cnt` leading rows into a new batch.
  pub fn split_off_front(&mut self, row_cnt: usize) -> Result<Option<Self>> {
    let live = self.row_len();
    if row_cnt == 0 || live == 0 {
      return Ok(None);
    }
    let take_cnt = row_cnt.min(live);
    let col_ty = self.col_ty.clone();
    let start = self.cursor;
    let end = start.saturating_add(take_cnt);
    if take_cnt == live {
      let col_li = take(&mut self.col_li);
      self.len = 0;
      self.cursor = 0;
      return Ok(Some(Self {
        col_ty,
        col_li,
        len: end,
        cursor: start,
      }));
    }
    let mut head_col_li = Vec::with_capacity(self.col_li.len());
    for col in &mut self.col_li {
      let tail = col.split_off(end);
      let head = col.split_off(start);
      *col = tail;
      head_col_li.push(head);
    }
    self.len = self.len.saturating_sub(end);
    self.cursor = 0;
    Ok(Some(Self {
      col_ty,
      col_li: head_col_li,
      len: take_cnt,
      cursor: 0,
    }))
  }
}

impl PartialEq for DataChunk {
  fn eq(&self, other: &Self) -> bool {
    self.col_ty == other.col_ty
      && self.row_len() == other.row_len()
      && (0..self.col_ty.len()).all(|col| self.col_slice(col) == other.col_slice(col))
  }
}

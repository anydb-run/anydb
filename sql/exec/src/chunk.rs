//! Typed columnar micro-batches exchanged by the pull executor.
//!
//! One [`ColumnVec`] per output column keeps fixed-width scalars in a
//! contiguous native array and variable-width values in one byte buffer with a
//! `u32` offset array, so a whole lane is cache-resident and the per-scalar
//! tagged-enum overhead disappears. Nulls live in a compact bitmap per column.
//! A batch carries an active [`SelVec`] over its physical rows, letting a
//! filter mask a batch without copying column data.
//!
//! The layout mirrors `anydb_base::ColumnChunk`; its constructor is crate
//! private, so the executor owns the equivalent buffer here while reusing the
//! shared [`SelVec`] selection and [`Datum`] scalar representation.

use core::mem::take;

use anydb_base::{Datum, OwnedDatum, SelVec, SqlType};

use crate::error::{Error, Result};

mod column;
pub(crate) use column::ColumnVec;
use column::WORD_BIT;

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

/// One columnar batch bound by [`DEFAULT_CHUNK_ROW_CNT`].
///
/// Physical column buffers are indexed through the active [`SelVec`], so a
/// filter only rewrites the selection and leaves every value lane untouched.
/// `row_len` reports the number of selected rows.
#[derive(Debug, Clone, Default)]
pub struct DataChunk {
  /// Declared output types, one per column.
  pub col_ty: Vec<SqlType>,
  /// One typed lane per column.
  col_li: Vec<ColumnVec>,
  /// Physical rows stored in every lane.
  row_cnt: usize,
  /// Active selection over the physical rows.
  sel: SelVec,
  /// Materialized physical indices of the active selection.
  sel_row_li: Vec<u32>,
}

impl DataChunk {
  /// Creates an empty batch with the given schema.
  pub fn new(col_ty: Vec<SqlType>) -> Self {
    let col_li = col_ty.iter().copied().map(ColumnVec::new).collect();
    Self {
      col_ty,
      col_li,
      row_cnt: 0,
      sel: SelVec::All,
      sel_row_li: Vec::new(),
    }
  }

  /// Creates a zero-width batch that still counts `row_cnt` rows.
  pub fn with_row_cnt(col_ty: Vec<SqlType>, row_cnt: usize) -> Result<Self> {
    if !col_ty.is_empty() {
      return Err(Error::Invalid(
        "a physical row count requires a zero-width schema",
      ));
    }
    Ok(Self {
      col_ty,
      col_li: Vec::new(),
      row_cnt,
      sel: SelVec::All,
      sel_row_li: Vec::new(),
    })
  }

  /// Creates a batch from lanes already laid out by column.
  pub fn from_column(col_ty: Vec<SqlType>, col_li: Vec<Vec<OwnedDatum>>) -> Result<Self> {
    let row_cnt = col_li.first().map_or(0, Vec::len);
    if col_li.len() != col_ty.len() || col_li.iter().any(|col| col.len() != row_cnt) {
      return Err(Error::RowWidth);
    }
    let mut chunk = Self::new(col_ty);
    for (lane, value_li) in chunk.col_li.iter_mut().zip(col_li) {
      for value in value_li {
        lane.push_datum(value.as_datum())?;
      }
    }
    chunk.row_cnt = row_cnt;
    Ok(chunk)
  }

  /// Creates a batch from record-oriented rows.
  ///
  /// Only input decoders, spill readers and write paths that own a row at a
  /// time call this; operators exchange batches through [`DataChunk::select`].
  pub fn from_row_iter<I>(col_ty: Vec<SqlType>, row_li: I) -> Result<Self>
  where
    I: IntoIterator<Item = DataRow>,
  {
    let mut chunk = Self::new(col_ty);
    for row in row_li {
      chunk.push_row(row)?;
    }
    Ok(chunk)
  }

  /// Number of selected rows.
  #[inline]
  pub fn row_len(&self) -> usize {
    match self.sel {
      SelVec::All => self.row_cnt,
      SelVec::Mask(_) => self.sel_row_li.len(),
    }
  }

  /// Number of columns.
  #[inline]
  pub fn col_len(&self) -> usize {
    self.col_ty.len()
  }

  /// Whether the batch holds no selected row.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.row_len() == 0
  }

  /// Physical row behind one selected row.
  #[inline]
  fn physical_row(&self, row: usize) -> Option<usize> {
    match self.sel {
      SelVec::All => (row < self.row_cnt).then_some(row),
      SelVec::Mask(_) => self.sel_row_li.get(row).map(|value| *value as usize),
    }
  }

  /// Borrows one value by selected row and column.
  #[inline]
  pub fn datum(&self, row: usize, col: usize) -> Option<Datum<'_>> {
    let physical = self.physical_row(row)?;
    self.col_li.get(col)?.datum(physical)
  }

  /// Copies one value by selected row and column.
  #[inline]
  pub fn owned(&self, row: usize, col: usize) -> Option<OwnedDatum> {
    let physical = self.physical_row(row)?;
    self.col_li.get(col)?.owned(physical)
  }

  /// Renders one selected row into `out`, reusing its capacity.
  pub fn fill_row(&self, row: usize, out: &mut Vec<OwnedDatum>) {
    out.clear();
    for col in 0..self.col_li.len() {
      out.push(self.owned(row, col).unwrap_or(OwnedDatum::Null));
    }
  }

  /// Materializes one selected row as a contiguous value list.
  pub fn row(&self, row: usize) -> Option<DataRow> {
    self.physical_row(row)?;
    let mut out = Vec::with_capacity(self.col_li.len());
    self.fill_row(row, &mut out);
    Some(out)
  }

  /// Iterates over the selected rows in order, rendering one at a time.
  pub fn row_iter(&self) -> impl Iterator<Item = DataRow> + '_ {
    (0..self.row_len()).map(|row| self.row(row).unwrap_or_default())
  }

  /// Gathers the selected rows at `row_li` into a new batch.
  pub fn select(&self, row_li: &[usize]) -> Result<Self> {
    let mut out = Self::new(self.col_ty.clone());
    for (col, lane) in self.col_li.iter().enumerate() {
      let target = out.col_li.get_mut(col).ok_or(Error::RowWidth)?;
      for &row in row_li {
        let physical = self
          .physical_row(row)
          .ok_or(Error::Invalid("chunk select index is out of range"))?;
        let value = lane
          .datum(physical)
          .ok_or(Error::Invalid("chunk select index is out of range"))?;
        target.push_datum(value)?;
      }
    }
    out.row_cnt = row_li.len();
    Ok(out)
  }

  /// Narrows the active selection to the logical rows marked in `mask`.
  ///
  /// Column buffers are never touched: the sparse index list moves the filter
  /// result through the pipeline without a data copy.
  pub fn select_mask(&mut self, mask: &[u64]) -> Result<()> {
    let row_cnt = self.row_len();
    if mask.len().saturating_mul(WORD_BIT) < row_cnt {
      return Err(Error::Invalid("selection mask is shorter than the batch"));
    }
    let mut selected = Vec::new();
    for row in 0..row_cnt {
      let word = mask.get(row / WORD_BIT).copied().unwrap_or(0);
      if word & (1_u64 << (row % WORD_BIT)) != 0
        && let Some(physical) = self.physical_row(row)
      {
        selected.push(physical as u32);
      }
    }
    self.apply_selected(selected);
    Ok(())
  }

  /// Installs an already resolved physical selection.
  fn apply_selected(&mut self, selected: Vec<u32>) {
    if selected.len() == self.row_cnt {
      self.sel = SelVec::All;
      self.sel_row_li = Vec::new();
      return;
    }
    let mut mask = vec![0u64; self.row_cnt.div_ceil(WORD_BIT)];
    for &row in &selected {
      let index = row as usize;
      if let Some(word) = mask.get_mut(index / WORD_BIT) {
        *word |= 1_u64 << (index % WORD_BIT);
      }
    }
    self.sel = SelVec::Mask(mask);
    self.sel_row_li = selected;
  }

  /// Appends every selected row of `other` after the current rows.
  ///
  /// The current selection is materialized first so an appended row can never
  /// fall outside the active selection.
  pub fn append(&mut self, other: &Self) -> Result<()> {
    if self.col_ty.len() != other.col_ty.len() {
      return Err(Error::RowWidth);
    }
    if !self.sel.is_all() {
      let row_li: Vec<usize> = (0..self.row_len()).collect();
      *self = self.select(&row_li)?;
    }
    let row_cnt = other.row_len();
    for (target, lane) in self.col_li.iter_mut().zip(&other.col_li) {
      for row in 0..row_cnt {
        let physical = other.physical_row(row).ok_or(Error::RowWidth)?;
        let value = lane.datum(physical).ok_or(Error::RowWidth)?;
        target.push_datum(value)?;
      }
    }
    self.row_cnt = self.row_cnt.saturating_add(row_cnt);
    Ok(())
  }

  /// Appends one all-null row.
  pub fn push_null_row(&mut self) {
    for lane in &mut self.col_li {
      lane.push_null();
    }
    self.row_cnt = self.row_cnt.saturating_add(1);
  }

  /// Appends one owning row without an intermediate width check per column.
  pub fn push_owned_li(&mut self, value_li: &[OwnedDatum]) -> Result<()> {
    if value_li.len() != self.col_li.len() {
      return Err(Error::RowWidth);
    }
    for (lane, value) in self.col_li.iter_mut().zip(value_li) {
      lane.push_datum(value.as_datum())?;
    }
    self.row_cnt = self.row_cnt.saturating_add(1);
    Ok(())
  }

  /// Appends one row after validating its width.
  pub fn push_row(&mut self, row: DataRow) -> Result<()> {
    if row.len() != self.col_li.len() {
      return Err(Error::RowWidth);
    }
    for (lane, value) in self.col_li.iter_mut().zip(row) {
      lane.push_datum(value.as_datum())?;
    }
    self.row_cnt = self.row_cnt.saturating_add(1);
    Ok(())
  }

  /// Replaces the schema of an empty batch.
  pub fn set_schema(&mut self, col_ty: Vec<SqlType>) -> Result<()> {
    if self.row_len() != 0 {
      return Err(Error::Invalid(
        "cannot change the schema of a non-empty batch",
      ));
    }
    self.col_li = col_ty.iter().copied().map(ColumnVec::new).collect();
    self.row_cnt = 0;
    self.sel = SelVec::All;
    self.sel_row_li.clear();
    self.col_ty = col_ty;
    Ok(())
  }

  /// Keeps only rows for which `keep` returns true, preserving order.
  pub fn retain<F: FnMut(usize, &[OwnedDatum]) -> bool>(&mut self, mut keep: F) -> Result<()> {
    let row_cnt = self.row_len();
    let col_len = self.col_li.len();
    let mut mask = vec![0u64; row_cnt.div_ceil(WORD_BIT)];
    let mut value_li = vec![OwnedDatum::Null; col_len];
    for row in 0..row_cnt {
      self.fill_row(row, &mut value_li);
      if keep(row, &value_li)
        && let Some(word) = mask.get_mut(row / WORD_BIT)
      {
        *word |= 1_u64 << (row % WORD_BIT);
      }
    }
    self.select_mask(&mask)
  }

  /// Truncates the batch to `row_len` selected rows.
  pub fn truncate(&mut self, row_len: usize) {
    if let SelVec::All = self.sel {
      let target = row_len.min(self.row_cnt);
      for lane in &mut self.col_li {
        lane.truncate(target);
      }
      self.row_cnt = target;
      return;
    }
    self.sel_row_li.truncate(row_len);
    let selected = self.sel_row_li.clone();
    self.apply_selected(selected);
  }

  /// Splits off at most `row_cnt` leading selected rows into a new batch.
  pub fn split_off_front(&mut self, row_cnt: usize) -> Result<Option<Self>> {
    let live = self.row_len();
    if row_cnt == 0 || live == 0 {
      return Ok(None);
    }
    let take_cnt = row_cnt.min(live);
    let mut head = Self::new(self.col_ty.clone());
    if let SelVec::All = self.sel {
      for (target, lane) in head.col_li.iter_mut().zip(&mut self.col_li) {
        *target = lane.split_off_front(take_cnt);
      }
      head.row_cnt = take_cnt;
      self.row_cnt -= take_cnt;
      return Ok(Some(head));
    }
    for (col, lane) in self.col_li.iter().enumerate() {
      let target = head.col_li.get_mut(col).ok_or(Error::RowWidth)?;
      for row in 0..take_cnt {
        let physical = self.physical_row(row).ok_or(Error::RowWidth)?;
        let value = lane.datum(physical).ok_or(Error::RowWidth)?;
        target.push_datum(value)?;
      }
    }
    head.row_cnt = take_cnt;
    self.sel_row_li.drain(..take_cnt);
    let selected = self.sel_row_li.clone();
    self.apply_selected(selected);
    Ok(Some(head))
  }
}

impl PartialEq for DataChunk {
  fn eq(&self, other: &Self) -> bool {
    if self.col_ty != other.col_ty || self.row_len() != other.row_len() {
      return false;
    }
    (0..self.row_len())
      .all(|row| (0..self.col_ty.len()).all(|col| self.owned(row, col) == other.owned(row, col)))
  }
}

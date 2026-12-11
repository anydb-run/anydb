//! Typed columnar micro-batches exchanged by the pull executor.
//!
//! One [`ColumnVec`] per output column keeps fixed-width scalars in a
//! contiguous native array and variable-width values in one byte buffer with a
//! `u32` offset array, so a whole lane is cache-resident and the per-scalar
//! tagged-enum overhead disappears. Nulls live in a compact bitmap per column.
//! A batch carries an optional sparse selection over its physical rows, letting
//! a filter mask a batch without copying column data.
//!
//! The layout mirrors `anydb_base::ColumnChunk`; its constructor is crate
//! private, so the executor owns the equivalent buffer here while reusing the
//! shared [`Datum`] scalar representation.

use core::mem::{size_of, take};

use anydb_base::{Datum, OwnedDatum, SqlType};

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
/// Physical column buffers are indexed through the active selection, so a
/// filter only rewrites the selection and leaves every value lane untouched.
/// `row_len` reports the number of selected rows.
#[derive(Debug, Clone, Default)]
pub struct DataChunk {
  /// Declared output types, one per column.
  col_ty: Vec<SqlType>,
  /// One typed lane per column.
  col_li: Vec<ColumnVec>,
  /// Physical rows stored in every lane.
  row_cnt: usize,
  /// Physical indices of the active sparse selection; `None` selects every row.
  sel_row_li: Option<Vec<u32>>,
}

impl DataChunk {
  /// Creates an empty batch with the given schema.
  pub fn new(col_ty: Vec<SqlType>) -> Self {
    let col_li = col_ty.iter().copied().map(ColumnVec::new).collect();
    Self {
      col_ty,
      col_li,
      row_cnt: 0,
      sel_row_li: None,
    }
  }

  /// Creates an empty batch whose lanes reserve `row_cnt` slots each.
  pub(crate) fn with_lane_capacity(col_ty: Vec<SqlType>, row_cnt: usize) -> Self {
    let col_li = col_ty
      .iter()
      .copied()
      .map(|ty| ColumnVec::with_capacity(ty, row_cnt))
      .collect();
    Self {
      col_ty,
      col_li,
      row_cnt: 0,
      sel_row_li: None,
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
      sel_row_li: None,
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

  /// Declared output types, one per column.
  #[inline]
  pub fn col_ty(&self) -> &[SqlType] {
    &self.col_ty
  }

  /// Replaces the declared schema after checking every lane keeps its type.
  pub fn set_col_ty(&mut self, col_ty: Vec<SqlType>) -> Result<()> {
    if col_ty.len() != self.col_li.len() {
      return Err(Error::RowWidth);
    }
    if self
      .col_li
      .iter()
      .zip(&col_ty)
      .any(|(lane, ty)| lane.ty() != *ty)
    {
      return Err(Error::Invalid("chunk column type does not match its lane"));
    }
    self.col_ty = col_ty;
    Ok(())
  }

  /// Number of selected rows.
  #[inline]
  pub fn row_len(&self) -> usize {
    match &self.sel_row_li {
      None => self.row_cnt,
      Some(row_li) => row_li.len(),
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
    match &self.sel_row_li {
      None => (row < self.row_cnt).then_some(row),
      Some(row_li) => row_li.get(row).map(|index| *index as usize),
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
  ///
  /// Every index is validated before any lane is written, so a zero-width
  /// projection cannot fabricate rows from out-of-range indices.
  pub fn select(&self, row_li: &[usize]) -> Result<Self> {
    let mut physical_li = Vec::with_capacity(row_li.len());
    for &row in row_li {
      physical_li.push(
        self
          .physical_row(row)
          .ok_or(Error::Invalid("chunk select index is out of range"))?,
      );
    }
    let mut out = Self::new(self.col_ty.clone());
    for (col, lane) in self.col_li.iter().enumerate() {
      let target = out.col_li.get_mut(col).ok_or(Error::RowWidth)?;
      for &physical in &physical_li {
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
    let mut selected_li = Vec::new();
    for row in 0..row_cnt {
      let word = mask.get(row / WORD_BIT).copied().unwrap_or(0);
      if word & (1_u64 << (row % WORD_BIT)) != 0 {
        let physical = self
          .physical_row(row)
          .ok_or(Error::Invalid("selection row is out of range"))?;
        selected_li.push(u32::try_from(physical).map_err(|_| Error::ChunkOverflow)?);
      }
    }
    self.apply_selected(selected_li);
    Ok(())
  }

  /// Installs an already resolved physical selection.
  fn apply_selected(&mut self, selected_li: Vec<u32>) {
    if selected_li.len() == self.row_cnt {
      self.sel_row_li = None;
    } else {
      self.sel_row_li = Some(selected_li);
    }
  }

  /// Appends every selected row of `other` after the current rows.
  ///
  /// A sparse current batch keeps its selection and admits every appended
  /// physical row, so an appended row can never fall outside the selection.
  pub fn append(&mut self, other: &Self) -> Result<()> {
    if self.col_li.len() != other.col_li.len() {
      return Err(Error::RowWidth);
    }
    let row_cnt = other.row_len();
    let base = self.row_cnt;
    let mut appended_index_li = Vec::new();
    if self.sel_row_li.is_some() {
      appended_index_li.reserve(row_cnt);
      for row in base..base.saturating_add(row_cnt) {
        appended_index_li.push(u32::try_from(row).map_err(|_| Error::ChunkOverflow)?);
      }
    }
    for (target, lane) in self.col_li.iter().zip(&other.col_li) {
      for row in 0..row_cnt {
        let physical = other.physical_row(row).ok_or(Error::RowWidth)?;
        let value = lane.datum(physical).ok_or(Error::RowWidth)?;
        target.check_push(value)?;
      }
    }
    for (target, lane) in self.col_li.iter_mut().zip(&other.col_li) {
      for row in 0..row_cnt {
        let physical = other.physical_row(row).ok_or(Error::RowWidth)?;
        let value = lane.datum(physical).ok_or(Error::RowWidth)?;
        target.push_datum(value)?;
      }
    }
    if let Some(row_li) = self.sel_row_li.as_mut() {
      row_li.extend_from_slice(&appended_index_li);
    }
    self.row_cnt = base.saturating_add(row_cnt);
    Ok(())
  }

  /// Appends one all-null row.
  pub fn push_null_row(&mut self) -> Result<()> {
    let new_index = self.next_selected_index()?;
    for lane in &self.col_li {
      lane.check_push(Datum::Null)?;
    }
    for lane in &mut self.col_li {
      lane.push_null()?;
    }
    self.commit_appended_row(new_index);
    Ok(())
  }

  /// Appends one owning row without an intermediate width check per column.
  pub fn push_owned_li(&mut self, value_li: &[OwnedDatum]) -> Result<()> {
    if value_li.len() != self.col_li.len() {
      return Err(Error::RowWidth);
    }
    let new_index = self.next_selected_index()?;
    for (lane, value) in self.col_li.iter().zip(value_li) {
      lane.check_push(value.as_datum())?;
    }
    for (lane, value) in self.col_li.iter_mut().zip(value_li) {
      lane.push_datum(value.as_datum())?;
    }
    self.commit_appended_row(new_index);
    Ok(())
  }

  /// Appends one row after validating its width.
  pub fn push_row(&mut self, row: DataRow) -> Result<()> {
    if row.len() != self.col_li.len() {
      return Err(Error::RowWidth);
    }
    let new_index = self.next_selected_index()?;
    for (lane, value) in self.col_li.iter().zip(&row) {
      lane.check_push(value.as_datum())?;
    }
    for (lane, value) in self.col_li.iter_mut().zip(&row) {
      lane.push_datum(value.as_datum())?;
    }
    self.commit_appended_row(new_index);
    Ok(())
  }

  /// Appends one projected cell while filling a newly allocated batch.
  pub(crate) fn push_cell(&mut self, col: usize, value: Datum<'_>) -> Result<()> {
    self
      .col_li
      .get_mut(col)
      .ok_or(Error::RowWidth)?
      .push_datum(value)
  }

  /// Publishes the physical row count of a batch filled through [`Self::push_cell`].
  pub(crate) fn finish_row_cnt(&mut self, row_cnt: usize) {
    self.row_cnt = row_cnt;
    self.sel_row_li = None;
  }

  /// Physical index a sparse selection must admit for the next appended row.
  fn next_selected_index(&self) -> Result<Option<u32>> {
    if self.sel_row_li.is_some() {
      Ok(Some(
        u32::try_from(self.row_cnt).map_err(|_| Error::ChunkOverflow)?,
      ))
    } else {
      Ok(None)
    }
  }

  /// Commits one appended physical row and its sparse-selection index.
  fn commit_appended_row(&mut self, new_index: Option<u32>) {
    if let Some(index) = new_index
      && let Some(row_li) = self.sel_row_li.as_mut()
    {
      row_li.push(index);
    }
    self.row_cnt = self.row_cnt.saturating_add(1);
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
    self.sel_row_li = None;
    self.col_ty = col_ty;
    Ok(())
  }

  /// Keeps only rows for which `keep` returns true, preserving order.
  pub fn retain<F: FnMut(usize, &[OwnedDatum]) -> bool>(&mut self, mut keep: F) -> Result<()> {
    let row_cnt = self.row_len();
    let mut value_li = vec![OwnedDatum::Null; self.col_li.len()];
    let mut selected_li = Vec::new();
    for row in 0..row_cnt {
      self.fill_row(row, &mut value_li);
      if keep(row, &value_li) {
        let physical = self
          .physical_row(row)
          .ok_or(Error::Invalid("chunk retain index is out of range"))?;
        selected_li.push(u32::try_from(physical).map_err(|_| Error::ChunkOverflow)?);
      }
    }
    self.apply_selected(selected_li);
    Ok(())
  }

  /// Truncates the batch to `row_len` selected rows.
  pub fn truncate(&mut self, row_len: usize) {
    if self.sel_row_li.is_none() {
      let target = row_len.min(self.row_cnt);
      for lane in &mut self.col_li {
        lane.truncate(target);
      }
      self.row_cnt = target;
      return;
    }
    if let Some(row_li) = self.sel_row_li.as_mut() {
      row_li.truncate(row_len);
    }
    if self
      .sel_row_li
      .as_ref()
      .is_some_and(|row_li| row_li.len() == self.row_cnt)
    {
      self.sel_row_li = None;
    }
  }

  /// Splits off at most `row_cnt` leading selected rows into a new batch.
  pub fn split_off_front(&mut self, row_cnt: usize) -> Result<Option<Self>> {
    let live = self.row_len();
    if row_cnt == 0 || live == 0 {
      return Ok(None);
    }
    let take_cnt = row_cnt.min(live);
    let mut head = Self::new(self.col_ty.clone());
    if self.sel_row_li.is_none() {
      for (target, lane) in head.col_li.iter_mut().zip(&mut self.col_li) {
        *target = lane.split_off_front(take_cnt)?;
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
    if let Some(row_li) = self.sel_row_li.as_mut() {
      row_li.drain(..take_cnt);
    }
    if self
      .sel_row_li
      .as_ref()
      .is_some_and(|row_li| row_li.len() == self.row_cnt)
    {
      self.sel_row_li = None;
    }
    Ok(Some(head))
  }

  /// Bytes retained by the column lanes and the sparse selection.
  pub fn byte_len(&self) -> usize {
    self
      .col_li
      .iter()
      .map(ColumnVec::byte_len)
      .fold(0usize, usize::saturating_add)
      .saturating_add(
        self
          .sel_row_li
          .as_ref()
          .map_or(0, |row_li| row_li.len().saturating_mul(size_of::<u32>())),
      )
  }

  /// Borrows the contiguous `int8` values of one physical column.
  #[inline]
  pub fn i64_lane(&self, col: usize) -> Option<&[i64]> {
    self.col_li.get(col)?.i64_lane()
  }

  /// Borrows the byte payload of one physical variable-width column.
  #[inline]
  pub fn byte_buf(&self, col: usize) -> Option<&[u8]> {
    self.col_li.get(col)?.byte_buf()
  }

  /// Borrows the offset table of one physical variable-width column.
  #[inline]
  pub fn byte_off_li(&self, col: usize) -> Option<&[u32]> {
    self.col_li.get(col)?.byte_off_li()
  }

  /// Borrows the null bitmap words of one physical column.
  #[inline]
  pub fn null_word_li(&self, col: usize) -> Option<&[u64]> {
    self.col_li.get(col)?.null_word_li()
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

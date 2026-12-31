//! Read-only [`ColumnView`] implementation for [`DataChunk`].
//!
//! The vector kernel only needs lanes, null words and the selection mapping, so
//! the writable container exposes those through this separate module.

use core::mem::{size_of, take};

use anydb_base::{ColumnView, OwnedDatum, SqlDecimal, TextLane};
use anydb_spi_type::SqlType;

use super::{DEFAULT_CHUNK_ROW_CNT, DataChunk, DataRow};

/// Heap bytes retained by one materialized row, including its vector header.
pub(crate) fn row_work_mem_byte(row: &[OwnedDatum]) -> usize {
  let heap = row.iter().fold(0usize, |used, value| {
    used.saturating_add(match value {
      OwnedDatum::Text(v) => v.len(),
      OwnedDatum::Bytea(v) => v.len(),
      OwnedDatum::Jsonb(v) => v.as_bytes().len(),
      OwnedDatum::Array(v) => v.as_bytes().len(),
      OwnedDatum::Vector(v) => v.len().saturating_mul(4),
      OwnedDatum::Bit(v) => v.as_bytes().len(),
      OwnedDatum::TsVector(v) => v.as_bytes().len(),
      OwnedDatum::TsQuery(v) => v.as_bytes().len(),
      OwnedDatum::Numeric(SqlDecimal::Big(_)) => 64,
      _ => 0,
    })
  });
  row
    .len()
    .saturating_mul(size_of::<OwnedDatum>())
    .saturating_add(24)
    .saturating_add(heap)
}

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

impl ColumnView for DataChunk {
  #[inline]
  fn row_len(&self) -> usize {
    DataChunk::row_len(self)
  }

  #[inline]
  fn col_len(&self) -> usize {
    self.col_li.len()
  }

  #[inline]
  fn col_ty(&self, col: usize) -> Option<SqlType> {
    self.col_ty.get(col).copied()
  }

  fn is_null(&self, col: usize, row: usize) -> bool {
    let Some(physical) = DataChunk::physical_row(self, row) else {
      return true;
    };
    self
      .col_li
      .get(col)
      .is_none_or(|lane| lane.is_null(physical))
  }

  #[inline]
  fn physical_row(&self, row: usize) -> Option<usize> {
    DataChunk::physical_row(self, row)
  }

  #[inline]
  fn is_dense(&self) -> bool {
    self.sel_row_li.is_none()
  }

  fn i32_lane(&self, col: usize) -> Option<&[i32]> {
    self.col_li.get(col)?.i32_lane()
  }

  fn i64_lane(&self, col: usize) -> Option<&[i64]> {
    self.col_li.get(col)?.i64_lane()
  }

  fn f32_lane(&self, col: usize) -> Option<&[f32]> {
    self.col_li.get(col)?.f32_lane()
  }

  fn f64_lane(&self, col: usize) -> Option<&[f64]> {
    self.col_li.get(col)?.f64_lane()
  }

  fn decimal64_lane(&self, col: usize) -> Option<(&[i64], i16)> {
    self.col_li.get(col)?.decimal64_lane()
  }

  fn decimal128_lane(&self, col: usize) -> Option<(&[i128], i16)> {
    self.col_li.get(col)?.decimal128_lane()
  }

  fn date_lane(&self, col: usize) -> Option<&[i32]> {
    self.col_li.get(col)?.date_lane()
  }

  fn text_lane(&self, col: usize) -> Option<TextLane<'_>> {
    self.col_li.get(col)?.text_lane()
  }

  fn bool_at(&self, col: usize, row: usize) -> Option<bool> {
    let physical = DataChunk::physical_row(self, row)?;
    self.col_li.get(col)?.bool_at(physical)
  }

  fn null_word_li(&self, col: usize) -> Option<&[u64]> {
    self.col_li.get(col)?.null_word_li()
  }
}

//! Read-only [`ColumnView`] implementation for [`DataChunk`].
//!
//! The vector kernel only needs lanes, null words and the selection mapping, so
//! the writable container exposes those through this separate module.

use anydb_base::{ColumnView, SqlType, TextLane};

use super::DataChunk;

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

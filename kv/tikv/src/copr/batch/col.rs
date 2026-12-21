//! Columnar zero-copy accessors and conversion helpers on [`CoprBatch`].

use anydb_base::SqlDecimal;

use super::{CoprBatch, CoprValue};
use crate::{
  copr::columnar::{CoprColumnChunk, CoprColumnData},
  error::{KvError, KvResult},
};

/// Contiguous byte buffer and its `u32` row offset table.
type VarByteSlice<'a> = (&'a [u8], &'a [u32]);
/// Contiguous `f32` buffer and its `u32` row offset table.
type VarF32Slice<'a> = (&'a [f32], &'a [u32]);

impl CoprBatch {
  /// Whether this batch holds compact columnar storage instead of `value_li`.
  #[inline]
  pub fn is_columnar(&self) -> bool {
    self.col_chunk.is_some()
  }

  /// Borrows the TiKV-convention null bitmap (`bit == 0` is `NULL`) of column `col`.
  #[inline]
  pub fn col_null_bitmap(&self, col: usize) -> Option<&[u8]> {
    self.col_chunk.as_ref()?.col(col)?.null_bitmap()
  }

  /// Whether cell `(col, row)` in a columnar batch is `NULL`.
  #[inline]
  pub fn col_is_null(&self, col: usize, row: usize) -> bool {
    self
      .col_chunk
      .as_ref()
      .and_then(|chunk| chunk.col(col))
      .is_some_and(|data| data.is_null(row))
  }

  /// Borrows a contiguous signed 64-bit integer / date / timestamp / duration column slice.
  #[inline]
  pub fn col_i64_slice(&self, col: usize) -> Option<&[i64]> {
    match self.col_chunk.as_ref()?.col(col)? {
      CoprColumnData::Int { value_li, .. } => Some(value_li),
      _ => None,
    }
  }

  /// Borrows a contiguous unsigned 64-bit integer column slice.
  #[inline]
  pub fn col_u64_slice(&self, col: usize) -> Option<&[u64]> {
    match self.col_chunk.as_ref()?.col(col)? {
      CoprColumnData::Uint { value_li, .. } => Some(value_li),
      _ => None,
    }
  }

  /// Borrows a contiguous 32-bit float column slice.
  #[inline]
  pub fn col_f32_slice(&self, col: usize) -> Option<&[f32]> {
    match self.col_chunk.as_ref()?.col(col)? {
      CoprColumnData::Float4 { value_li, .. } => Some(value_li),
      _ => None,
    }
  }

  /// Borrows a contiguous 64-bit float column slice.
  #[inline]
  pub fn col_f64_slice(&self, col: usize) -> Option<&[f64]> {
    match self.col_chunk.as_ref()?.col(col)? {
      CoprColumnData::Float8 { value_li, .. } => Some(value_li),
      _ => None,
    }
  }

  /// Borrows a contiguous exact `SqlDecimal` column slice.
  #[inline]
  pub fn col_decimal_slice(&self, col: usize) -> Option<&[SqlDecimal]> {
    match self.col_chunk.as_ref()?.col(col)? {
      CoprColumnData::Decimal { value_li, .. } => Some(value_li),
      _ => None,
    }
  }

  /// Borrows a fixed-scale 64-bit decimal coefficient slice and its scale.
  #[inline]
  pub fn col_decimal64_slice(&self, col: usize) -> Option<(&[i64], i16)> {
    match self.col_chunk.as_ref()?.col(col)? {
      CoprColumnData::Decimal64 {
        value_li, scale, ..
      } => Some((value_li, *scale)),
      _ => None,
    }
  }

  /// Borrows a fixed-scale 128-bit decimal coefficient slice and its scale.
  #[inline]
  pub fn col_decimal128_slice(&self, col: usize) -> Option<(&[i128], i16)> {
    match self.col_chunk.as_ref()?.col(col)? {
      CoprColumnData::Decimal128 {
        value_li, scale, ..
      } => Some((value_li, *scale)),
      _ => None,
    }
  }

  /// Borrows a validated UTF-8 text column buffer and its `u32` row offset table.
  #[inline]
  pub fn col_text_buf(&self, col: usize) -> Option<VarByteSlice<'_>> {
    match self.col_chunk.as_ref()?.col(col)? {
      CoprColumnData::Text {
        byte_li, off_li, ..
      } => Some((byte_li, off_li)),
      _ => None,
    }
  }

  /// Borrows a raw binary (`bytea` / `json`) column buffer and its `u32` row offset table.
  #[inline]
  pub fn col_bytea_buf(&self, col: usize) -> Option<VarByteSlice<'_>> {
    match self.col_chunk.as_ref()?.col(col)? {
      CoprColumnData::Bytea {
        byte_li, off_li, ..
      } => Some((byte_li, off_li)),
      _ => None,
    }
  }

  /// Borrows a flattened `VectorFloat32` element buffer and its `u32` element offset table.
  #[inline]
  pub fn col_vector_buf(&self, col: usize) -> Option<VarF32Slice<'_>> {
    match self.col_chunk.as_ref()?.col(col)? {
      CoprColumnData::Vector {
        value_li, off_li, ..
      } => Some((value_li, off_li)),
      _ => None,
    }
  }

  /// Reads one cell as an owned [`CoprValue`] regardless of storage layout.
  #[inline]
  pub fn col_value(&self, col: usize, row: usize) -> Option<CoprValue> {
    if let Some(chunk) = self.col_chunk.as_ref() {
      return chunk.get_value(col, row);
    }
    let idx = row.checked_mul(self.col_cnt)?.checked_add(col)?;
    self.value_li.get(idx).cloned()
  }

  /// Appends one decoded columnar chunk and its optional row handle metadata.
  pub(crate) fn append_column_chunk(
    &mut self,
    chunk: CoprColumnChunk,
    handle_buf: Vec<u8>,
    handle_off: Vec<u32>,
  ) -> KvResult<()> {
    let incoming_rows = chunk.row_cnt();
    let incoming_cols = chunk.col_cnt();
    if self.row_cnt() == 0 && self.col_chunk.is_none() && self.value_li.is_empty() {
      self.set_col_cnt(incoming_cols)?;
      self.col_chunk = Some(chunk);
      self.handle_buf = handle_buf;
      self.handle_off = handle_off;
      self.row_cache.take();
      return Ok(());
    }
    if self.col_chunk.is_some() {
      let existing_has_handle = !self.handle_off.is_empty();
      let incoming_has_handle = !handle_off.is_empty();
      if existing_has_handle || incoming_has_handle {
        self.merge_handles_for_append(
          self.row_cnt(),
          incoming_rows,
          &handle_buf,
          &handle_off,
        )?;
      }
      if let Some(dst) = self.col_chunk.as_mut() {
        dst.append(chunk)?;
      }
      self.row_cache.take();
      return Ok(());
    }
    // Mixed row-major + columnar chunk inside one response: materialize the
    // incoming chunk so both share the flat row-major layout.
    let incoming_values = chunk.materialize_row_major();
    self.merge_handles_for_append(self.row_cnt(), incoming_rows, &handle_buf, &handle_off)?;
    self.value_li.extend(incoming_values);
    Ok(())
  }

  /// Converts a columnar batch into row-major `value_li` when a legacy writer mutates it.
  pub(super) fn ensure_row_major(&mut self) -> KvResult<()> {
    let Some(chunk) = self.col_chunk.take() else {
      return Ok(());
    };
    let row_cnt = chunk.row_cnt();
    let materialized = match self.row_cache.take() {
      Some(cached) => cached,
      None => chunk.materialize_row_major(),
    };
    if self.handle_off.is_empty() && row_cnt > 0 {
      self.handle_off = vec![0; row_cnt.saturating_add(1)];
      self.handle_buf.clear();
    }
    self.value_li = materialized;
    Ok(())
  }

  /// Merges handle offset tables when appending `incoming_rows` rows.
  pub(super) fn merge_handles_for_append(
    &mut self,
    existing_rows: usize,
    incoming_rows: usize,
    incoming_buf: &[u8],
    incoming_off: &[u32],
  ) -> KvResult<()> {
    if incoming_rows == 0 {
      return Ok(());
    }
    if self.handle_off.is_empty() && existing_rows > 0 {
      self.handle_off = vec![0; existing_rows.saturating_add(1)];
    }
    if incoming_off.is_empty() {
      let cur = u32::try_from(self.handle_buf.len())
        .map_err(|_| KvError::Coprocessor("batch handle buffer exceeds u32::MAX"))?;
      if self.handle_off.is_empty() {
        self.handle_off.push(0);
      }
      self
        .handle_off
        .resize(self.handle_off.len().saturating_add(incoming_rows), cur);
      return Ok(());
    }
    let base = u32::try_from(self.handle_buf.len())
      .map_err(|_| KvError::Coprocessor("batch handle buffer exceeds u32::MAX"))?;
    let total = self
      .handle_buf
      .len()
      .checked_add(incoming_buf.len())
      .ok_or(KvError::Coprocessor("batch handle buffer overflow"))?;
    u32::try_from(total)
      .map_err(|_| KvError::Coprocessor("batch handle buffer exceeds u32::MAX"))?;
    if self.handle_off.is_empty() {
      self.handle_off.push(0);
    }
    self.handle_buf.extend_from_slice(incoming_buf);
    self
      .handle_off
      .reserve(incoming_off.len().saturating_sub(1));
    for offset in incoming_off.iter().skip(1) {
      let shifted = offset
        .checked_add(base)
        .ok_or(KvError::Coprocessor("batch handle offset overflow"))?;
      self.handle_off.push(shifted);
    }
    Ok(())
  }
}

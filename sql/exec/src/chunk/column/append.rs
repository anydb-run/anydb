//! Dense column append and bulk coprocessor decimal ingest for [`ColumnVec`].

use anydb_base::{Datum, OwnedDatum, SqlDecimal};

use super::{
  ColumnVec,
  buf::{ByteBuf, FixedBuf, push_fixed_null},
  gather::push_byte_raw,
};
use crate::error::{Error, Result};

/// Checks one TiKV-convention null bitmap bit (`bit == 0` means `NULL`).
#[inline]
fn copr_bm_is_null(bm: &[u8], row: usize) -> bool {
  bm.get(row >> 3)
    .is_none_or(|byte| byte & (1_u8 << (row & 7)) == 0)
}

/// Appends `row_cnt` dense rows from matching fixed-width `Copy` lanes.
fn append_fixed_dense<T: Copy + Default>(
  dst: &mut FixedBuf<T>,
  src: &FixedBuf<T>,
  row_cnt: usize,
) -> Result<()> {
  let slice = src.value_li.get(..row_cnt).ok_or(Error::RowWidth)?;
  dst.value_li.reserve(row_cnt);
  if src.null_word_li().is_none() {
    dst.value_li.extend_from_slice(slice);
  } else {
    for (idx, &value) in slice.iter().enumerate() {
      if src.is_null(idx) {
        push_fixed_null(dst, T::default());
      } else {
        dst.value_li.push(value);
      }
    }
  }
  Ok(())
}

/// Appends `row_cnt` dense rows from matching `SqlDecimal` lanes.
fn append_decimal_dense(
  dst: &mut FixedBuf<SqlDecimal>,
  src: &FixedBuf<SqlDecimal>,
  row_cnt: usize,
) -> Result<()> {
  let slice = src.value_li.get(..row_cnt).ok_or(Error::RowWidth)?;
  dst.value_li.reserve(row_cnt);
  if src.null_word_li().is_none() {
    dst.value_li.extend_from_slice(slice);
  } else {
    for (idx, value) in slice.iter().enumerate() {
      if src.is_null(idx) {
        push_fixed_null(dst, SqlDecimal::from(0_i64));
      } else {
        dst.value_li.push(value.clone());
      }
    }
  }
  Ok(())
}

/// Appends `row_cnt` dense rows from matching variable-width byte lanes.
fn append_byte_dense(dst: &mut ByteBuf, src: &ByteBuf, row_cnt: usize) -> Result<()> {
  if src.null_word_li().is_none() {
    let end_off = src.off_li.get(row_cnt).copied().ok_or(Error::RowWidth)? as usize;
    let base = u32::try_from(dst.buf_li.len()).map_err(|_| Error::ChunkOverflow)?;
    let raw = src.buf_li.get(..end_off).ok_or(Error::RowWidth)?;
    dst.check_push(raw.len())?;
    dst.buf_li.extend_from_slice(raw);
    dst.off_li.reserve(row_cnt);
    for &off in src.off_li.get(1..=row_cnt).ok_or(Error::RowWidth)? {
      dst
        .off_li
        .push(base.checked_add(off).ok_or(Error::ChunkOverflow)?);
    }
    return Ok(());
  }
  dst.off_li.reserve(row_cnt);
  for idx in 0..row_cnt {
    if src.is_null(idx) {
      dst.push_null()?;
    } else {
      push_byte_raw(dst, src.slice(idx))?;
    }
  }
  Ok(())
}

impl ColumnVec {
  /// Bulk-appends a slice of coprocessor `SqlDecimal` values into this lane.
  pub(crate) fn push_decimal_slice(
    &mut self,
    window: &[SqlDecimal],
    start: usize,
    bitmap: Option<&[u8]>,
    numeric_scale: Option<u16>,
  ) -> Result<()> {
    let target_scale = numeric_scale.map(i64::from);
    if let Self::Decimal(buf) = self {
      buf.value_li.reserve(window.len());
      match (bitmap, target_scale) {
        (None, None) => buf.value_li.extend_from_slice(window),
        (None, Some(scale)) => {
          for dec in window {
            if !dec.is_finite() || dec.scale() == Some(scale) {
              buf.value_li.push(dec.clone());
            } else {
              buf.value_li.push(dec.round(scale));
            }
          }
        }
        (Some(bm), None) => {
          for (offset, dec) in window.iter().enumerate() {
            if copr_bm_is_null(bm, start.saturating_add(offset)) {
              push_fixed_null(buf, SqlDecimal::from(0_i64));
            } else {
              buf.value_li.push(dec.clone());
            }
          }
        }
        (Some(bm), Some(scale)) => {
          for (offset, dec) in window.iter().enumerate() {
            if copr_bm_is_null(bm, start.saturating_add(offset)) {
              push_fixed_null(buf, SqlDecimal::from(0_i64));
            } else if !dec.is_finite() || dec.scale() == Some(scale) {
              buf.value_li.push(dec.clone());
            } else {
              buf.value_li.push(dec.round(scale));
            }
          }
        }
      }
      return Ok(());
    }
    for (offset, dec) in window.iter().enumerate() {
      if bitmap.is_some_and(|bm| copr_bm_is_null(bm, start.saturating_add(offset))) {
        self.push_null()?;
      } else if target_scale.is_none_or(|scale| !dec.is_finite() || dec.scale() == Some(scale)) {
        self.push_datum(Datum::Numeric(dec))?;
      } else {
        let scaled =
          anydb_base::apply_numeric_scale(OwnedDatum::Numeric(dec.clone()), numeric_scale);
        self.push_datum(scaled.as_datum())?;
      }
    }
    Ok(())
  }

  /// Appends selected rows of `src` straight into `self` without `Datum` tagging.
  pub(crate) fn append_lane(
    &mut self,
    src: &Self,
    sel_li: Option<&[u32]>,
    row_cnt: usize,
  ) -> Result<()> {
    if row_cnt == 0 {
      return Ok(());
    }
    if let Some(sel) = sel_li {
      return self.gather_rows(src, sel.get(..row_cnt).ok_or(Error::RowWidth)?);
    }
    match (self, src) {
      (Self::Int1(dst), Self::Int1(src)) => append_fixed_dense(dst, src, row_cnt),
      (Self::Int2(dst), Self::Int2(src)) => append_fixed_dense(dst, src, row_cnt),
      (Self::Int4(dst), Self::Int4(src)) => append_fixed_dense(dst, src, row_cnt),
      (Self::Int8(dst), Self::Int8(src)) => append_fixed_dense(dst, src, row_cnt),
      (Self::Uint1(dst), Self::Uint1(src)) => append_fixed_dense(dst, src, row_cnt),
      (Self::Uint2(dst), Self::Uint2(src)) => append_fixed_dense(dst, src, row_cnt),
      (Self::Uint4(dst), Self::Uint4(src)) => append_fixed_dense(dst, src, row_cnt),
      (Self::Uint8(dst), Self::Uint8(src)) => append_fixed_dense(dst, src, row_cnt),
      (Self::Float4(dst), Self::Float4(src)) => append_fixed_dense(dst, src, row_cnt),
      (Self::Float8(dst), Self::Float8(src)) => append_fixed_dense(dst, src, row_cnt),
      (Self::Date(dst), Self::Date(src)) => append_fixed_dense(dst, src, row_cnt),
      (Self::Time(dst), Self::Time(src)) => append_fixed_dense(dst, src, row_cnt),
      (Self::Timestamp(dst), Self::Timestamp(src)) => append_fixed_dense(dst, src, row_cnt),
      (Self::Interval(dst), Self::Interval(src)) => append_fixed_dense(dst, src, row_cnt),
      (Self::Uuid(dst), Self::Uuid(src)) => append_fixed_dense(dst, src, row_cnt),
      (Self::Int128(dst), Self::Int128(src)) => append_fixed_dense(dst, src, row_cnt),
      (Self::Uint128(dst), Self::Uint128(src)) => append_fixed_dense(dst, src, row_cnt),
      (Self::TimeTz(dst), Self::TimeTz(src)) => append_fixed_dense(dst, src, row_cnt),
      (Self::Oid(dst), Self::Oid(src)) => append_fixed_dense(dst, src, row_cnt),
      (Self::Decimal(dst), Self::Decimal(src)) => append_decimal_dense(dst, src, row_cnt),
      (Self::Text(dst), Self::Text(src))
      | (Self::Bytea(dst), Self::Bytea(src))
      | (Self::Jsonb(dst), Self::Jsonb(src)) => append_byte_dense(dst, src, row_cnt),
      (Self::Owned(dst), Self::Owned(src)) => {
        let slice = src.value_li.get(..row_cnt).ok_or(Error::RowWidth)?;
        dst.value_li.extend_from_slice(slice);
        Ok(())
      }
      (dst, src) => {
        for row in 0..row_cnt {
          let value = src.datum(row).ok_or(Error::RowWidth)?;
          dst.push_datum(value)?;
        }
        Ok(())
      }
    }
  }
}

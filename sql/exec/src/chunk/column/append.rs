//! Dense column append helpers for [`ColumnVec`].

use core::{cell::OnceCell, mem::replace};

use anydb_base::SqlDecimal;

use super::{
  ColumnVec,
  buf::{ByteBuf, FixedBuf, push_fixed_null},
  gather::push_byte_raw,
};
use crate::error::{Error, Result};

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
      (
        Self::Decimal64 {
          buf: dst,
          scale: dst_scale,
          cache,
        },
        Self::Decimal64 {
          buf: src,
          scale: src_scale,
          ..
        },
      ) if *dst_scale == *src_scale || dst.len() == 0 => {
        if dst.len() == 0 {
          *dst_scale = *src_scale;
        }
        let result = append_fixed_dense(dst, src, row_cnt);
        cache.take();
        result
      }
      (
        Self::Decimal128 {
          buf: dst,
          scale: dst_scale,
          cache,
        },
        Self::Decimal128 {
          buf: src,
          scale: src_scale,
          ..
        },
      ) if *dst_scale == *src_scale || dst.len() == 0 => {
        if dst.len() == 0 {
          *dst_scale = *src_scale;
        }
        let result = append_fixed_dense(dst, src, row_cnt);
        cache.take();
        result
      }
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

impl ColumnVec {
  /// Appends a numeric value without boxing when a fixed-scale lane fits.
  pub(super) fn push_numeric(&mut self, value: &SqlDecimal) -> Result<bool> {
    match self {
      Self::Decimal(buf) => {
        buf.push(value.clone());
        Ok(true)
      }
      Self::Decimal64 { .. } => self.push_numeric64(value),
      Self::Decimal128 { .. } => self.push_numeric128(value),
      _ => Ok(false),
    }
  }

  /// Pushes into a `Decimal64` lane, promoting to 128 bits or legacy when needed.
  fn push_numeric64(&mut self, value: &SqlDecimal) -> Result<bool> {
    let Some((coef, value_scale)) = small_decimal_parts(value) else {
      self.promote_decimal_to_legacy();
      if let Self::Decimal(buf) = self {
        buf.push(value.clone());
      }
      return Ok(true);
    };
    let digits = decimal_digits(coef);
    if let Self::Decimal64 { buf, scale, cache } = self {
      if buf.len() == 0 {
        *scale = value_scale;
        cache.take();
      }
      if *scale == value_scale
        && value_scale <= 18
        && digits <= 18
        && let Ok(narrow) = i64::try_from(coef)
      {
        cache.take();
        buf.push(narrow);
        return Ok(true);
      }
    }
    if matches!(self, Self::Decimal64 { scale, .. } if *scale == value_scale) && digits <= 38 {
      self.promote_decimal64_to_128();
      if let Self::Decimal128 { buf, cache, .. } = self {
        cache.take();
        buf.push(coef);
      }
      return Ok(true);
    }
    self.promote_decimal_to_legacy();
    if let Self::Decimal(buf) = self {
      buf.push(SqlDecimal::small(coef, value_scale));
    }
    Ok(true)
  }

  /// Pushes into a `Decimal128` lane, falling back to legacy on mismatch.
  fn push_numeric128(&mut self, value: &SqlDecimal) -> Result<bool> {
    let Some((coef, value_scale)) = small_decimal_parts(value) else {
      self.promote_decimal_to_legacy();
      if let Self::Decimal(buf) = self {
        buf.push(value.clone());
      }
      return Ok(true);
    };
    if let Self::Decimal128 { buf, scale, cache } = self {
      if buf.len() == 0 {
        *scale = value_scale;
        cache.take();
      }
      if *scale == value_scale && decimal_digits(coef) <= 38 {
        cache.take();
        buf.push(coef);
        return Ok(true);
      }
    }
    self.promote_decimal_to_legacy();
    if let Self::Decimal(buf) = self {
      buf.push(SqlDecimal::small(coef, value_scale));
    }
    Ok(true)
  }

  /// Converts a fixed 64-bit decimal lane into a 128-bit lane losslessly.
  fn promote_decimal64_to_128(&mut self) {
    let (ty, old, scale) = match self {
      Self::Decimal64 { buf, scale, .. } => (
        buf.ty,
        replace(buf, FixedBuf::with_capacity(buf.ty, 0)),
        *scale,
      ),
      _ => return,
    };
    let mut next = FixedBuf::with_capacity(ty, old.len());
    for (row, &value) in old.value_li.iter().enumerate() {
      if old.is_null(row) {
        push_fixed_null(&mut next, 0_i128);
      } else {
        next.push(i128::from(value));
      }
    }
    *self = Self::Decimal128 {
      buf: next,
      scale,
      cache: OnceCell::new(),
    };
  }
}

/// Extracts the inline coefficient and scale from a finite `SqlDecimal`.
fn small_decimal_parts(value: &SqlDecimal) -> Option<(i128, i16)> {
  match value {
    SqlDecimal::Small(small) => Some((small.coef(), small.scale())),
    _ => None,
  }
}

/// Counts decimal digits in a signed coefficient.
fn decimal_digits(coef: i128) -> u32 {
  let magnitude = coef.unsigned_abs();
  if magnitude == 0 {
    1
  } else {
    magnitude.ilog10() + 1
  }
}

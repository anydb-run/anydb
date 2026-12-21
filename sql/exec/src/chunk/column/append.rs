//! Dense column append and bulk coprocessor decimal ingest for [`ColumnVec`].

use core::mem::replace;
use std::sync::OnceLock;

use anydb_base::{Datum, SqlDecimal, SqlInterval};
use anydb_tuple::decode_date_wire;
use jiff::Timestamp;

use super::{
  ColumnVec,
  buf::{BitBuf, ByteBuf, FixedBuf, push_fixed_null},
  gather::push_byte_raw,
};
use crate::chunk::DataChunk;
use crate::error::{Error, Result};

/// Checks one TiKV-convention null bitmap bit (`bit == 0` means `NULL`).
#[inline]
fn copr_bm_is_null(bm: &[u8], row: usize) -> bool {
  bm.get(row >> 3)
    .is_none_or(|byte| byte & (1_u8 << (row & 7)) == 0)
}

/// Error raised when one coprocessor integer does not fit its declared type.
fn int_range_error() -> Error {
  Error::Invalid("coprocessor integer exceeds the declared SQL type")
}

/// Decodes one wire boolean value, accepting only `0` and `1`.
fn decode_bool(value: i64) -> Result<bool> {
  match value {
    0 => Ok(false),
    1 => Ok(true),
    _ => Err(Error::Invalid("coprocessor boolean is out of range")),
  }
}

/// Appends a copying window with optional TiKV-convention null filtering.
fn push_copy_window<T: Copy + Default>(
  dst: &mut FixedBuf<T>,
  window: &[T],
  start: usize,
  bitmap: Option<&[u8]>,
) {
  match bitmap {
    None => dst.value_li.extend_from_slice(window),
    Some(bm) => {
      dst.value_li.reserve(window.len());
      for (offset, &value) in window.iter().enumerate() {
        if copr_bm_is_null(bm, start.saturating_add(offset)) {
          push_fixed_null(dst, T::default());
        } else {
          dst.value_li.push(value);
        }
      }
    }
  }
}

/// Appends a converting window with optional TiKV-convention null filtering.
fn push_convert_window<I: Copy, T: Copy + Default>(
  dst: &mut FixedBuf<T>,
  window: &[I],
  start: usize,
  bitmap: Option<&[u8]>,
  mut convert: impl FnMut(I) -> Result<T>,
) -> Result<()> {
  dst.value_li.reserve(window.len());
  match bitmap {
    None => {
      for &raw in window {
        dst.value_li.push(convert(raw)?);
      }
    }
    Some(bm) => {
      for (offset, &raw) in window.iter().enumerate() {
        if copr_bm_is_null(bm, start.saturating_add(offset)) {
          push_fixed_null(dst, T::default());
        } else {
          dst.value_li.push(convert(raw)?);
        }
      }
    }
  }
  Ok(())
}

/// Appends a signed wire window into a bit-packed boolean lane.
fn push_i64_bool_window(
  dst: &mut BitBuf,
  window: &[i64],
  start: usize,
  bitmap: Option<&[u8]>,
) -> Result<()> {
  match bitmap {
    None => {
      for &raw in window {
        dst.push(decode_bool(raw)?);
      }
    }
    Some(bm) => {
      for (offset, &raw) in window.iter().enumerate() {
        if copr_bm_is_null(bm, start.saturating_add(offset)) {
          dst.push_null();
        } else {
          dst.push(decode_bool(raw)?);
        }
      }
    }
  }
  Ok(())
}

/// Appends an unsigned wire window into a bit-packed boolean lane.
fn push_u64_bool_window(
  dst: &mut BitBuf,
  window: &[u64],
  start: usize,
  bitmap: Option<&[u8]>,
) -> Result<()> {
  match bitmap {
    None => {
      for &raw in window {
        dst.push(decode_bool(i64::try_from(raw).map_err(|_| int_range_error())?)?);
      }
    }
    Some(bm) => {
      for (offset, &raw) in window.iter().enumerate() {
        if copr_bm_is_null(bm, start.saturating_add(offset)) {
          dst.push_null();
        } else {
          dst.push(decode_bool(i64::try_from(raw).map_err(|_| int_range_error())?)?);
        }
      }
    }
  }
  Ok(())
}

/// Builds the owned form of one wire decimal for a target scale.
#[inline]
fn scaled_decimal(dec: &SqlDecimal, target_scale: Option<i64>) -> SqlDecimal {
  match dec {
    SqlDecimal::Small(small) => match target_scale {
      None => SqlDecimal::Small(*small),
      Some(scale) if i64::from(small.scale()) == scale => SqlDecimal::Small(*small),
      Some(scale) => dec.round(scale),
    },
    other => match target_scale {
      Some(scale) if other.is_finite() && other.scale() != Some(scale) => other.round(scale),
      _ => other.clone(),
    },
  }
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
  /// Bulk-appends a signed 64-bit wire window into a matching fixed-width lane.
  ///
  /// Returns `false` without mutating this lane when its variant has no
  /// matching signed conversion, so the caller can take the generic path.
  pub(crate) fn push_i64_slice(
    &mut self,
    window: &[i64],
    start: usize,
    bitmap: Option<&[u8]>,
  ) -> Result<bool> {
    match self {
      Self::Int8(buf) | Self::Time(buf) => {
        push_copy_window(buf, window, start, bitmap);
      }
      Self::Int4(buf) => push_convert_window(buf, window, start, bitmap, |raw| {
        i32::try_from(raw).map_err(|_| int_range_error())
      })?,
      Self::Int2(buf) => push_convert_window(buf, window, start, bitmap, |raw| {
        i16::try_from(raw).map_err(|_| int_range_error())
      })?,
      Self::Int1(buf) => push_convert_window(buf, window, start, bitmap, |raw| {
        i8::try_from(raw).map_err(|_| int_range_error())
      })?,
      Self::Oid(buf) => push_convert_window(buf, window, start, bitmap, |raw| {
        u32::try_from(raw).map_err(|_| int_range_error())
      })?,
      Self::Date(buf) => push_convert_window(buf, window, start, bitmap, |raw| {
        decode_date_wire(raw).ok_or(Error::Invalid("coprocessor date is out of range"))
      })?,
      Self::Timestamp(buf) => push_convert_window(buf, window, start, bitmap, |raw| {
        Timestamp::from_microsecond(raw)
          .map_err(|_| Error::Invalid("coprocessor timestamp is out of range"))
      })?,
      Self::Interval(buf) => push_convert_window(buf, window, start, bitmap, |raw| {
        Ok(SqlInterval {
          month: 0,
          day: 0,
          micro: raw,
        })
      })?,
      Self::Bool(buf) => push_i64_bool_window(buf, window, start, bitmap)?,
      _ => return Ok(false),
    }
    Ok(true)
  }

  /// Bulk-appends an unsigned 64-bit wire window into a matching fixed-width lane.
  ///
  /// Returns `false` without mutating this lane when its variant has no
  /// matching unsigned conversion, so the caller can take the generic path.
  pub(crate) fn push_u64_slice(
    &mut self,
    window: &[u64],
    start: usize,
    bitmap: Option<&[u8]>,
  ) -> Result<bool> {
    match self {
      Self::Uint8(buf) => push_copy_window(buf, window, start, bitmap),
      Self::Uint4(buf) | Self::Oid(buf) => {
        push_convert_window(buf, window, start, bitmap, |raw| {
          u32::try_from(raw).map_err(|_| int_range_error())
        })?;
      }
      Self::Uint2(buf) => push_convert_window(buf, window, start, bitmap, |raw| {
        u16::try_from(raw).map_err(|_| int_range_error())
      })?,
      Self::Uint1(buf) => push_convert_window(buf, window, start, bitmap, |raw| {
        u8::try_from(raw).map_err(|_| int_range_error())
      })?,
      Self::Int8(buf) => push_convert_window(buf, window, start, bitmap, |raw| {
        i64::try_from(raw).map_err(|_| int_range_error())
      })?,
      Self::Int4(buf) => push_convert_window(buf, window, start, bitmap, |raw| {
        i32::try_from(raw).map_err(|_| int_range_error())
      })?,
      Self::Int2(buf) => push_convert_window(buf, window, start, bitmap, |raw| {
        i16::try_from(raw).map_err(|_| int_range_error())
      })?,
      Self::Int1(buf) => push_convert_window(buf, window, start, bitmap, |raw| {
        i8::try_from(raw).map_err(|_| int_range_error())
      })?,
      Self::Time(buf) => push_convert_window(buf, window, start, bitmap, |raw| {
        i64::try_from(raw).map_err(|_| int_range_error())
      })?,
      Self::Date(buf) => push_convert_window(buf, window, start, bitmap, |raw| {
        let raw = i64::try_from(raw).map_err(|_| int_range_error())?;
        decode_date_wire(raw).ok_or(Error::Invalid("coprocessor date is out of range"))
      })?,
      Self::Timestamp(buf) => push_convert_window(buf, window, start, bitmap, |raw| {
        let raw = i64::try_from(raw).map_err(|_| int_range_error())?;
        Timestamp::from_microsecond(raw)
          .map_err(|_| Error::Invalid("coprocessor timestamp is out of range"))
      })?,
      Self::Interval(buf) => push_convert_window(buf, window, start, bitmap, |raw| {
        let raw = i64::try_from(raw).map_err(|_| int_range_error())?;
        Ok(SqlInterval {
          month: 0,
          day: 0,
          micro: raw,
        })
      })?,
      Self::Bool(buf) => push_u64_bool_window(buf, window, start, bitmap)?,
      _ => return Ok(false),
    }
    Ok(true)
  }

  /// Bulk-appends a `float8` wire window into a matching `float8` lane.
  pub(crate) fn push_f64_slice(
    &mut self,
    window: &[f64],
    start: usize,
    bitmap: Option<&[u8]>,
  ) -> bool {
    let Self::Float8(buf) = self else {
      return false;
    };
    push_copy_window(buf, window, start, bitmap);
    true
  }

  /// Bulk-appends a `float4` wire window into a matching `float4` lane.
  pub(crate) fn push_f32_slice(
    &mut self,
    window: &[f32],
    start: usize,
    bitmap: Option<&[u8]>,
  ) -> bool {
    let Self::Float4(buf) = self else {
      return false;
    };
    push_copy_window(buf, window, start, bitmap);
    true
  }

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
      if bitmap.is_none() && target_scale.is_none() {
        buf.value_li.extend_from_slice(window);
        return Ok(());
      }
      buf.value_li.reserve(window.len());
      if let Some(bm) = bitmap {
        let zero = SqlDecimal::from(0_i64);
        for (offset, dec) in window.iter().enumerate() {
          if copr_bm_is_null(bm, start.saturating_add(offset)) {
            push_fixed_null(buf, zero.clone());
          } else {
            buf.value_li.push(scaled_decimal(dec, target_scale));
          }
        }
      } else {
        for dec in window {
          buf.value_li.push(scaled_decimal(dec, target_scale));
        }
      }
      return Ok(());
    }
    for (offset, dec) in window.iter().enumerate() {
      if bitmap.is_some_and(|bm| copr_bm_is_null(bm, start.saturating_add(offset))) {
        self.push_null()?;
      } else {
        let scaled = scaled_decimal(dec, target_scale);
        self.push_datum(Datum::Numeric(&scaled))?;
      }
    }
    Ok(())
  }

  /// Bulk-appends a fixed-scale `i64` decimal window into this lane.
  pub(crate) fn push_decimal64_slice(
    &mut self,
    window: &[i64],
    scale: i16,
    start: usize,
    bitmap: Option<&[u8]>,
    numeric_scale: Option<u16>,
  ) -> Result<()> {
    let target_scale = numeric_scale.map(i64::from);
    if target_scale.is_none_or(|target| target == i64::from(scale))
      && let Self::Decimal64 {
        buf,
        scale: dst_scale,
        cache,
      } = self
      && (buf.len() == 0 || *dst_scale == scale)
    {
      if buf.len() == 0 {
        *dst_scale = scale;
      }
      push_copy_window(buf, window, start, bitmap);
      cache.take();
      return Ok(());
    }
    self.push_fixed_decimal_fallback(
      window.iter().map(|&value| (i128::from(value), scale)),
      start,
      bitmap,
      target_scale,
    )
  }

  /// Bulk-appends a fixed-scale `i128` decimal window into this lane.
  pub(crate) fn push_decimal128_slice(
    &mut self,
    window: &[i128],
    scale: i16,
    start: usize,
    bitmap: Option<&[u8]>,
    numeric_scale: Option<u16>,
  ) -> Result<()> {
    let target_scale = numeric_scale.map(i64::from);
    if target_scale.is_none_or(|target| target == i64::from(scale))
      && let Self::Decimal128 {
        buf,
        scale: dst_scale,
        cache,
      } = self
      && (buf.len() == 0 || *dst_scale == scale)
    {
      if buf.len() == 0 {
        *dst_scale = scale;
      }
      push_copy_window(buf, window, start, bitmap);
      cache.take();
      return Ok(());
    }
    self.push_fixed_decimal_fallback(
      window.iter().map(|&value| (value, scale)),
      start,
      bitmap,
      target_scale,
    )
  }

  /// Pushes fixed decimal coefficients through the general scalar path.
  fn push_fixed_decimal_fallback(
    &mut self,
    value_li: impl Iterator<Item = (i128, i16)>,
    start: usize,
    bitmap: Option<&[u8]>,
    target_scale: Option<i64>,
  ) -> Result<()> {
    for (offset, (coef, scale)) in value_li.enumerate() {
      if bitmap.is_some_and(|bm| copr_bm_is_null(bm, start.saturating_add(offset))) {
        self.push_null()?;
      } else {
        let decimal = SqlDecimal::small(coef, scale);
        let scaled = match target_scale {
          Some(target) if i64::from(scale) != target => decimal.round(target),
          _ => decimal,
        };
        self.push_datum(Datum::Numeric(&scaled))?;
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
      (
        Self::Decimal64 { buf: dst, scale: dst_scale, cache },
        Self::Decimal64 { buf: src, scale: src_scale, .. },
      ) if *dst_scale == *src_scale || dst.len() == 0 => {
        if dst.len() == 0 {
          *dst_scale = *src_scale;
        }
        let result = append_fixed_dense(dst, src, row_cnt);
        cache.take();
        result
      }
      (
        Self::Decimal128 { buf: dst, scale: dst_scale, cache },
        Self::Decimal128 { buf: src, scale: src_scale, .. },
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
      cache: OnceLock::new(),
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
  if magnitude == 0 { 1 } else { magnitude.ilog10() + 1 }
}

impl DataChunk {
  /// Bulk-appends a fixed-scale `i64` decimal slice into lane `col`.
  pub(crate) fn push_decimal64_slice(
    &mut self,
    col: usize,
    window: &[i64],
    scales: (i16, Option<u16>),
    start: usize,
    bitmap: Option<&[u8]>,
  ) -> Result<()> {
    let (scale, numeric_scale) = scales;
    self
      .col_li
      .get_mut(col)
      .ok_or(Error::RowWidth)?
      .push_decimal64_slice(window, scale, start, bitmap, numeric_scale)
  }

  /// Bulk-appends a fixed-scale `i128` decimal slice into lane `col`.
  pub(crate) fn push_decimal128_slice(
    &mut self,
    col: usize,
    window: &[i128],
    scales: (i16, Option<u16>),
    start: usize,
    bitmap: Option<&[u8]>,
  ) -> Result<()> {
    let (scale, numeric_scale) = scales;
    self
      .col_li
      .get_mut(col)
      .ok_or(Error::RowWidth)?
      .push_decimal128_slice(window, scale, start, bitmap, numeric_scale)
  }

  /// Bulk-appends a signed wire window into lane `col` when its type matches.
  pub(crate) fn push_i64_slice(
    &mut self,
    col: usize,
    window: &[i64],
    start: usize,
    bitmap: Option<&[u8]>,
  ) -> Result<bool> {
    self
      .col_li
      .get_mut(col)
      .ok_or(Error::RowWidth)?
      .push_i64_slice(window, start, bitmap)
  }

  /// Bulk-appends an unsigned wire window into lane `col` when its type matches.
  pub(crate) fn push_u64_slice(
    &mut self,
    col: usize,
    window: &[u64],
    start: usize,
    bitmap: Option<&[u8]>,
  ) -> Result<bool> {
    self
      .col_li
      .get_mut(col)
      .ok_or(Error::RowWidth)?
      .push_u64_slice(window, start, bitmap)
  }

  /// Bulk-appends a `float8` wire window into lane `col` when its type matches.
  pub(crate) fn push_f64_slice(
    &mut self,
    col: usize,
    window: &[f64],
    start: usize,
    bitmap: Option<&[u8]>,
  ) -> bool {
    self
      .col_li
      .get_mut(col)
      .is_some_and(|lane| lane.push_f64_slice(window, start, bitmap))
  }

  /// Bulk-appends a `float4` wire window into lane `col` when its type matches.
  pub(crate) fn push_f32_slice(
    &mut self,
    col: usize,
    window: &[f32],
    start: usize,
    bitmap: Option<&[u8]>,
  ) -> bool {
    self
      .col_li
      .get_mut(col)
      .is_some_and(|lane| lane.push_f32_slice(window, start, bitmap))
  }
}

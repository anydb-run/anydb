//! Columnar batch gather operations for [`ColumnVec`].
//!
//! Each gather copies straight between matching typed storage buffers with
//! null-bitmap checks hoisted out of the row loop, avoiding the per-row
//! `datum()` -> `into_owned()` -> `try_push()` -> `push_datum()` dispatch.

use core::cell::OnceCell;

use anydb_base::{OwnedDatum, SqlDecimal};

use super::{
  ColumnVec,
  buf::{BitBuf, ByteBuf, FixedBuf, OwnedBuf, push_fixed_null},
};
use crate::error::{Error, Result};

/// Gathers non-null or nullable fixed-width rows from a single lane.
fn gather_fixed_rows<T: Copy + Default>(
  dst: &mut FixedBuf<T>,
  src: &FixedBuf<T>,
  row_li: &[u32],
) -> Result<()> {
  dst.value_li.reserve(row_li.len());
  if src.null_word_li().is_none() {
    for &phys in row_li {
      let value = src
        .value_li
        .get(phys as usize)
        .copied()
        .ok_or(Error::RowWidth)?;
      dst.value_li.push(value);
    }
  } else {
    for &phys in row_li {
      let idx = phys as usize;
      let value = src.value_li.get(idx).copied().ok_or(Error::RowWidth)?;
      if src.is_null(idx) {
        push_fixed_null(dst, T::default());
      } else {
        dst.value_li.push(value);
      }
    }
  }
  Ok(())
}

/// Gathers optional fixed-width rows from a single lane, mapping `None` to NULL.
fn gather_fixed_opt_rows<T: Copy + Default>(
  dst: &mut FixedBuf<T>,
  src: &FixedBuf<T>,
  hit_li: &[Option<(u32, u32)>],
) -> Result<()> {
  if src.null_word_li().is_none() {
    for &hit in hit_li {
      match hit {
        None => push_fixed_null(dst, T::default()),
        Some((0, phys)) => {
          let value = src
            .value_li
            .get(phys as usize)
            .copied()
            .ok_or(Error::RowWidth)?;
          dst.value_li.push(value);
        }
        Some(_) => return Err(Error::RowWidth),
      }
    }
  } else {
    for &hit in hit_li {
      match hit {
        None => push_fixed_null(dst, T::default()),
        Some((0, phys)) => {
          let idx = phys as usize;
          let value = src.value_li.get(idx).copied().ok_or(Error::RowWidth)?;
          if src.is_null(idx) {
            push_fixed_null(dst, T::default());
          } else {
            dst.value_li.push(value);
          }
        }
        Some(_) => return Err(Error::RowWidth),
      }
    }
  }
  Ok(())
}

/// Gathers optional fixed-width rows across one or more lanes of the same variant.
fn gather_fixed_chunks<T: Copy + Default>(
  dst: &mut FixedBuf<T>,
  src_li: &[&FixedBuf<T>],
  hit_li: &[Option<(u32, u32)>],
) -> Result<()> {
  dst.value_li.reserve(hit_li.len());
  if let [src] = src_li {
    return gather_fixed_opt_rows(dst, src, hit_li);
  }
  let no_null = src_li.iter().all(|src| src.null_word_li().is_none());
  if no_null {
    for &hit in hit_li {
      match hit {
        None => push_fixed_null(dst, T::default()),
        Some((chunk_idx, phys_row)) => {
          let src = src_li.get(chunk_idx as usize).ok_or(Error::RowWidth)?;
          let value = src
            .value_li
            .get(phys_row as usize)
            .copied()
            .ok_or(Error::RowWidth)?;
          dst.value_li.push(value);
        }
      }
    }
  } else {
    for &hit in hit_li {
      match hit {
        None => push_fixed_null(dst, T::default()),
        Some((chunk_idx, phys_row)) => {
          let src = src_li.get(chunk_idx as usize).ok_or(Error::RowWidth)?;
          let idx = phys_row as usize;
          let value = src.value_li.get(idx).copied().ok_or(Error::RowWidth)?;
          if src.is_null(idx) {
            push_fixed_null(dst, T::default());
          } else {
            dst.value_li.push(value);
          }
        }
      }
    }
  }
  Ok(())
}

/// Gathers `bool` rows from a single lane.
fn gather_bit_rows(dst: &mut BitBuf, src: &BitBuf, row_li: &[u32]) -> Result<()> {
  if src.null_word_li().is_none() {
    for &phys in row_li {
      let value = src.bool_at(phys as usize).ok_or(Error::RowWidth)?;
      dst.push(value);
    }
  } else {
    for &phys in row_li {
      let idx = phys as usize;
      if idx >= src.len() {
        return Err(Error::RowWidth);
      }
      if src.is_null(idx) {
        dst.push_null();
      } else {
        let value = src.bool_at(idx).ok_or(Error::RowWidth)?;
        dst.push(value);
      }
    }
  }
  Ok(())
}

/// Gathers optional `bool` rows across one or more lanes.
fn gather_bit_chunks(
  dst: &mut BitBuf,
  src_li: &[&BitBuf],
  hit_li: &[Option<(u32, u32)>],
) -> Result<()> {
  let no_null = src_li.iter().all(|src| src.null_word_li().is_none());
  if no_null {
    for &hit in hit_li {
      match hit {
        None => dst.push_null(),
        Some((chunk_idx, phys_row)) => {
          let src = src_li.get(chunk_idx as usize).ok_or(Error::RowWidth)?;
          let value = src.bool_at(phys_row as usize).ok_or(Error::RowWidth)?;
          dst.push(value);
        }
      }
    }
  } else {
    for &hit in hit_li {
      match hit {
        None => dst.push_null(),
        Some((chunk_idx, phys_row)) => {
          let src = src_li.get(chunk_idx as usize).ok_or(Error::RowWidth)?;
          let idx = phys_row as usize;
          if idx >= src.len() {
            return Err(Error::RowWidth);
          }
          if src.is_null(idx) {
            dst.push_null();
          } else {
            let value = src.bool_at(idx).ok_or(Error::RowWidth)?;
            dst.push(value);
          }
        }
      }
    }
  }
  Ok(())
}

/// Appends one validated byte slice to `dst` without UTF-8 re-validation.
#[inline]
pub(super) fn push_byte_raw(dst: &mut ByteBuf, raw: &[u8]) -> Result<()> {
  dst.buf_li.extend_from_slice(raw);
  let end = u32::try_from(dst.buf_li.len()).map_err(|_| Error::ChunkOverflow)?;
  dst.off_li.push(end);
  Ok(())
}

/// Gathers variable-width byte rows without UTF-8 re-validation.
fn gather_byte_rows(dst: &mut ByteBuf, src: &ByteBuf, row_li: &[u32]) -> Result<()> {
  let src_len = src.len();
  dst.off_li.reserve(row_li.len());
  let mut extra = 0_usize;
  if src.null_word_li().is_none() {
    for &phys in row_li {
      let idx = phys as usize;
      if idx >= src_len {
        return Err(Error::RowWidth);
      }
      extra = extra
        .checked_add(src.slice(idx).len())
        .ok_or(Error::ChunkOverflow)?;
    }
    dst.check_push(extra)?;
    dst.buf_li.reserve(extra);
    for &phys in row_li {
      push_byte_raw(dst, src.slice(phys as usize))?;
    }
  } else {
    for &phys in row_li {
      let idx = phys as usize;
      if idx >= src_len {
        return Err(Error::RowWidth);
      }
      if !src.is_null(idx) {
        extra = extra
          .checked_add(src.slice(idx).len())
          .ok_or(Error::ChunkOverflow)?;
      }
    }
    dst.check_push(extra)?;
    dst.buf_li.reserve(extra);
    for &phys in row_li {
      let idx = phys as usize;
      if src.is_null(idx) {
        dst.push_null()?;
      } else {
        push_byte_raw(dst, src.slice(idx))?;
      }
    }
  }
  Ok(())
}

/// Gathers optional variable-width byte rows across one or more lanes.
fn gather_byte_chunks(
  dst: &mut ByteBuf,
  src_li: &[&ByteBuf],
  hit_li: &[Option<(u32, u32)>],
) -> Result<()> {
  dst.off_li.reserve(hit_li.len());
  let no_null = src_li.iter().all(|src| src.null_word_li().is_none());
  let mut extra = 0_usize;
  if no_null {
    for &hit in hit_li {
      if let Some((chunk_idx, phys_row)) = hit {
        let src = src_li.get(chunk_idx as usize).ok_or(Error::RowWidth)?;
        let idx = phys_row as usize;
        if idx >= src.len() {
          return Err(Error::RowWidth);
        }
        extra = extra
          .checked_add(src.slice(idx).len())
          .ok_or(Error::ChunkOverflow)?;
      }
    }
    dst.check_push(extra)?;
    dst.buf_li.reserve(extra);
    for &hit in hit_li {
      match hit {
        None => dst.push_null()?,
        Some((chunk_idx, phys_row)) => {
          let src = src_li.get(chunk_idx as usize).ok_or(Error::RowWidth)?;
          push_byte_raw(dst, src.slice(phys_row as usize))?;
        }
      }
    }
  } else {
    for &hit in hit_li {
      if let Some((chunk_idx, phys_row)) = hit {
        let src = src_li.get(chunk_idx as usize).ok_or(Error::RowWidth)?;
        let idx = phys_row as usize;
        if idx >= src.len() {
          return Err(Error::RowWidth);
        }
        if !src.is_null(idx) {
          extra = extra
            .checked_add(src.slice(idx).len())
            .ok_or(Error::ChunkOverflow)?;
        }
      }
    }
    dst.check_push(extra)?;
    dst.buf_li.reserve(extra);
    for &hit in hit_li {
      match hit {
        None => dst.push_null()?,
        Some((chunk_idx, phys_row)) => {
          let src = src_li.get(chunk_idx as usize).ok_or(Error::RowWidth)?;
          let idx = phys_row as usize;
          if src.is_null(idx) {
            dst.push_null()?;
          } else {
            push_byte_raw(dst, src.slice(idx))?;
          }
        }
      }
    }
  }
  Ok(())
}

/// Gathers `SqlDecimal` rows from a single native decimal lane.
fn gather_decimal_rows(
  dst: &mut FixedBuf<SqlDecimal>,
  src: &FixedBuf<SqlDecimal>,
  row_li: &[u32],
) -> Result<()> {
  dst.value_li.reserve(row_li.len());
  if src.null_word_li().is_none() {
    for &phys in row_li {
      let value = src
        .value_li
        .get(phys as usize)
        .cloned()
        .ok_or(Error::RowWidth)?;
      dst.value_li.push(value);
    }
  } else {
    for &phys in row_li {
      let idx = phys as usize;
      let value = src.value_li.get(idx).ok_or(Error::RowWidth)?;
      if src.is_null(idx) {
        push_fixed_null(dst, SqlDecimal::from(0_i64));
      } else {
        dst.value_li.push(value.clone());
      }
    }
  }
  Ok(())
}

/// Gathers optional `SqlDecimal` rows from a single lane, mapping `None` to NULL.
fn gather_decimal_opt_rows(
  dst: &mut FixedBuf<SqlDecimal>,
  src: &FixedBuf<SqlDecimal>,
  hit_li: &[Option<(u32, u32)>],
) -> Result<()> {
  if src.null_word_li().is_none() {
    for &hit in hit_li {
      match hit {
        None => push_fixed_null(dst, SqlDecimal::from(0_i64)),
        Some((0, phys)) => {
          let value = src
            .value_li
            .get(phys as usize)
            .cloned()
            .ok_or(Error::RowWidth)?;
          dst.value_li.push(value);
        }
        Some(_) => return Err(Error::RowWidth),
      }
    }
  } else {
    for &hit in hit_li {
      match hit {
        None => push_fixed_null(dst, SqlDecimal::from(0_i64)),
        Some((0, phys)) => {
          let idx = phys as usize;
          let value = src.value_li.get(idx).ok_or(Error::RowWidth)?;
          if src.is_null(idx) {
            push_fixed_null(dst, SqlDecimal::from(0_i64));
          } else {
            dst.value_li.push(value.clone());
          }
        }
        Some(_) => return Err(Error::RowWidth),
      }
    }
  }
  Ok(())
}

/// Gathers optional `SqlDecimal` rows across one or more native decimal lanes.
fn gather_decimal_chunks(
  dst: &mut FixedBuf<SqlDecimal>,
  src_li: &[&FixedBuf<SqlDecimal>],
  hit_li: &[Option<(u32, u32)>],
) -> Result<()> {
  dst.value_li.reserve(hit_li.len());
  if let [src] = src_li {
    return gather_decimal_opt_rows(dst, src, hit_li);
  }
  let no_null = src_li.iter().all(|src| src.null_word_li().is_none());
  if no_null {
    for &hit in hit_li {
      match hit {
        None => push_fixed_null(dst, SqlDecimal::from(0_i64)),
        Some((chunk_idx, phys_row)) => {
          let src = src_li.get(chunk_idx as usize).ok_or(Error::RowWidth)?;
          let value = src
            .value_li
            .get(phys_row as usize)
            .cloned()
            .ok_or(Error::RowWidth)?;
          dst.value_li.push(value);
        }
      }
    }
  } else {
    for &hit in hit_li {
      match hit {
        None => push_fixed_null(dst, SqlDecimal::from(0_i64)),
        Some((chunk_idx, phys_row)) => {
          let src = src_li.get(chunk_idx as usize).ok_or(Error::RowWidth)?;
          let idx = phys_row as usize;
          let value = src.value_li.get(idx).ok_or(Error::RowWidth)?;
          if src.is_null(idx) {
            push_fixed_null(dst, SqlDecimal::from(0_i64));
          } else {
            dst.value_li.push(value.clone());
          }
        }
      }
    }
  }
  Ok(())
}

/// Gathers optional `Decimal64` rows when every source shares the scale.
fn gather_decimal64_chunks(
  dst: &mut FixedBuf<i64>,
  scale: &mut i16,
  src_li: &[&ColumnVec],
  hit_li: &[Option<(u32, u32)>],
) -> Result<bool> {
  let mut typed = Vec::with_capacity(src_li.len());
  for &src in src_li {
    match src {
      ColumnVec::Decimal64 {
        buf,
        scale: other,
        ..
      } if dst.len() == 0 || *other == *scale => typed.push((buf, *other)),
      _ => return Ok(false),
    }
  }
  let Some(&(_, source_scale)) = typed.first() else {
    return Ok(false);
  };
  if typed.iter().any(|(_, other)| *other != source_scale) {
    return Ok(false);
  }
  if dst.len() == 0 {
    *scale = source_scale;
  }
  let typed: Vec<&FixedBuf<i64>> = typed.into_iter().map(|(buf, _)| buf).collect();
  gather_fixed_chunks(dst, &typed, hit_li)?;
  Ok(true)
}

/// Gathers optional `Decimal128` rows when every source shares the scale.
fn gather_decimal128_chunks(
  dst: &mut FixedBuf<i128>,
  scale: &mut i16,
  src_li: &[&ColumnVec],
  hit_li: &[Option<(u32, u32)>],
) -> Result<bool> {
  let mut typed = Vec::with_capacity(src_li.len());
  for &src in src_li {
    match src {
      ColumnVec::Decimal128 {
        buf,
        scale: other,
        ..
      } if dst.len() == 0 || *other == *scale => typed.push((buf, *other)),
      _ => return Ok(false),
    }
  }
  let Some(&(_, source_scale)) = typed.first() else {
    return Ok(false);
  };
  if typed.iter().any(|(_, other)| *other != source_scale) {
    return Ok(false);
  }
  if dst.len() == 0 {
    *scale = source_scale;
  }
  let typed: Vec<&FixedBuf<i128>> = typed.into_iter().map(|(buf, _)| buf).collect();
  gather_fixed_chunks(dst, &typed, hit_li)?;
  Ok(true)
}

/// Lazily materializes borrowed legacy decimals for a fixed decimal lane.
pub(super) fn fixed_decimal_cache<'a, T: Copy + Into<i128>>(
  cache: &'a OnceCell<Vec<SqlDecimal>>,
  value_li: &[T],
  scale: i16,
) -> &'a [SqlDecimal] {
  cache.get_or_init(|| {
    value_li
      .iter()
      .map(|value| SqlDecimal::small((*value).into(), scale))
      .collect()
  })
}

/// Reports heap bytes held by a materialized fixed-decimal borrow cache.
pub(super) fn fixed_decimal_cache_byte_len(cache: &OnceCell<Vec<SqlDecimal>>) -> usize {
  cache
    .get()
    .map_or(0, |value_li| value_li.capacity().saturating_mul(size_of::<SqlDecimal>()))
}

/// Gathers owned rows directly without `Datum`.
fn gather_owned_rows(dst: &mut OwnedBuf, src: &OwnedBuf, row_li: &[u32]) -> Result<()> {
  dst.value_li.reserve(row_li.len());
  for &phys in row_li {
    let value = src
      .value_li
      .get(phys as usize)
      .cloned()
      .ok_or(Error::RowWidth)?;
    dst.value_li.push(value);
  }
  Ok(())
}

/// Gathers optional owned rows across one or more lanes.
fn gather_owned_chunks(
  dst: &mut OwnedBuf,
  src_li: &[&OwnedBuf],
  hit_li: &[Option<(u32, u32)>],
) -> Result<()> {
  dst.value_li.reserve(hit_li.len());
  if let [src] = src_li {
    for &hit in hit_li {
      match hit {
        None => dst.value_li.push(OwnedDatum::Null),
        Some((0, phys_row)) => {
          let value = src
            .value_li
            .get(phys_row as usize)
            .cloned()
            .ok_or(Error::RowWidth)?;
          dst.value_li.push(value);
        }
        Some(_) => return Err(Error::RowWidth),
      }
    }
    return Ok(());
  }
  for &hit in hit_li {
    match hit {
      None => dst.value_li.push(OwnedDatum::Null),
      Some((chunk_idx, phys_row)) => {
        let src = src_li.get(chunk_idx as usize).ok_or(Error::RowWidth)?;
        let value = src
          .value_li
          .get(phys_row as usize)
          .cloned()
          .ok_or(Error::RowWidth)?;
        dst.value_li.push(value);
      }
    }
  }
  Ok(())
}

/// Dispatches multi-chunk gather for one matching `ColumnVec` variant family.
macro_rules! gather_chunks_arm {
  ($dst:expr, $src_li:expr, $hit_li:expr, $variant:ident, $helper:ident) => {{
    let mut typed_li = Vec::with_capacity($src_li.len());
    let mut all_match = true;
    for &src in $src_li {
      if let ColumnVec::$variant(buf) = src {
        typed_li.push(buf);
      } else {
        all_match = false;
        break;
      }
    }
    if all_match {
      return $helper($dst, &typed_li, $hit_li);
    }
  }};
}

impl ColumnVec {
  /// Appends `row_cnt` SQL `NULL` values to this lane.
  pub(crate) fn push_null_many(&mut self, row_cnt: usize) -> Result<()> {
    if row_cnt == 0 {
      return Ok(());
    }
    match self {
      Self::Decimal(buf) => buf.value_li.reserve(row_cnt),
      Self::Decimal64 { buf, .. } => buf.value_li.reserve(row_cnt),
      Self::Decimal128 { buf, .. } => buf.value_li.reserve(row_cnt),
      _ => {}
    }
    for _ in 0..row_cnt {
      self.push_null()?;
    }
    Ok(())
  }

  /// Appends values selected by physical indices `row_li` from `src`.
  pub(crate) fn gather_rows(&mut self, src: &Self, row_li: &[u32]) -> Result<()> {
    if row_li.is_empty() {
      return Ok(());
    }
    match (self, src) {
      (Self::Bool(dst), Self::Bool(src)) => gather_bit_rows(dst, src, row_li),
      (Self::Int1(dst), Self::Int1(src)) => gather_fixed_rows(dst, src, row_li),
      (Self::Int2(dst), Self::Int2(src)) => gather_fixed_rows(dst, src, row_li),
      (Self::Int4(dst), Self::Int4(src)) => gather_fixed_rows(dst, src, row_li),
      (Self::Int8(dst), Self::Int8(src)) => gather_fixed_rows(dst, src, row_li),
      (Self::Uint1(dst), Self::Uint1(src)) => gather_fixed_rows(dst, src, row_li),
      (Self::Uint2(dst), Self::Uint2(src)) => gather_fixed_rows(dst, src, row_li),
      (Self::Uint4(dst), Self::Uint4(src)) => gather_fixed_rows(dst, src, row_li),
      (Self::Uint8(dst), Self::Uint8(src)) => gather_fixed_rows(dst, src, row_li),
      (Self::Float4(dst), Self::Float4(src)) => gather_fixed_rows(dst, src, row_li),
      (Self::Float8(dst), Self::Float8(src)) => gather_fixed_rows(dst, src, row_li),
      (Self::Date(dst), Self::Date(src)) => gather_fixed_rows(dst, src, row_li),
      (Self::Time(dst), Self::Time(src)) => gather_fixed_rows(dst, src, row_li),
      (Self::Timestamp(dst), Self::Timestamp(src)) => gather_fixed_rows(dst, src, row_li),
      (Self::Interval(dst), Self::Interval(src)) => gather_fixed_rows(dst, src, row_li),
      (Self::Uuid(dst), Self::Uuid(src)) => gather_fixed_rows(dst, src, row_li),
      (Self::Int128(dst), Self::Int128(src)) => gather_fixed_rows(dst, src, row_li),
      (Self::Uint128(dst), Self::Uint128(src)) => gather_fixed_rows(dst, src, row_li),
      (Self::TimeTz(dst), Self::TimeTz(src)) => gather_fixed_rows(dst, src, row_li),
      (Self::Oid(dst), Self::Oid(src)) => gather_fixed_rows(dst, src, row_li),
      (Self::Decimal(dst), Self::Decimal(src)) => gather_decimal_rows(dst, src, row_li),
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
      ) if *dst_scale == *src_scale => {
        let result = gather_fixed_rows(dst, src, row_li);
        cache.take();
        result
      }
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
      ) if dst.len() == 0 => {
        *dst_scale = *src_scale;
        let result = gather_fixed_rows(dst, src, row_li);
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
      ) if *dst_scale == *src_scale => {
        let result = gather_fixed_rows(dst, src, row_li);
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
      ) if dst.len() == 0 => {
        *dst_scale = *src_scale;
        let result = gather_fixed_rows(dst, src, row_li);
        cache.take();
        result
      }
      (Self::Text(dst), Self::Text(src))
      | (Self::Bytea(dst), Self::Bytea(src))
      | (Self::Jsonb(dst), Self::Jsonb(src)) => gather_byte_rows(dst, src, row_li),
      (Self::Owned(dst), Self::Owned(src)) => gather_owned_rows(dst, src, row_li),
      (dst, src) => {
        for &phys in row_li {
          let value = src.datum(phys as usize).ok_or(Error::RowWidth)?;
          dst.push_datum(value)?;
        }
        Ok(())
      }
    }
  }

  /// Appends values selected by optional `(chunk_idx, phys_row)` pairs across `src_li`.
  ///
  /// `None` entries append SQL `NULL`. When every source lane shares `self`'s
  /// storage variant, copying bypasses `Datum` tagging and `into_owned()`.
  pub(crate) fn gather_opt_pairs(
    &mut self,
    src_li: &[&Self],
    hit_li: &[Option<(u32, u32)>],
  ) -> Result<()> {
    if hit_li.is_empty() {
      return Ok(());
    }
    if src_li.is_empty() {
      for &hit in hit_li {
        if hit.is_some() {
          return Err(Error::RowWidth);
        }
        self.push_null()?;
      }
      return Ok(());
    }
    match self {
      Self::Bool(dst) => gather_chunks_arm!(dst, src_li, hit_li, Bool, gather_bit_chunks),
      Self::Int1(dst) => gather_chunks_arm!(dst, src_li, hit_li, Int1, gather_fixed_chunks),
      Self::Int2(dst) => gather_chunks_arm!(dst, src_li, hit_li, Int2, gather_fixed_chunks),
      Self::Int4(dst) => gather_chunks_arm!(dst, src_li, hit_li, Int4, gather_fixed_chunks),
      Self::Int8(dst) => gather_chunks_arm!(dst, src_li, hit_li, Int8, gather_fixed_chunks),
      Self::Uint1(dst) => gather_chunks_arm!(dst, src_li, hit_li, Uint1, gather_fixed_chunks),
      Self::Uint2(dst) => gather_chunks_arm!(dst, src_li, hit_li, Uint2, gather_fixed_chunks),
      Self::Uint4(dst) => gather_chunks_arm!(dst, src_li, hit_li, Uint4, gather_fixed_chunks),
      Self::Uint8(dst) => gather_chunks_arm!(dst, src_li, hit_li, Uint8, gather_fixed_chunks),
      Self::Float4(dst) => gather_chunks_arm!(dst, src_li, hit_li, Float4, gather_fixed_chunks),
      Self::Float8(dst) => gather_chunks_arm!(dst, src_li, hit_li, Float8, gather_fixed_chunks),
      Self::Date(dst) => gather_chunks_arm!(dst, src_li, hit_li, Date, gather_fixed_chunks),
      Self::Time(dst) => gather_chunks_arm!(dst, src_li, hit_li, Time, gather_fixed_chunks),
      Self::Timestamp(dst) => gather_chunks_arm!(dst, src_li, hit_li, Timestamp, gather_fixed_chunks),
      Self::Interval(dst) => gather_chunks_arm!(dst, src_li, hit_li, Interval, gather_fixed_chunks),
      Self::Uuid(dst) => gather_chunks_arm!(dst, src_li, hit_li, Uuid, gather_fixed_chunks),
      Self::Int128(dst) => gather_chunks_arm!(dst, src_li, hit_li, Int128, gather_fixed_chunks),
      Self::Uint128(dst) => gather_chunks_arm!(dst, src_li, hit_li, Uint128, gather_fixed_chunks),
      Self::TimeTz(dst) => gather_chunks_arm!(dst, src_li, hit_li, TimeTz, gather_fixed_chunks),
      Self::Oid(dst) => gather_chunks_arm!(dst, src_li, hit_li, Oid, gather_fixed_chunks),
      Self::Decimal(dst) => gather_chunks_arm!(dst, src_li, hit_li, Decimal, gather_decimal_chunks),
      Self::Decimal64 { buf, scale, cache } => {
        if gather_decimal64_chunks(buf, scale, src_li, hit_li)? {
          cache.take();
          return Ok(());
        }
      }
      Self::Decimal128 { buf, scale, cache } => {
        if gather_decimal128_chunks(buf, scale, src_li, hit_li)? {
          cache.take();
          return Ok(());
        }
      }
      Self::Text(dst) => gather_chunks_arm!(dst, src_li, hit_li, Text, gather_byte_chunks),
      Self::Bytea(dst) => gather_chunks_arm!(dst, src_li, hit_li, Bytea, gather_byte_chunks),
      Self::Jsonb(dst) => gather_chunks_arm!(dst, src_li, hit_li, Jsonb, gather_byte_chunks),
      Self::Owned(dst) => gather_chunks_arm!(dst, src_li, hit_li, Owned, gather_owned_chunks),
    }
    for &hit in hit_li {
      match hit {
        None => self.push_null()?,
        Some((chunk_idx, phys_row)) => {
          let src = src_li.get(chunk_idx as usize).ok_or(Error::RowWidth)?;
          let value = src.datum(phys_row as usize).ok_or(Error::RowWidth)?;
          self.push_datum(value)?;
        }
      }
    }
    Ok(())
  }
}

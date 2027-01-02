//! Element-level validation helpers invoked once at [`SqlArrayRef::from_bytes`](super::SqlArrayRef::from_bytes).

use core::str::from_utf8;

use anydb_spi_type::{BitRef, SqlType, TsQueryRef, TsVectorRef};
use jiff::Timestamp;
use pg_temporal_wire::PgDate;

use super::elem::{decode_time_tz, is_text_like_elem};
use crate::{
  datum::{MICRO_PER_DAY, decode_inet_bytes},
  json::JsonbRef,
  numeric::SqlDecimal,
};

/// Returns whether bit `idx` in `bitmap` is present (non-NULL).
#[inline]
fn is_present(raw: &[u8], has_null: bool, bitmap_start: usize, idx: usize) -> Option<bool> {
  if !has_null {
    return Some(true);
  }
  let byte = *raw.get(bitmap_start + (idx >> 3))?;
  Some(((byte >> (idx & 7)) & 1) != 0)
}

/// Validates every slot of a fixed-width array buffer at `from_bytes` entry.
pub(super) fn validate_fixed_elem_li(
  raw: &[u8],
  ty: SqlType,
  has_null: bool,
  bitmap_start: usize,
  payload_start: usize,
  elem_width: usize,
  elem_cnt: usize,
) -> bool {
  let needs_value_check = has_null
    || matches!(
      ty,
      SqlType::Bool
        | SqlType::Date
        | SqlType::Time
        | SqlType::TimeTz
        | SqlType::Timestamp
        | SqlType::TimestampTz
    );
  if !needs_value_check {
    return true;
  }
  for idx in 0..elem_cnt {
    let Some(present) = is_present(raw, has_null, bitmap_start, idx) else {
      return false;
    };
    let start = payload_start + idx * elem_width;
    let Some(slice) = raw.get(start..start + elem_width) else {
      return false;
    };
    if !present {
      if slice.iter().any(|&b| b != 0) {
        return false;
      }
      continue;
    }
    if !validate_fixed_slot(ty, slice) {
      return false;
    }
  }
  true
}

#[inline]
fn validate_fixed_slot(ty: SqlType, slice: &[u8]) -> bool {
  match ty {
    SqlType::Bool => matches!(slice, [0 | 1]),
    SqlType::Date => {
      let Ok(arr): Result<[u8; 4], _> = slice.try_into() else {
        return false;
      };
      let day = i32::from_le_bytes(arr);
      day == i32::MIN || day == i32::MAX || PgDate::Finite(day).to_pg_day().is_ok()
    }
    SqlType::Time => {
      let Ok(arr): Result<[u8; 8], _> = slice.try_into() else {
        return false;
      };
      (0..=MICRO_PER_DAY).contains(&i64::from_le_bytes(arr))
    }
    SqlType::TimeTz => decode_time_tz(slice).is_some(),
    SqlType::Timestamp | SqlType::TimestampTz => {
      let Ok(arr): Result<[u8; 8], _> = slice.try_into() else {
        return false;
      };
      Timestamp::from_microsecond(i64::from_le_bytes(arr)).is_ok()
    }
    _ => true,
  }
}

/// Validates every slot of a varlen array buffer at `from_bytes` entry.
pub(super) fn validate_varlen_elem_li(
  raw: &[u8],
  ty: SqlType,
  has_null: bool,
  bitmap_start: usize,
  offset_start: usize,
  blob_start: usize,
  elem_cnt: usize,
) -> bool {
  let needs_value_check = has_null
    || is_text_like_elem(ty)
    || matches!(
      ty,
      SqlType::Jsonb
        | SqlType::Vector
        | SqlType::Inet
        | SqlType::Cidr
        | SqlType::Numeric
        | SqlType::Bit
        | SqlType::VarBit
        | SqlType::TsVector
        | SqlType::TsQuery
    );
  if !needs_value_check {
    return true;
  }
  for idx in 0..elem_cnt {
    let Some(present) = is_present(raw, has_null, bitmap_start, idx) else {
      return false;
    };
    let pos = offset_start + idx * 4;
    let (Some(rel_start), Some(rel_end)) = (read_u32(raw, pos), read_u32(raw, pos + 4)) else {
      return false;
    };
    if !present {
      if rel_start != rel_end {
        return false;
      }
      continue;
    }
    let (Some(start), Some(end)) = (
      blob_start.checked_add(rel_start as usize),
      blob_start.checked_add(rel_end as usize),
    ) else {
      return false;
    };
    let Some(slice) = raw.get(start..end) else {
      return false;
    };
    if !validate_varlen_slot(ty, slice) {
      return false;
    }
  }
  true
}

#[inline]
fn validate_varlen_slot(ty: SqlType, slice: &[u8]) -> bool {
  if is_text_like_elem(ty) {
    return from_utf8(slice).is_ok();
  }
  match ty {
    SqlType::Jsonb => JsonbRef::from_bytes(slice).is_some(),
    SqlType::Vector => {
      slice.len().is_multiple_of(4)
        && slice
          .as_chunks::<4>()
          .0
          .iter()
          .all(|chunk| f32::from_le_bytes(*chunk).is_finite())
    }
    SqlType::Inet | SqlType::Cidr => decode_inet_bytes(slice).is_some(),
    SqlType::Numeric => from_utf8(slice)
      .ok()
      .is_some_and(|s| s.parse::<SqlDecimal>().is_ok()),
    SqlType::Bit | SqlType::VarBit => BitRef::from_wire(slice).is_ok(),
    SqlType::TsVector => TsVectorRef::from_wire(slice).is_ok(),
    SqlType::TsQuery => TsQueryRef::from_wire(slice).is_ok(),
    _ => true,
  }
}

/// Reads one little-endian `u32` at `pos`.
#[inline]
fn read_u32(raw: &[u8], pos: usize) -> Option<u32> {
  Some(u32::from_le_bytes(raw.get(pos..pos + 4)?.try_into().ok()?))
}

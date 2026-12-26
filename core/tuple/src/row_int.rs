//! Row v2 minimal-width integer codecs and date wire mapping.
//!
//! Row v2 stores signed and unsigned integers in the narrowest little-endian
//! width that preserves the value: one, two, four or eight bytes.
//! [`encode_date_wire`] and [`decode_date_wire`] map PostgreSQL `date` day
//! counts (including the `i32::MIN`/`i32::MAX` infinity sentinels) onto the
//! signed `i64` wire/key space.

use crate::{
  error::{Error, Result},
  key_codec::TupleBuf,
};

/// Smallest finite PostgreSQL date day count (excluding the `i32::MIN` `-infinity` sentinel).
const FINITE_DATE_MIN: i64 = i32::MIN as i64 + 1;
/// Largest finite PostgreSQL date day count (excluding the `i32::MAX` `infinity` sentinel).
const FINITE_DATE_MAX: i64 = i32::MAX as i64 - 1;

/// Maps a PostgreSQL `date` day count onto the signed wire/key space.
///
/// `i32::MIN` and `i32::MAX` are the `-infinity`/`+infinity` sentinels,
/// promoted to `i64::MIN`/`i64::MAX` so finite day counts never collide with
/// them and index order stays strictly ascending.
#[inline]
pub const fn encode_date_wire(days: i32) -> i64 {
  match days {
    i32::MIN => i64::MIN,
    i32::MAX => i64::MAX,
    _ => days as i64,
  }
}

/// Reverses [`encode_date_wire`], rejecting out-of-range and unpromoted sentinel values.
///
/// Only `i64::MIN`, `i64::MAX`, and the open finite interval
/// `(i32::MIN + 1)..=(i32::MAX - 1)` are accepted; `i32::MIN as i64`,
/// `i32::MAX as i64`, and values outside the promoted range return `None`.
#[inline]
pub const fn decode_date_wire(wire: i64) -> Option<i32> {
  match wire {
    i64::MIN => Some(i32::MIN),
    i64::MAX => Some(i32::MAX),
    FINITE_DATE_MIN..=FINITE_DATE_MAX => Some(wire as i32),
    _ => None,
  }
}

/// Appends one signed integer in the minimal Row v2 little-endian width.
pub fn encode_v2_i64<B: TupleBuf>(value: i64, out: &mut B) {
  if let Ok(value) = i8::try_from(value) {
    out.push(value as u8);
  } else if let Ok(value) = i16::try_from(value) {
    out.extend_from_slice(&value.to_le_bytes());
  } else if let Ok(value) = i32::try_from(value) {
    out.extend_from_slice(&value.to_le_bytes());
  } else {
    out.extend_from_slice(&value.to_le_bytes());
  }
}

/// Reads one signed Row v2 integer stored in one, two, four or eight bytes.
pub fn decode_v2_i64(raw: &[u8]) -> Result<i64> {
  Ok(match raw.len() {
    1 => i64::from(raw[0] as i8),
    2 => i64::from(i16::from_le_bytes(raw.try_into().map_err(|_| {
      Error::InvalidLength {
        kind: "i16 v2 integer",
        actual: raw.len(),
      }
    })?)),
    4 => i64::from(i32::from_le_bytes(raw.try_into().map_err(|_| {
      Error::InvalidLength {
        kind: "i32 v2 integer",
        actual: raw.len(),
      }
    })?)),
    8 => i64::from_le_bytes(raw.try_into().map_err(|_| Error::InvalidLength {
      kind: "i64 v2 integer",
      actual: raw.len(),
    })?),
    _ => {
      return Err(Error::InvalidLength {
        kind: "signed v2 integer",
        actual: raw.len(),
      });
    }
  })
}

/// Appends one unsigned integer in the minimal Row v2 little-endian width.
pub fn encode_v2_u64<B: TupleBuf>(value: u64, out: &mut B) {
  if let Ok(value) = u8::try_from(value) {
    out.push(value);
  } else if let Ok(value) = u16::try_from(value) {
    out.extend_from_slice(&value.to_le_bytes());
  } else if let Ok(value) = u32::try_from(value) {
    out.extend_from_slice(&value.to_le_bytes());
  } else {
    out.extend_from_slice(&value.to_le_bytes());
  }
}

/// Reads one unsigned Row v2 integer stored in one, two, four or eight bytes.
pub fn decode_v2_u64(raw: &[u8]) -> Result<u64> {
  Ok(match raw.len() {
    1 => u64::from(raw[0]),
    2 => u64::from(u16::from_le_bytes(raw.try_into().map_err(|_| {
      Error::InvalidLength {
        kind: "u16 v2 integer",
        actual: raw.len(),
      }
    })?)),
    4 => u64::from(u32::from_le_bytes(raw.try_into().map_err(|_| {
      Error::InvalidLength {
        kind: "u32 v2 integer",
        actual: raw.len(),
      }
    })?)),
    8 => u64::from_le_bytes(raw.try_into().map_err(|_| Error::InvalidLength {
      kind: "u64 v2 integer",
      actual: raw.len(),
    })?),
    _ => {
      return Err(Error::InvalidLength {
        kind: "unsigned v2 integer",
        actual: raw.len(),
      });
    }
  })
}

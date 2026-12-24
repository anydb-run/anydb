//! Direct integer, date, time and timestamp hashing fast paths.
//!
//! Avoids per-row `SmallVec` / `HashSink` byte encoding for fixed-width scalar
//! lanes and keeps `HashJoinExec` build, probe, Grace spill and
//! [`RuntimeFilter`](super::RuntimeFilter) on identical hash functions.

use anydb_base::{Datum, SPLITMIX_GAMMA, SPLITMIX_MIX1, SPLITMIX_MIX2, SqlDecimal, splitmix64};
use jiff::Timestamp;

use crate::{
  chunk::ColumnVec,
  error::{Error, Result},
};

/// Pre-mixed high word for negative two's-complement 64-bit signed integers.
const NEG_SIGN_MIX: u64 = mix_u64(u64::MAX);
/// Domain separator for direct `DATE` hashes.
const DATE_HASH_TAG: u64 = 0x517c_c1b7_2722_0a95;
/// Domain separator for direct `TIME` hashes.
const TIME_HASH_TAG: u64 = 0x9e37_79b9_7f4a_7c15;
/// Domain separator for direct `TIMESTAMP` hashes.
const TIMESTAMP_HASH_TAG: u64 = 0xd6e8_feb8_6659_fd93;

/// Result of attempting a direct hash without `HashSink` byte encoding.
pub(super) enum DirectHash {
  Hit(u64),
  Null,
  Fallback,
}

/// SplitMix64 finalizer shared across direct integer and partition hashing.
#[inline]
pub(crate) const fn mix_u64(mut value: u64) -> u64 {
  value = (value ^ (value >> 30)).wrapping_mul(SPLITMIX_MIX1);
  value = (value ^ (value >> 27)).wrapping_mul(SPLITMIX_MIX2);
  value ^ (value >> 31)
}

/// Computes a depth-seeded hash partition in `0..part_cnt`.
#[inline]
pub(crate) fn salted_partition(key: &[u8], depth: u8, part_cnt: u16) -> usize {
  let h = ihash::hash64(key);
  let mixed = if depth == 0 {
    h
  } else {
    let rotated = h.rotate_left((u32::from(depth).wrapping_mul(17)) & 63);
    splitmix64(rotated.wrapping_add(u64::from(depth).wrapping_mul(SPLITMIX_GAMMA)))
  };
  (mixed % u64::from(part_cnt)) as usize
}

/// Derives the next recursive spill partition salt from the current salt and depth.
#[inline]
pub(crate) const fn next_spill_salt(salt: u64, depth: u8) -> u64 {
  salt
    .wrapping_mul(SPLITMIX_GAMMA)
    .wrapping_add((depth as u64).saturating_add(1))
}

/// Direct hash for any signed integer widened to `i64`.
///
/// Bit-for-bit identical to `HashJoinExec::direct_int_hash` over the same
/// integer widened to `i128`.
#[inline]
pub(crate) const fn direct_i64_hash(value: i64) -> u64 {
  let lo = value as u64;
  if value >= 0 {
    mix_u64(lo)
  } else {
    mix_u64(lo ^ NEG_SIGN_MIX)
  }
}

/// Direct hash for any unsigned integer widened to `u64`.
///
/// Agrees with [`direct_i64_hash`] on `0..=i64::MAX`.
#[inline]
pub(crate) const fn direct_u64_hash(value: u64) -> u64 {
  mix_u64(value)
}

/// Direct hash for a signed 128-bit integer.
#[inline]
pub(crate) const fn direct_i128_hash(value: i128) -> u64 {
  let bits = value as u128;
  let lo = bits as u64;
  let hi = (bits >> 64) as u64;
  if hi == 0 {
    mix_u64(lo)
  } else {
    mix_u64(lo ^ mix_u64(hi))
  }
}

/// Direct hash for an unsigned 128-bit integer.
#[inline]
pub(crate) fn direct_u128_hash(value: u128) -> u64 {
  let tag = if i128::try_from(value).is_ok() {
    0_u64
  } else {
    1_u64
  };
  let lo = value as u64;
  let hi = (value >> 64) as u64;
  if hi == 0 && tag == 0 {
    mix_u64(lo)
  } else {
    mix_u64(lo ^ mix_u64(hi ^ tag.rotate_left(32)))
  }
}

/// Direct hash for a `DATE` value (days since Unix epoch).
#[inline]
pub(crate) const fn direct_date_hash(days: i32) -> u64 {
  mix_u64((days as u32 as u64) ^ DATE_HASH_TAG)
}

/// Direct hash for a `TIME` value (microseconds since midnight).
#[inline]
pub(crate) const fn direct_time_hash(micro: i64) -> u64 {
  mix_u64((micro as u64) ^ TIME_HASH_TAG)
}

/// Direct hash for a `TIMESTAMP` value matching `(second, subsec_nanosecond)`.
#[inline]
pub(crate) fn direct_timestamp_hash(value: Timestamp) -> u64 {
  let sec = value.as_second() as u64;
  let nsec = value.subsec_nanosecond() as u64;
  mix_u64(sec ^ mix_u64(nsec ^ TIMESTAMP_HASH_TAG))
}

/// Direct hash for a unified-domain numeric value normalized to `f64`.
#[inline]
pub(crate) fn direct_unified_f64_hash(value: f64) -> u64 {
  let bits = if value == 0.0 {
    0.0_f64.to_bits()
  } else if value.is_nan() {
    f64::NAN.to_bits()
  } else {
    value.to_bits()
  };
  mix_u64(bits)
}

/// Order-sensitive combiner for multi-column exact integer tuple hashing.
#[inline]
pub(crate) const fn combine_int_hash(acc: u64, elem_hash: u64) -> u64 {
  mix_u64(acc.rotate_left(17) ^ elem_hash)
}

/// Directly hashes one integer-domain datum without byte encoding.
#[inline]
pub(crate) fn direct_int_hash_datum(value: Datum<'_>) -> Option<u64> {
  Some(match value {
    Datum::Null => return None,
    Datum::Bool(val) => direct_u64_hash(u64::from(val)),
    Datum::Int1(val) => direct_i64_hash(i64::from(val)),
    Datum::Int2(val) => direct_i64_hash(i64::from(val)),
    Datum::Int4(val) => direct_i64_hash(i64::from(val)),
    Datum::Int8(val) => direct_i64_hash(val),
    Datum::Int128(val) => direct_i128_hash(val.get()),
    Datum::Uint1(val) => direct_u64_hash(u64::from(val)),
    Datum::Uint2(val) => direct_u64_hash(u64::from(val)),
    Datum::Uint4(val) => direct_u64_hash(u64::from(val)),
    Datum::Uint8(val) => direct_u64_hash(val),
    Datum::Oid(val) => direct_u64_hash(u64::from(val)),
    Datum::Uint128(val) => direct_u128_hash(val.get()),
    _ => return None,
  })
}

/// Attempts a direct hash in `ExactInt` mode without `HashSink`.
#[inline]
pub(super) fn direct_hash_exact(key: Datum<'_>) -> DirectHash {
  match key {
    Datum::Null => DirectHash::Null,
    Datum::Bool(val) => DirectHash::Hit(direct_u64_hash(u64::from(val))),
    Datum::Int1(val) => DirectHash::Hit(direct_i64_hash(i64::from(val))),
    Datum::Int2(val) => DirectHash::Hit(direct_i64_hash(i64::from(val))),
    Datum::Int4(val) => DirectHash::Hit(direct_i64_hash(i64::from(val))),
    Datum::Int8(val) => DirectHash::Hit(direct_i64_hash(val)),
    Datum::Int128(val) => DirectHash::Hit(direct_i128_hash(val.get())),
    Datum::Uint1(val) => DirectHash::Hit(direct_u64_hash(u64::from(val))),
    Datum::Uint2(val) => DirectHash::Hit(direct_u64_hash(u64::from(val))),
    Datum::Uint4(val) => DirectHash::Hit(direct_u64_hash(u64::from(val))),
    Datum::Uint8(val) => DirectHash::Hit(direct_u64_hash(val)),
    Datum::Oid(val) => DirectHash::Hit(direct_u64_hash(u64::from(val))),
    Datum::Uint128(val) => DirectHash::Hit(direct_u128_hash(val.get())),
    Datum::Date(val) => DirectHash::Hit(direct_date_hash(val)),
    Datum::Time(val) => DirectHash::Hit(direct_time_hash(val)),
    Datum::Timestamp(val) => DirectHash::Hit(direct_timestamp_hash(val)),
    _ => DirectHash::Fallback,
  }
}

/// Attempts a direct hash in `Unified` mode without `HashSink`.
#[inline]
pub(super) fn direct_hash_unified(key: Datum<'_>) -> DirectHash {
  match key {
    Datum::Null => DirectHash::Null,
    Datum::Int1(val) => DirectHash::Hit(direct_unified_f64_hash(f64::from(val))),
    Datum::Int2(val) => DirectHash::Hit(direct_unified_f64_hash(f64::from(val))),
    Datum::Int4(val) => DirectHash::Hit(direct_unified_f64_hash(f64::from(val))),
    Datum::Int8(val) => DirectHash::Hit(direct_unified_f64_hash(val as f64)),
    Datum::Int128(val) => DirectHash::Hit(direct_unified_f64_hash(val.get() as f64)),
    Datum::Uint1(val) => DirectHash::Hit(direct_unified_f64_hash(f64::from(val))),
    Datum::Uint2(val) => DirectHash::Hit(direct_unified_f64_hash(f64::from(val))),
    Datum::Uint4(val) => DirectHash::Hit(direct_unified_f64_hash(f64::from(val))),
    Datum::Uint8(val) => DirectHash::Hit(direct_unified_f64_hash(val as f64)),
    Datum::Uint128(val) => DirectHash::Hit(direct_unified_f64_hash(val.get() as f64)),
    Datum::Oid(val) => DirectHash::Hit(direct_unified_f64_hash(f64::from(val))),
    Datum::Float4(val) => DirectHash::Hit(direct_unified_f64_hash(f64::from(val))),
    Datum::Float8(val) => DirectHash::Hit(direct_unified_f64_hash(val)),
    Datum::Numeric(value) => match value {
      SqlDecimal::NaN => DirectHash::Hit(direct_unified_f64_hash(f64::NAN)),
      SqlDecimal::Infinity => DirectHash::Hit(direct_unified_f64_hash(f64::INFINITY)),
      SqlDecimal::NegInfinity => DirectHash::Hit(direct_unified_f64_hash(f64::NEG_INFINITY)),
      SqlDecimal::Small(_) | SqlDecimal::Big(_) => match value.to_f64_lossy() {
        Some(number) => DirectHash::Hit(direct_unified_f64_hash(number)),
        None => DirectHash::Fallback,
      },
    },
    Datum::Date(val) => DirectHash::Hit(direct_date_hash(val)),
    Datum::Time(val) => DirectHash::Hit(direct_time_hash(val)),
    Datum::Timestamp(val) => DirectHash::Hit(direct_timestamp_hash(val)),
    _ => DirectHash::Fallback,
  }
}

/// Returns the bitmap only when at least one word holds a set null bit.
#[inline]
pub(super) fn active_null_words(lane: &ColumnVec) -> Option<&[u64]> {
  lane
    .null_word_li()
    .filter(|words| words.iter().any(|&word| word != 0))
}

#[inline]
pub(super) fn is_null_bit(word_li: &[u64], phys: usize) -> bool {
  word_li
    .get(phys / 64)
    .is_some_and(|word| word & (1_u64 << (phys % 64)) != 0)
}

pub(super) fn hash_fixed_lane<T: Copy>(
  value_li: &[T],
  null_words: Option<&[u64]>,
  sel_li: Option<&[u32]>,
  row_len: usize,
  out: &mut Vec<Option<u64>>,
  mut hash_fn: impl FnMut(T) -> u64,
) -> Result<()> {
  match (sel_li, null_words) {
    (None, None) => {
      let slice = value_li.get(..row_len).ok_or(Error::RowWidth)?;
      for &value in slice {
        out.push(Some(hash_fn(value)));
      }
    }
    (None, Some(words)) => {
      let slice = value_li.get(..row_len).ok_or(Error::RowWidth)?;
      for (phys, &value) in slice.iter().enumerate() {
        if is_null_bit(words, phys) {
          out.push(None);
        } else {
          out.push(Some(hash_fn(value)));
        }
      }
    }
    (Some(sel), None) => {
      for &phys in sel {
        let &value = value_li.get(phys as usize).ok_or(Error::RowWidth)?;
        out.push(Some(hash_fn(value)));
      }
    }
    (Some(sel), Some(words)) => {
      for &phys in sel {
        let phys = phys as usize;
        let &value = value_li.get(phys).ok_or(Error::RowWidth)?;
        if is_null_bit(words, phys) {
          out.push(None);
        } else {
          out.push(Some(hash_fn(value)));
        }
      }
    }
  }
  Ok(())
}

pub(super) fn append_fixed_lane_non_null<T: Copy>(
  value_li: &[T],
  null_words: Option<&[u64]>,
  sel_li: Option<&[u32]>,
  row_len: usize,
  out: &mut impl FnMut(u64),
  mut hash_fn: impl FnMut(T) -> u64,
) {
  match (sel_li, null_words) {
    (None, None) => {
      if let Some(slice) = value_li.get(..row_len) {
        for &value in slice {
          out(hash_fn(value));
        }
      }
    }
    (None, Some(words)) => {
      if let Some(slice) = value_li.get(..row_len) {
        for (phys, &value) in slice.iter().enumerate() {
          if !is_null_bit(words, phys) {
            out(hash_fn(value));
          }
        }
      }
    }
    (Some(sel), None) => {
      for &phys in sel {
        if let Some(&value) = value_li.get(phys as usize) {
          out(hash_fn(value));
        }
      }
    }
    (Some(sel), Some(words)) => {
      for &phys in sel {
        let phys = phys as usize;
        if !is_null_bit(words, phys)
          && let Some(&value) = value_li.get(phys)
        {
          out(hash_fn(value));
        }
      }
    }
  }
}

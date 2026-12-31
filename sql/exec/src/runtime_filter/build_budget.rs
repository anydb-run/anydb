//! Budgeted runtime-filter construction over borrowed keys.

use core::mem::size_of;

use anydb_base::Datum;
use anydb_spi_type::SqlType;
use xor_filter::{Bf8, DEFAULT_BITS_PER_KEY, FastLocalBloomBuilder};

use super::{MAX_BLOOM_KEY_CNT, NumericHash, RuntimeFilter, hash_datum_mode};
use crate::error::Result;

/// Capacity of a freshly grown non-empty `Vec` holding `len` elements.
pub(super) fn vec_growth_capacity(len: usize) -> Option<usize> {
  len.max(4).checked_next_power_of_two()
}

/// Peak bytes of Bf8 construction including the input hash vector, build
/// scratch buffers and the owned fingerprint array.
///
/// Uses the allocation-free estimate exposed by `xor_filter` itself so
/// over-budget inputs are rejected before reserving temporary `Scratch`
/// vectors.
fn bf8_build_peak_byte(key_cnt: usize, hash_cap: usize) -> Option<usize> {
  let hash_byte = hash_cap.checked_mul(size_of::<u64>())?;
  if key_cnt == 0 {
    return Some(hash_byte);
  }
  Bf8::build_peak_bytes(key_cnt)?.checked_add(hash_byte)
}

/// Peak bytes of constructing either filter body while the input hash vector
/// is still resident.
pub(crate) fn filter_build_peak_byte(key_cnt: usize, hash_cap: usize) -> Option<usize> {
  let hash_byte = hash_cap.checked_mul(size_of::<u64>())?;
  if key_cnt <= MAX_BLOOM_KEY_CNT {
    Some(
      hash_byte.saturating_add(FastLocalBloomBuilder::byte_len_for_keys(
        key_cnt,
        DEFAULT_BITS_PER_KEY,
      )?),
    )
  } else {
    bf8_build_peak_byte(key_cnt, hash_cap)
  }
}

impl RuntimeFilter {
  /// Builds a filter while bounding temporary hash storage.
  ///
  /// Exceeding `budget_byte` disables the filter optimization instead of
  /// failing the query; all temporary buffers are released on return.
  pub(crate) fn build_mode_budget<'a, I>(
    key_li: I,
    ty: SqlType,
    build_has_null: bool,
    mode: NumericHash,
    budget_byte: usize,
  ) -> Result<Self>
  where
    I: IntoIterator<Item = Datum<'a>>,
  {
    let disabled = || Self {
      body: None,
      build_has_null,
      mode,
    };
    if budget_byte < size_of::<u64>() {
      return Ok(disabled());
    }
    let max_len = budget_byte / size_of::<u64>();
    let mut hash_li: Vec<u64> = Vec::new();
    for key in key_li {
      let Some(hash) = hash_datum_mode(key, ty, mode) else {
        continue;
      };
      if hash_li.len() >= max_len {
        return Ok(disabled());
      }
      if hash_li.len() == hash_li.capacity() {
        let next_cap = hash_li.capacity().saturating_mul(2).max(16).min(max_len);
        if next_cap <= hash_li.capacity() {
          return Ok(disabled());
        }
        hash_li.reserve_exact(next_cap - hash_li.len());
      }
      hash_li.push(hash);
    }
    if hash_li.is_empty() {
      return Ok(disabled());
    }
    if filter_build_peak_byte(hash_li.len(), hash_li.capacity())
      .is_none_or(|peak| peak > budget_byte)
    {
      return Ok(disabled());
    }
    Self::from_hash_li(hash_li, build_has_null, mode)
  }
}

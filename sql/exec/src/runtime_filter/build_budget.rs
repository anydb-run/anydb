//! Budgeted runtime-filter construction over borrowed keys.

use core::mem::size_of;

use anydb_base::{Datum, SqlType};
use xor_filter::Desc;

use super::{
  MAX_BLOOM_KEY_CNT, NumericHash, RuntimeFilter, bloom::bloom_byte_for_keys, hash_datum_mode,
};
use crate::error::Result;

/// Capacity of a freshly grown non-empty `Vec` holding `len` elements.
pub(super) fn vec_growth_capacity(len: usize) -> usize {
  len.max(4).checked_next_power_of_two().unwrap_or(usize::MAX)
}

/// Peak bytes of Bf8 construction including the input hash vector, build
/// scratch buffers and the owned fingerprint array.
fn bf8_build_peak_byte(key_cnt: usize, hash_cap: usize) -> Option<usize> {
  let hash_byte = hash_cap.checked_mul(size_of::<u64>())?;
  if key_cnt == 0 {
    return Some(hash_byte);
  }
  let desc = Desc::for_size(key_cnt).ok()?;
  let fp_len = desc.fingerprint_len();
  let seg_count = usize::try_from(desc.seg_count_len / desc.seg_len).ok()?;
  let block_bits = seg_count
    .checked_mul(2)?
    .checked_add(2)?
    .checked_next_power_of_two()?
    .trailing_zeros()
    .max(1);
  let start_pos_len = 1usize.checked_shl(block_bits)?;
  let scratch_byte = fp_len
    .saturating_mul(size_of::<u32>())
    .saturating_add(fp_len)
    .saturating_add(fp_len.saturating_mul(size_of::<u64>()))
    .saturating_add(key_cnt.saturating_add(1))
    .saturating_add(key_cnt)
    .saturating_add(key_cnt.saturating_add(1).saturating_mul(size_of::<u64>()))
    .saturating_add(start_pos_len.saturating_mul(size_of::<usize>()));
  Some(
    scratch_byte
      .saturating_add(fp_len)
      .saturating_add(hash_byte),
  )
}

/// Peak bytes of constructing either filter body while the input hash vector
/// is still resident.
pub(super) fn filter_build_peak_byte(key_cnt: usize, hash_cap: usize) -> Option<usize> {
  let hash_byte = hash_cap.checked_mul(size_of::<u64>())?;
  if key_cnt <= MAX_BLOOM_KEY_CNT {
    Some(hash_byte.saturating_add(bloom_byte_for_keys(key_cnt)?))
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

#[cfg(test)]
mod tests {
  use core::mem::size_of;

  use anydb_base::{Datum, SqlType};

  use super::{NumericHash, RuntimeFilter, filter_build_peak_byte};
  use crate::runtime_filter::MAX_BLOOM_KEY_CNT;

  #[test]
  fn bf8_budget_includes_hash_vector_and_build_scratch() {
    let key_cnt = MAX_BLOOM_KEY_CNT.saturating_add(1);
    let hash_byte = key_cnt.saturating_mul(size_of::<u64>());
    let peak = filter_build_peak_byte(key_cnt, key_cnt).expect("bf8 peak");
    assert!(peak > hash_byte);
    let values: Vec<i64> = (0..key_cnt as i64).collect();
    let filter = RuntimeFilter::build_mode_budget(
      values.iter().map(|&value| Datum::Int8(value)),
      SqlType::Int8,
      false,
      NumericHash::ExactInt,
      hash_byte,
    )
    .expect("budget build");
    assert!(!filter.is_enabled());
  }
}

//! Compact `#![no_std]` Elias-Fano codec for non-decreasing `u64` sequences.

#![no_std]

extern crate alloc;

mod codec;
mod error;
mod simd;
mod view;

use alloc::{vec, vec::Vec};

use codec::{
  HEADER_LEN, SELECT_STRIDE, Words, calc_low_bit, encode_header, low_mask, lower_word_count,
  pack_lower, safe_shr, select_sample_count, validate_and_parse,
};
pub use error::Error;
use simd::ENCODE_BATCH;
pub use view::{EliasFanoRef, Iter};

struct EncodeState {
  len: usize,
  low_bit: u8,
  mask: u64,
  lower: Vec<u64>,
  upper: Vec<u64>,
  select_index: Vec<u64>,
  bit_pos: usize,
  idx: usize,
}

impl EncodeState {
  fn new(len: usize, max_val: u64) -> Result<Self, Error> {
    let low_bit = calc_low_bit(max_val, len);
    let mask = low_mask(low_bit);
    let max_high = safe_shr(max_val, low_bit);

    let lower_words = lower_word_count(len as u64, low_bit)?;
    let upper_bits = len
      .checked_add(usize::try_from(max_high).map_err(|_| Error::InvalidLayout)?)
      .ok_or(Error::InvalidLayout)?;
    let upper_words = upper_bits.div_ceil(64);
    let select_len = select_sample_count(len);

    Ok(Self {
      len,
      low_bit,
      mask,
      lower: vec![0u64; lower_words],
      upper: vec![0u64; upper_words],
      select_index: vec![0u64; select_len],
      bit_pos: 0,
      idx: 0,
    })
  }

  #[inline(always)]
  fn push_u64_batch(&mut self, lo_slice: &[u64], hi_slice: &[u64]) {
    let low_bit_usize = self.low_bit as usize;
    for (&lo, &hi) in lo_slice.iter().zip(hi_slice.iter()) {
      pack_lower(&mut self.lower, &mut self.bit_pos, lo, low_bit_usize);
      let pos = self.idx + (hi as usize);
      self.upper[pos >> 6] |= 1u64 << (pos & 63);
      if (self.idx & (SELECT_STRIDE - 1)) == 0 {
        self.select_index[self.idx / SELECT_STRIDE] = pos as u64;
      }
      self.idx += 1;
    }
  }

  #[inline(always)]
  fn push_u32_batch(&mut self, lo_slice: &[u32], hi_slice: &[u32]) {
    let low_bit_usize = self.low_bit as usize;
    for (&lo, &hi) in lo_slice.iter().zip(hi_slice.iter()) {
      pack_lower(
        &mut self.lower,
        &mut self.bit_pos,
        u64::from(lo),
        low_bit_usize,
      );
      let pos = self.idx + (hi as usize);
      self.upper[pos >> 6] |= 1u64 << (pos & 63);
      if (self.idx & (SELECT_STRIDE - 1)) == 0 {
        self.select_index[self.idx / SELECT_STRIDE] = pos as u64;
      }
      self.idx += 1;
    }
  }

  fn finish(self) -> EliasFano {
    EliasFano {
      len: self.len,
      low_bit: self.low_bit,
      lower: self.lower,
      upper: self.upper,
      select_index: self.select_index,
    }
  }
}

/// Estimates the serialized size in bytes for `len` non-decreasing values
/// whose maximum is `max_val`.
#[inline]
pub const fn estimate_bytes(len: usize, max_val: u64) -> usize {
  if len == 0 {
    return HEADER_LEN;
  }
  let low_bit = calc_low_bit(max_val, len);
  let max_high = safe_shr(max_val, low_bit);
  let lower_words = ((len as u64) * (low_bit as u64)).div_ceil(64) as usize;
  let upper_words = (len + (max_high as usize)).div_ceil(64);
  let select_len = len.div_ceil(SELECT_STRIDE);
  HEADER_LEN + (lower_words + upper_words + select_len) * 8
}

/// Owned Elias-Fano succinct representation of a non-decreasing `u64` sequence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EliasFano {
  len: usize,
  low_bit: u8,
  lower: Vec<u64>,
  upper: Vec<u64>,
  select_index: Vec<u64>,
}

impl EliasFano {
  #[inline]
  fn empty() -> Self {
    Self {
      len: 0,
      low_bit: 0,
      lower: Vec::new(),
      upper: Vec::new(),
      select_index: Vec::new(),
    }
  }

  /// Encodes a non-decreasing sequence using `fearless_simd` batch splitting.
  pub fn from_sorted(val_li: &[u64]) -> Result<Self, Error> {
    if val_li.is_empty() {
      return Ok(Self::empty());
    }
    for pair in val_li.windows(2) {
      if pair[1] < pair[0] {
        return Err(Error::NotSorted);
      }
    }

    let max_val = val_li[val_li.len() - 1];
    let mut state = EncodeState::new(val_li.len(), max_val)?;
    let low_bit = state.low_bit;
    let mask = state.mask;
    if max_val <= u64::from(u32::MAX) && low_bit < 32 {
      simd::encode_u64_as_u32(val_li, low_bit, mask as u32, |lo, hi| {
        state.push_u32_batch(lo, hi);
      });
    } else {
      simd::encode_u64(val_li, low_bit, mask, |lo, hi| {
        state.push_u64_batch(lo, hi);
      });
    }
    Ok(state.finish())
  }

  /// Encodes a non-decreasing `u32` sequence without an intermediate heap `Vec<u64>`.
  pub fn from_sorted_u32(val_li: &[u32]) -> Result<Self, Error> {
    if val_li.is_empty() {
      return Ok(Self::empty());
    }
    for pair in val_li.windows(2) {
      if pair[1] < pair[0] {
        return Err(Error::NotSorted);
      }
    }

    let max_val = u64::from(val_li[val_li.len() - 1]);
    let mut state = EncodeState::new(val_li.len(), max_val)?;
    let low_bit = state.low_bit;
    let mask = state.mask;
    if low_bit < 32 {
      simd::encode_u32(val_li, low_bit, mask as u32, |lo, hi| {
        state.push_u32_batch(lo, hi);
      });
    } else {
      let mut lo_buf = [0u64; ENCODE_BATCH];
      let mut hi_buf = [0u64; ENCODE_BATCH];
      for chunk in val_li.chunks(ENCODE_BATCH) {
        let n = chunk.len();
        for ((&v, lo_dst), hi_dst) in chunk
          .iter()
          .zip(lo_buf[..n].iter_mut())
          .zip(hi_buf[..n].iter_mut())
        {
          let v64 = u64::from(v);
          *lo_dst = v64 & mask;
          *hi_dst = safe_shr(v64, low_bit);
        }
        state.push_u64_batch(&lo_buf[..n], &hi_buf[..n]);
      }
    }
    Ok(state.finish())
  }

  /// Scalar reference encoder used for parity checks and benchmarks.
  #[doc(hidden)]
  pub fn from_sorted_scalar(val_li: &[u64]) -> Result<Self, Error> {
    if val_li.is_empty() {
      return Ok(Self::empty());
    }
    for pair in val_li.windows(2) {
      if pair[1] < pair[0] {
        return Err(Error::NotSorted);
      }
    }

    let max_val = val_li[val_li.len() - 1];
    let mut state = EncodeState::new(val_li.len(), max_val)?;
    let low_bit = state.low_bit;
    let mask = state.mask;
    let mut lo_buf = [0u64; ENCODE_BATCH];
    let mut hi_buf = [0u64; ENCODE_BATCH];
    for chunk in val_li.chunks(ENCODE_BATCH) {
      let n = chunk.len();
      for ((&v, lo_dst), hi_dst) in chunk
        .iter()
        .zip(lo_buf[..n].iter_mut())
        .zip(hi_buf[..n].iter_mut())
      {
        *lo_dst = v & mask;
        *hi_dst = safe_shr(v, low_bit);
      }
      state.push_u64_batch(&lo_buf[..n], &hi_buf[..n]);
    }
    Ok(state.finish())
  }

  /// Returns the number of encoded elements.
  #[inline]
  pub fn len(&self) -> usize {
    self.len
  }

  /// Returns `true` if the sequence contains no elements.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.len == 0
  }

  /// Returns the largest (last) value, or `None` when empty.
  #[inline]
  pub fn max_val(&self) -> Option<u64> {
    self.as_ref().max_val()
  }

  /// Returns the serialized size in bytes.
  #[inline]
  pub fn bytes(&self) -> usize {
    HEADER_LEN + (self.lower.len() + self.upper.len() + self.select_index.len()) * 8
  }

  /// Returns the amortized space usage in bits per entry.
  #[inline]
  pub fn bits_per_entry(&self) -> f64 {
    if self.len == 0 {
      0.0
    } else {
      (self.bytes() as f64 * 8.0) / (self.len as f64)
    }
  }

  /// Borrows a zero-copy view over this sequence.
  #[inline]
  pub fn as_ref(&self) -> EliasFanoRef<'_> {
    EliasFanoRef {
      len: self.len,
      low_bit: self.low_bit,
      lower: Words::Native(&self.lower),
      upper: Words::Native(&self.upper),
      select_index: Words::Native(&self.select_index),
    }
  }

  /// Returns the value at `idx`, or `None` if out of bounds.
  #[inline]
  pub fn get(&self, idx: usize) -> Option<u64> {
    self.as_ref().get(idx)
  }

  /// Decodes values for the common prefix of `idx_li` and `out` using SIMD batching.
  #[inline]
  pub fn get_batch(&self, idx_li: &[usize], out: &mut [Option<u64>]) {
    self.as_ref().get_batch(idx_li, out);
  }

  /// Scalar reference implementation of [`Self::get_batch`] for parity checks and benchmarks.
  #[doc(hidden)]
  #[inline]
  pub fn get_batch_scalar(&self, idx_li: &[usize], out: &mut [Option<u64>]) {
    self.as_ref().get_batch_scalar(idx_li, out);
  }

  /// Returns the first `(index, value)` whose value is greater than or equal to `target`.
  #[inline]
  pub fn next_geq(&self, target: u64) -> Option<(usize, u64)> {
    self.as_ref().next_geq(target)
  }

  /// Returns a forward iterator over all decoded values in order.
  #[inline]
  pub fn iter(&self) -> Iter<'_> {
    self.as_ref().iter()
  }

  /// Appends the serialized wire representation to `out`.
  pub fn encode_to(&self, out: &mut Vec<u8>) {
    out.reserve(self.bytes());
    encode_header(
      out,
      self.len,
      self.low_bit,
      self.upper.len(),
      self.select_index.len(),
    );
    for &w in &self.lower {
      out.extend_from_slice(&w.to_le_bytes());
    }
    for &w in &self.upper {
      out.extend_from_slice(&w.to_le_bytes());
    }
    for &w in &self.select_index {
      out.extend_from_slice(&w.to_le_bytes());
    }
  }

  /// Serializes this sequence to a new byte vector.
  pub fn to_bytes(&self) -> Vec<u8> {
    let mut out = Vec::with_capacity(self.bytes());
    self.encode_to(&mut out);
    out
  }

  pub(crate) fn from_validated_parts(
    len: usize,
    low_bit: u8,
    lower: Vec<u64>,
    upper: Vec<u64>,
    select_index: Vec<u64>,
  ) -> Self {
    Self {
      len,
      low_bit,
      lower,
      upper,
      select_index,
    }
  }

  /// Strictly validates and decodes an owned sequence from wire bytes.
  pub fn from_bytes(buf: &[u8]) -> Result<Self, Error> {
    let parsed = validate_and_parse(buf)?;
    let lower = parsed
      .lower
      .iter()
      .map(|&b| u64::from_le_bytes(b))
      .collect();
    let upper = parsed
      .upper
      .iter()
      .map(|&b| u64::from_le_bytes(b))
      .collect();
    let select_index = parsed
      .select_index
      .iter()
      .map(|&b| u64::from_le_bytes(b))
      .collect();
    Ok(Self {
      len: parsed.len,
      low_bit: parsed.low_bit,
      lower,
      upper,
      select_index,
    })
  }
}

impl From<EliasFanoRef<'_>> for EliasFano {
  /// Materializes an owned [`EliasFano`] from an already-validated view without re-validating.
  fn from(view: EliasFanoRef<'_>) -> Self {
    let lower = (0..view.lower.len()).map(|i| view.lower.get(i)).collect();
    let upper = (0..view.upper.len()).map(|i| view.upper.get(i)).collect();
    let select_index = (0..view.select_index.len())
      .map(|i| view.select_index.get(i))
      .collect();
    Self::from_validated_parts(view.len, view.low_bit, lower, upper, select_index)
  }
}

/// Conservative upper bound in bytes for an encoded Elias-Fano sequence of
/// `len` values whose maximum does not exceed `max_val`.
pub fn upper_bytes(len: u64, max_val: u64) -> u64 {
  if len == 0 {
    return HEADER_LEN as u64;
  }
  let max_low_bit = if max_val == 0 {
    0_u64
  } else {
    u64::from(63 - max_val.leading_zeros())
  };
  let lower_words = len.saturating_mul(max_low_bit).div_ceil(64);
  let upper_words = if max_low_bit == 0 {
    len.saturating_add(max_val).div_ceil(64)
  } else {
    len.saturating_mul(3).div_ceil(64)
  };
  let select_len = len.div_ceil(SELECT_STRIDE as u64);
  (HEADER_LEN as u64).saturating_add(
    lower_words
      .saturating_add(upper_words)
      .saturating_add(select_len)
      .saturating_mul(8),
  )
}

/// Conservative upper bound in bytes across `parts` Elias-Fano partitions
/// totaling `total_len` entries with maximum summed range `max_sum`.
pub fn partition_sum_upper(parts: u64, total_len: u64, max_sum: u64) -> u64 {
  if parts == 0 || total_len == 0 {
    return 0;
  }
  let max_low_bit = if max_sum == 0 {
    0_u64
  } else {
    u64::from(63 - max_sum.leading_zeros())
  };
  let slack = parts.saturating_sub(1);
  let lower_words = total_len
    .saturating_mul(max_low_bit)
    .div_ceil(64)
    .saturating_add(slack);
  let upper_words = total_len
    .saturating_mul(3)
    .div_ceil(64)
    .saturating_add(slack);
  let select_words = total_len
    .div_ceil(SELECT_STRIDE as u64)
    .saturating_add(slack);
  parts.saturating_mul(HEADER_LEN as u64).saturating_add(
    lower_words
      .saturating_add(upper_words)
      .saturating_add(select_words)
      .saturating_mul(8),
  )
}

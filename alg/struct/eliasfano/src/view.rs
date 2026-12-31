//! Zero-copy borrowed view and forward iterator over Elias-Fano data.

use core::fmt;

use crate::{
  codec::{
    SELECT_STRIDE, Words, combine, low_mask, lower_get, safe_shr, select_in_word,
    validate_and_parse,
  },
  error::Error,
  simd,
};

/// Zero-copy borrowed view over serialized Elias-Fano bytes or owned storage.
#[derive(Clone, Copy)]
pub struct EliasFanoRef<'a> {
  pub(crate) len: usize,
  pub(crate) low_bit: u8,
  pub(crate) lower: Words<'a>,
  pub(crate) upper: Words<'a>,
  pub(crate) select_index: Words<'a>,
}

impl<'a> EliasFanoRef<'a> {
  /// Validates and borrows an Elias-Fano sequence directly from serialized bytes.
  pub fn from_bytes(buf: &'a [u8]) -> Result<Self, Error> {
    let parsed = validate_and_parse(buf)?;
    Ok(Self {
      len: parsed.len,
      low_bit: parsed.low_bit,
      lower: Words::LeBytes(parsed.lower),
      upper: Words::LeBytes(parsed.upper),
      select_index: Words::LeBytes(parsed.select_index),
    })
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
    if self.len == 0 {
      None
    } else {
      self.get(self.len - 1)
    }
  }

  /// Returns the value at `idx`, or `None` if out of bounds.
  #[inline]
  pub fn get(&self, idx: usize) -> Option<u64> {
    if idx >= self.len {
      return None;
    }
    Some(self.get_unchecked_valid(idx))
  }

  /// Decodes values for the common prefix of `idx_li` and `out` using SIMD batching.
  pub fn get_batch(&self, idx_li: &[usize], out: &mut [Option<u64>]) {
    let count = idx_li.len().min(out.len());
    let (idx_chunks, idx_rem) = idx_li[..count].as_chunks::<4>();
    let (out_chunks, out_rem) = out[..count].as_chunks_mut::<4>();

    if !idx_chunks.is_empty() {
      if self.low_bit == 0 || self.low_bit == 64 {
        for (idxs, dst) in idx_chunks.iter().zip(out_chunks.iter_mut()) {
          for k in 0..4 {
            dst[k] = self.get(idxs[k]);
          }
        }
      } else {
        simd::get_batch_chunks(self, idx_chunks, out_chunks);
      }
    }

    for (&idx, dst) in idx_rem.iter().zip(out_rem.iter_mut()) {
      *dst = self.get(idx);
    }
  }

  /// Scalar reference implementation of [`Self::get_batch`] for parity checks and benchmarks.
  #[doc(hidden)]
  pub fn get_batch_scalar(&self, idx_li: &[usize], out: &mut [Option<u64>]) {
    let count = idx_li.len().min(out.len());
    for (&idx, dst) in idx_li[..count].iter().zip(out[..count].iter_mut()) {
      *dst = self.get(idx);
    }
  }

  /// Returns the first `(index, value)` whose value is greater than or equal to `target`.
  pub fn next_geq(&self, target: u64) -> Option<(usize, u64)> {
    if self.len == 0 {
      return None;
    }
    let target_hi = safe_shr(target, self.low_bit);
    let target_lo = target & low_mask(self.low_bit);
    if target_hi > self.max_high() {
      return None;
    }

    let (mut idx, mut pos) = if target_hi == 0 {
      (0, self.select_index.get(0) as usize)
    } else {
      let need_zero = target_hi - 1;
      let select_len = self.select_index.len();
      let mut lo = 0usize;
      let mut hi = select_len;
      while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let sample_h = self.select_index.get(mid) - (mid * SELECT_STRIDE) as u64;
        if sample_h < target_hi {
          lo = mid + 1;
        } else {
          hi = mid;
        }
      }
      let (start_pos, rem_zero) = if lo == 0 {
        (0usize, need_zero as usize)
      } else {
        let k = lo - 1;
        let sample_pos = self.select_index.get(k);
        let sample_h = sample_pos - (k * SELECT_STRIDE) as u64;
        ((sample_pos as usize) + 1, (need_zero - sample_h) as usize)
      };
      let zero_pos = self.select_zero_from(start_pos, rem_zero)?;
      let idx = zero_pos - (need_zero as usize);
      if idx >= self.len {
        return None;
      }
      let one_pos = self.next_one_from(zero_pos + 1)?;
      (idx, one_pos)
    };

    let first_hi = (pos - idx) as u64;
    if first_hi > target_hi {
      return Some((
        idx,
        combine(
          first_hi,
          lower_get(self.lower, idx, self.low_bit),
          self.low_bit,
        ),
      ));
    }
    let first_lo = lower_get(self.lower, idx, self.low_bit);
    if first_lo >= target_lo {
      return Some((idx, combine(first_hi, first_lo, self.low_bit)));
    }

    const LINEAR_LIMIT: usize = 16;
    let mut steps = 0usize;
    while steps < LINEAR_LIMIT {
      idx += 1;
      if idx >= self.len {
        return None;
      }
      pos = self.next_one_from(pos + 1)?;
      let h = (pos - idx) as u64;
      if h > target_hi {
        return Some((
          idx,
          combine(h, lower_get(self.lower, idx, self.low_bit), self.low_bit),
        ));
      }
      let lo = lower_get(self.lower, idx, self.low_bit);
      if lo >= target_lo {
        return Some((idx, combine(h, lo, self.low_bit)));
      }
      steps += 1;
    }

    // Fall back to binary search on very long equal-high runs.
    let mut bs_lo = idx + 1;
    let mut bs_hi = self.len;
    let select_len = self.select_index.len();
    let mut s_lo = bs_lo / SELECT_STRIDE;
    let mut s_hi = select_len;
    while s_lo < s_hi {
      let mid = s_lo + (s_hi - s_lo) / 2;
      let sample_h = self.select_index.get(mid) - (mid * SELECT_STRIDE) as u64;
      if sample_h <= target_hi {
        s_lo = mid + 1;
      } else {
        s_hi = mid;
      }
    }
    if s_lo < select_len {
      bs_hi = s_lo
        .saturating_mul(SELECT_STRIDE)
        .saturating_add(1)
        .min(self.len);
    }
    while bs_lo < bs_hi {
      let mid = bs_lo + (bs_hi - bs_lo) / 2;
      if self.get_unchecked_valid(mid) < target {
        bs_lo = mid + 1;
      } else {
        bs_hi = mid;
      }
    }
    if bs_lo < self.len {
      Some((bs_lo, self.get_unchecked_valid(bs_lo)))
    } else {
      None
    }
  }

  /// Returns a forward iterator over all decoded values in order.
  #[inline]
  pub fn iter(&self) -> Iter<'a> {
    if self.len == 0 {
      return Iter {
        view: *self,
        idx: 0,
        word_idx: 0,
        cur_word: 0,
      };
    }
    Iter {
      view: *self,
      idx: 0,
      word_idx: 0,
      cur_word: self.upper.get(0),
    }
  }

  #[inline(always)]
  fn get_unchecked_valid(&self, idx: usize) -> u64 {
    let pos = self.select1(idx);
    let hi = (pos - idx) as u64;
    let lo = lower_get(self.lower, idx, self.low_bit);
    combine(hi, lo, self.low_bit)
  }

  #[inline(always)]
  fn max_high(&self) -> u64 {
    let last_word_idx = self.upper.len() - 1;
    let last_word = self.upper.get(last_word_idx);
    let highest_bit = 63 - last_word.leading_zeros() as usize;
    let last_pos = last_word_idx * 64 + highest_bit;
    (last_pos - (self.len - 1)) as u64
  }

  #[inline(always)]
  pub(crate) fn select1(&self, idx: usize) -> usize {
    let sample_idx = idx / SELECT_STRIDE;
    let pos = self.select_index.get(sample_idx) as usize;
    let rem = idx % SELECT_STRIDE;
    if rem == 0 {
      return pos;
    }
    let mut rem = rem - 1;
    let mut word_idx = pos >> 6;
    let bit_off = pos & 63;
    let mut w = if bit_off == 63 {
      0
    } else {
      self.upper.get(word_idx) & (!0u64 << (bit_off + 1))
    };
    loop {
      let ones = w.count_ones() as usize;
      if rem < ones {
        return word_idx * 64 + select_in_word(w, rem);
      }
      rem -= ones;
      word_idx += 1;
      w = self.upper.get(word_idx);
    }
  }

  #[inline(always)]
  fn select_zero_from(&self, start_pos: usize, mut rem_zero: usize) -> Option<usize> {
    let upper_len = self.upper.len();
    let mut word_idx = start_pos >> 6;
    if word_idx >= upper_len {
      return None;
    }
    let bit_off = start_pos & 63;
    let mut inv = (!self.upper.get(word_idx)) & (!0u64 << bit_off);
    loop {
      let zeros = inv.count_ones() as usize;
      if rem_zero < zeros {
        return Some(word_idx * 64 + select_in_word(inv, rem_zero));
      }
      rem_zero -= zeros;
      word_idx += 1;
      if word_idx >= upper_len {
        return None;
      }
      inv = !self.upper.get(word_idx);
    }
  }

  #[inline(always)]
  fn next_one_from(&self, start_pos: usize) -> Option<usize> {
    let upper_len = self.upper.len();
    let mut word_idx = start_pos >> 6;
    if word_idx >= upper_len {
      return None;
    }
    let bit_off = start_pos & 63;
    let mut w = self.upper.get(word_idx) & (!0u64 << bit_off);
    loop {
      if w != 0 {
        return Some(word_idx * 64 + (w.trailing_zeros() as usize));
      }
      word_idx += 1;
      if word_idx >= upper_len {
        return None;
      }
      w = self.upper.get(word_idx);
    }
  }
}

/// Forward iterator over an [`EliasFano`](crate::EliasFano) or [`EliasFanoRef`].
pub struct Iter<'a> {
  view: EliasFanoRef<'a>,
  idx: usize,
  word_idx: usize,
  cur_word: u64,
}

impl Iterator for Iter<'_> {
  type Item = u64;

  #[inline]
  fn next(&mut self) -> Option<Self::Item> {
    if self.idx >= self.view.len {
      return None;
    }
    while self.cur_word == 0 {
      self.word_idx += 1;
      self.cur_word = self.view.upper.get(self.word_idx);
    }
    let tz = self.cur_word.trailing_zeros() as usize;
    self.cur_word &= self.cur_word - 1;
    let pos = self.word_idx * 64 + tz;
    let hi = (pos - self.idx) as u64;
    let lo = lower_get(self.view.lower, self.idx, self.view.low_bit);
    let val = combine(hi, lo, self.view.low_bit);
    self.idx += 1;
    Some(val)
  }

  #[inline]
  fn size_hint(&self) -> (usize, Option<usize>) {
    let rem = self.view.len - self.idx;
    (rem, Some(rem))
  }
}

impl ExactSizeIterator for Iter<'_> {}

impl fmt::Debug for EliasFanoRef<'_> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("EliasFanoRef")
      .field("len", &self.len)
      .field("low_bit", &self.low_bit)
      .finish()
  }
}

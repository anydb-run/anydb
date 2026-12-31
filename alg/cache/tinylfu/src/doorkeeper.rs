//! 1-bit word-blocked Doorkeeper Bloom filter to block one-hit wonders.

use alloc::{boxed::Box, vec};

use crate::simd::zero_slice_simd;

const MIN_BIT_N: usize = 64;
const MAX_BIT_N: usize = 1 << (usize::BITS - 1);
const PROBE_MULT: u64 = 0xd6e8_feb8_6659_fd93;

#[derive(Clone, Copy)]
pub(crate) struct DoorkeeperProbe {
  word_idx: usize,
  mask: u64,
}

/// 64-bit word-blocked Bloom filter using 5 bit probes per key.
///
/// An empty buffer disables the Doorkeeper so keys flow straight to the sketch.
#[derive(Clone, Debug)]
pub(crate) struct Doorkeeper {
  buf: Box<[u8]>,
  word_mask: usize,
}

impl Doorkeeper {
  pub(crate) fn new(requested_bit_n: usize) -> Self {
    if requested_bit_n == 0 {
      return Self {
        buf: Box::new([]),
        word_mask: 0,
      };
    }
    let bit_n = requested_bit_n
      .max(MIN_BIT_N)
      .checked_next_power_of_two()
      .unwrap_or(MAX_BIT_N);
    let word_n = bit_n / 64;
    let byte_len = word_n.saturating_mul(8);
    Self {
      buf: vec![0u8; byte_len].into_boxed_slice(),
      word_mask: word_n - 1,
    }
  }

  #[inline(always)]
  pub(crate) fn is_enabled(&self) -> bool {
    !self.buf.is_empty()
  }

  #[inline(always)]
  pub(crate) fn prepare_probe(&self, mixed_hash: u64) -> DoorkeeperProbe {
    let h2 = mixed_hash.wrapping_mul(PROBE_MULT);
    let word_idx = (h2 as usize) & self.word_mask;
    // Use 5 non-overlapping 6-bit slices from the upper half for low FPR.
    let b0 = (h2 >> 32) & 63;
    let b1 = (h2 >> 38) & 63;
    let b2 = (h2 >> 44) & 63;
    let b3 = (h2 >> 50) & 63;
    let b4 = (h2 >> 56) & 63;
    let mask = (1u64 << b0) | (1u64 << b1) | (1u64 << b2) | (1u64 << b3) | (1u64 << b4);
    DoorkeeperProbe { word_idx, mask }
  }

  #[inline(always)]
  pub(crate) fn contains_probe(&self, probe: DoorkeeperProbe) -> bool {
    if !self.is_enabled() {
      return false;
    }
    let (word_li, _) = self.buf.as_chunks::<8>();
    let word = u64::from_le_bytes(word_li[probe.word_idx]);
    (word & probe.mask) == probe.mask
  }

  /// Checks membership and sets the key's bits if absent.
  ///
  /// Returns `true` when the key was already present (or when disabled).
  #[inline(always)]
  pub(crate) fn test_and_set_probe(&mut self, probe: DoorkeeperProbe) -> bool {
    if !self.is_enabled() {
      return true;
    }
    let (word_li, _) = self.buf.as_chunks_mut::<8>();
    let slot = &mut word_li[probe.word_idx];
    let word = u64::from_le_bytes(*slot);
    if (word & probe.mask) == probe.mask {
      return true;
    }
    *slot = (word | probe.mask).to_le_bytes();
    false
  }

  #[inline]
  pub(crate) fn clear(&mut self) {
    zero_slice_simd(&mut self.buf);
  }

  #[inline]
  pub(crate) fn clear_scalar(&mut self) {
    self.buf.fill(0);
  }

  #[inline]
  pub(crate) fn memory_bytes(&self) -> usize {
    self.buf.len()
  }
}

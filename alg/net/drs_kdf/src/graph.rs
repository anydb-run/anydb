//! Deterministic hybrid DRS+BRG predecessor edge selection.

use crypto_base::{SPLITMIX_GAMMA, SPLITMIX_MIX1, splitmix64};

const SEED_BASE: u64 = 0x243F_6A88_85A3_08D3;
const MIX_PASS: u64 = SPLITMIX_GAMMA;
const MIX_IDX: u64 = SPLITMIX_MIX1;

/// Bit-reverses `val` within the low `width` bits (`width >= 1`).
#[inline]
const fn bit_rev(val: usize, width: u32) -> usize {
  val.reverse_bits() >> (usize::BITS - width)
}

/// Computes a purely data-independent predecessor index using DRSample on the
/// first half (`idx < n_block / 2`) and a Bit-Reversal Graph on the second half.
///
/// On `pass == 0` (where `idx >= 2`), the returned index is guaranteed to be
/// strictly less than `idx`.
#[inline]
pub(crate) const fn ref_idx_imhf(pass: u32, idx: usize, n_block: usize) -> usize {
  let half = n_block / 2;
  if idx < half {
    // Pass 0 references strictly earlier blocks; later passes wrap across the full window.
    let max_dist = if pass == 0 { idx } else { n_block - 1 };
    let r0 = splitmix64(
      SEED_BASE ^ (pass as u64).wrapping_mul(MIX_PASS) ^ (idx as u64).wrapping_mul(MIX_IDX),
    );
    let r1 = splitmix64(r0);
    let max_exp = usize::BITS - 1 - max_dist.leading_zeros();
    let exp = (r0 % (max_exp as u64 + 1)) as u32;
    let base = 1usize << exp;
    let rem = max_dist - base + 1;
    let span = if rem < base { rem } else { base };
    let dist = base + ((r1 as usize) % span);
    if pass == 0 {
      idx - dist
    } else {
      (idx + n_block - dist) % n_block
    }
  } else {
    let half_bit = half.trailing_zeros();
    let k = idx - half;
    let pass_mask =
      (splitmix64(SEED_BASE ^ (pass as u64).wrapping_mul(MIX_PASS)) as usize) & (half - 1);
    let mixed = if pass == 0 { k } else { k ^ pass_mask };
    bit_rev(mixed, half_bit)
  }
}

/// Computes the predecessor index for a given pass and block position.
///
/// Pass 0 is always data-independent (hybrid DRS+BRG). Later passes switch to
/// `prev[0] % n_block` when `data_dependent` is enabled.
#[inline]
pub(crate) fn ref_idx(
  pass: u32,
  idx: usize,
  n_block: usize,
  prev_word: u64,
  data_dependent: bool,
) -> usize {
  if pass > 0 && data_dependent {
    (prev_word as usize) % n_block
  } else {
    ref_idx_imhf(pass, idx, n_block)
  }
}

//! Deterministic hash mixing and banded row derivation.

use xor_filter::{fast_range, mix64};

/// Columns per coefficient window.
pub(crate) const BAND_BITS: u32 = 64;

/// Returns `(window, start, coeff)` for a key hash on one Ribbon layer.
#[inline(always)]
pub(crate) const fn derive_row(hash: u64, seed: u64, slot_n: u32) -> (u32, u64) {
  let a = mix64(hash ^ seed);
  let b = mix64(hash.wrapping_add(seed ^ 0xD6E8_FEB8_6659_FD93));
  let window = window_len(slot_n);
  let start = fast_range(a, window);
  let mut coeff = b;
  if slot_n < BAND_BITS {
    let avail = slot_n - start;
    coeff &= (1u64 << avail) - 1;
  }
  // Keep bit 0 set so every row is anchored and never collapses to all zeros.
  coeff |= 1;
  (start, coeff)
}

/// Number of valid starting columns for a layer of `slot_n` columns.
#[inline(always)]
pub(crate) const fn window_len(slot_n: u32) -> u32 {
  let win = slot_n.saturating_sub(BAND_BITS - 1);
  if win == 0 { 1 } else { win }
}

/// Returns a bit mask keeping the lowest `bits` bits (`bits` in `1..=64`).
#[inline(always)]
pub(crate) const fn mask_for_bits(bits: u8) -> u64 {
  if bits >= 64 {
    u64::MAX
  } else {
    (1u64 << bits) - 1
  }
}

/// Derives a distinct seed for a layer attempt.
#[inline(always)]
pub(crate) const fn layer_seed(layer_idx: usize, attempt: u64) -> u64 {
  let idx_mix = (layer_idx as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15);
  let att_mix = attempt.wrapping_mul(0xBF58_476D_1CE4_E5B9);
  mix64(0xBADC_0FFE_E0DD_F00D ^ idx_mix ^ att_mix)
}

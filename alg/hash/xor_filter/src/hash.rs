//! Internal mixing for the filter layout.
//!
//! Key hashing belongs to the caller (the database uses `ihash::hash64`);
//! these helpers only derive seeded index positions from an already mixed key.

use libm::{floor, log};

const LOG_3_33: f64 = 1.202_972_322_304_930_6;
const INV_LOG_3_33: f64 = 1.0 / LOG_3_33;
const LOG_1M_QUARTER: f64 = 13.815_510_557_964_274 * 0.25;

/// Rotates an already hashed key by a seed-derived amount.
///
/// The input is the caller's `ihash::hash64` output, so it is already
/// avalanched. Rotation diversifies the construction layouts across retries
/// without paying for a second finalizer on every query.
#[inline(always)]
pub(crate) const fn mix_key(key: u64, seed: u64) -> u64 {
  // Wrapping add plus rotation is a bijection on u64, breaks XOR linearity
  // and eliminates the `key == 0` fixed point across retry seeds.
  key.wrapping_add(seed).rotate_left((seed & 63) as u32)
}

/// Maps a mixed hash to its three fingerprint slots.
#[inline(always)]
pub(crate) const fn hash_of_hash(
  hash: u64,
  seg_len: u32,
  seg_len_mask: u32,
  seg_count_len: u32,
) -> (u32, u32, u32) {
  let h0 = ((hash as u128 * seg_count_len as u128) >> 64) as u32;
  let mut h1 = h0 + seg_len;
  let mut h2 = h1 + seg_len;
  h1 ^= ((hash >> 18) as u32) & seg_len_mask;
  h2 ^= (hash as u32) & seg_len_mask;
  (h0, h1, h2)
}

/// Maps a value in `0..=5` into `0..=2`.
#[inline(always)]
pub(crate) const fn mod3(x: u8) -> u8 {
  if x > 2 { x - 3 } else { x }
}

/// Segment length for a key count, as a power of two.
#[inline]
pub(crate) fn seg_len(size: u32) -> u32 {
  if size <= 1 {
    return 4;
  }
  1 << (floor(log(size as f64) * INV_LOG_3_33 + 2.25) as u32)
}

/// Space factor for a key count.
#[inline]
pub(crate) fn size_factor(size: u32) -> f64 {
  if size <= 1 {
    return 1.125;
  }
  let factor = 0.875 + LOG_1M_QUARTER / log(size as f64);
  if factor > 1.125 { factor } else { 1.125 }
}

/// SplitMix64, used to derive a fresh seed per construction attempt.
#[inline(always)]
pub(crate) fn splitmix64(state: &mut u64) -> u64 {
  *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
  let mut z = *state;
  z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
  z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
  z ^ (z >> 31)
}

/// SplitMix64 finalizer without the state increment.
///
/// Used by the cache-line Bloom and Ribbon layouts to derive independent
/// values (block, probes, result) from one already hashed key.
#[inline(always)]
pub const fn mix64(mut z: u64) -> u64 {
  z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
  z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
  z ^ (z >> 31)
}

/// Maps `v` uniformly into `0..n` with one 64x64 multiply; `n` must be non-zero.
#[inline(always)]
pub const fn fast_range(v: u64, n: u32) -> u32 {
  ((v as u128 * n as u128) >> 64) as u32
}

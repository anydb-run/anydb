//! Hashing, mixing, and skewed bucket mapping helpers.

/// Primary mixing constant used for pilot derivation.
pub(crate) const MIX_C: u64 = 0x517C_C1B7_2722_0A95;
/// Secondary mixing constant used for slot derivation.
pub(crate) const MIX_C2: u64 = 0x9E37_79B9_7F4A_7C15;
/// SplitMix64 multiplier A.
pub(crate) const MIX_A: u64 = 0xBF58_476D_1CE4_E5B9;
/// SplitMix64 multiplier B.
pub(crate) const MIX_B: u64 = 0x94D0_49BB_1331_11EB;

/// Threshold splitting the lower 60% of the `u64` hash space.
const SPLIT_X: u64 = (u64::MAX / 5) * 3;
/// Size of the upper 40% of the `u64` hash space (`2^64 - SPLIT_X`).
const REM_X: u128 = (u64::MAX - SPLIT_X) as u128 + 1;

/// Returns the high 64 bits of the full 128-bit unsigned product.
#[inline(always)]
pub(crate) const fn mul_high(a: u64, b: u64) -> u64 {
  (((a as u128) * (b as u128)) >> 64) as u64
}

/// Bijective 64-bit SplitMix finalizer giving uniform entropy across all bits.
#[inline(always)]
pub(crate) const fn mix64(mut x: u64) -> u64 {
  x ^= x >> 30;
  x = x.wrapping_mul(MIX_A);
  x ^= x >> 27;
  x = x.wrapping_mul(MIX_B);
  x ^= x >> 31;
  x
}

/// Combines a mixed key hash with an 8-bit pilot before range reduction.
#[inline(always)]
pub(crate) const fn slot_mix(h: u64, pilot: u8) -> u64 {
  let hp = (pilot as u64).wrapping_mul(MIX_C);
  (h ^ hp).wrapping_mul(MIX_C2)
}

/// Reduces a mixed hash and pilot into `[0, slot_count)`.
#[inline(always)]
pub(crate) const fn slot_of(h: u64, pilot: u8, slot_count: u64) -> usize {
  mul_high(slot_mix(h, pilot), slot_count) as usize
}

/// Reduces an already-mixed slot hash into `[0, slot_count)`.
#[inline(always)]
pub(crate) const fn reduce_slot(mixed: u64, slot_count: u64) -> usize {
  mul_high(mixed, slot_count) as usize
}

/// Exact integer 60/30 piecewise-linear bucket function.
///
/// Maps the first 60% of hash values into the first 30% of buckets so heavier
/// buckets are placed first and smaller buckets fill remaining gaps.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct BucketFn {
  bucket_count: u64,
  split_b: u64,
  slope1: u64,
  slope2: u64,
}

impl BucketFn {
  /// Constructs bucket mapping constants for `bucket_count` buckets.
  ///
  /// When `bucket_count <= 4`, falls back to uniform `mul_high` reduction.
  pub(crate) const fn new(bucket_count: u64) -> Self {
    if bucket_count <= 4 {
      return Self {
        bucket_count,
        split_b: 0,
        slope1: 0,
        slope2: 0,
      };
    }
    let split_b = ((bucket_count as u128 * 3) / 10) as u64;
    let rem_b = bucket_count - split_b;
    let slope1 = (((split_b as u128) << 64) / (SPLIT_X as u128)) as u64;
    let slope2 = (((rem_b as u128) << 64) / REM_X) as u64;
    Self {
      bucket_count,
      split_b,
      slope1,
      slope2,
    }
  }

  /// Maps a uniform 64-bit hash to a bucket index in `[0, bucket_count)`.
  #[inline(always)]
  pub(crate) const fn bucket(self, h: u64) -> usize {
    if self.split_b == 0 {
      return mul_high(h, self.bucket_count) as usize;
    }
    if h < SPLIT_X {
      mul_high(h, self.slope1) as usize
    } else {
      (self.split_b + mul_high(h - SPLIT_X, self.slope2)) as usize
    }
  }
}

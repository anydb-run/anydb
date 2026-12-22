//! Frozen persistent mixing and 64-bit bijections.
//!
//! Every value that reaches durable storage must stay byte-identical across
//! dependency upgrades, so this module owns the algorithm instead of forwarding
//! to a third-party crate whose implementation may change. The constants here
//! are a persisted format: changing one silently invalidates stored Valkey keys
//! and HNSW node levels.
//!
//! [`splitmix64`] is the SplitMix64 finalizer with a fixed increment, and
//! [`biject64`] / [`unbiject64`] are its inverse pair over the full `u64` domain.

/// Fixed increment of the frozen SplitMix64 mixer.
pub const SPLITMIX_GAMMA: u64 = 0x9E37_79B9_7F4A_7C15;
/// First odd multiplier of the frozen SplitMix64 mixer.
pub const SPLITMIX_MIX1: u64 = 0xBF58_476D_1CE4_E5B9;
/// Second odd multiplier of the frozen SplitMix64 mixer.
pub const SPLITMIX_MIX2: u64 = 0x94D0_49BB_1331_11EB;

/// Frozen SplitMix64 mixer.
///
/// Adding an odd constant, xorshifting right and multiplying by an odd constant
/// are all bijections, so this function is a permutation of `u64` as well as a
/// high-quality avalanche mixer.
pub const fn splitmix64(value: u64) -> u64 {
  let mut z = value.wrapping_add(SPLITMIX_GAMMA);
  z = (z ^ (z >> 30)).wrapping_mul(SPLITMIX_MIX1);
  z = (z ^ (z >> 27)).wrapping_mul(SPLITMIX_MIX2);
  z ^ (z >> 31)
}

/// Full-domain 64-bit bijection used to break low-bit skew in persisted keys.
///
/// PD TSO values keep their low 18 bits at zero under low concurrency. Passing
/// such a value through [`splitmix64`] spreads every input bit over the whole
/// output, so a key never collapses into a narrow prefix range.
#[inline]
pub const fn biject64(value: u64) -> u64 {
  splitmix64(value)
}

/// Inverse of [`biject64`].
pub const fn unbiject64(key: u64) -> u64 {
  let mut z = key;
  z ^= z >> 31;
  z ^= z >> 62;
  z = z.wrapping_mul(SPLITMIX_MIX2_INV);
  z ^= z >> 27;
  z ^= z >> 54;
  z = z.wrapping_mul(SPLITMIX_MIX1_INV);
  z ^= z >> 30;
  z ^= z >> 60;
  z.wrapping_sub(SPLITMIX_GAMMA)
}

/// Modular inverse of [`SPLITMIX_MIX2`].
const SPLITMIX_MIX2_INV: u64 = odd_inverse(SPLITMIX_MIX2);
/// Modular inverse of [`SPLITMIX_MIX1`].
const SPLITMIX_MIX1_INV: u64 = odd_inverse(SPLITMIX_MIX1);

/// Newton iteration doubling the number of correct low bits of `a^-1 mod 2^64`.
const fn odd_inverse(a: u64) -> u64 {
  let mut x = a;
  let mut round = 0;
  while round < 6 {
    x = x.wrapping_mul(2_u64.wrapping_sub(a.wrapping_mul(x)));
    round += 1;
  }
  x
}

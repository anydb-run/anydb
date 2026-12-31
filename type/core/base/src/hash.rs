//! Frozen persistent mixing and 64-bit bijections.
//!
//! Every value that reaches durable storage must stay byte-identical across
//! dependency upgrades, so the SplitMix64 constants and mixer are re-exported
//! from the internal `crypto_base` crate whose implementation is frozen as a
//! persisted format: changing one silently invalidates stored Valkey keys
//! and HNSW node levels.
//!
//! [`splitmix64`] is the SplitMix64 finalizer with a fixed increment, and
//! [`biject64`] / [`unbiject64`] are its inverse pair over the full `u64` domain.

pub use crypto_base::{SPLITMIX_GAMMA, SPLITMIX_MIX1, SPLITMIX_MIX2, splitmix64};

/// Full-domain 64-bit bijection used to break low-bit skew in persisted keys.
///
/// HLC-backed TSO values keep their low 18 bits at zero under low concurrency. Passing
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

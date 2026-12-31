//! Mixing and key hashing helpers for TinyLFU.

/// Murmur3 fmix64 bijective mixer so sequential caller hashes spread evenly.
#[inline(always)]
pub(crate) const fn mix64(mut x: u64) -> u64 {
  x ^= x >> 33;
  x = x.wrapping_mul(0xff51_afd7_ed55_8ccd);
  x ^= x >> 33;
  x = x.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
  x ^ (x >> 33)
}

/// Computes a deterministic 64-bit hash for a raw byte key via `ihash`.
#[inline(always)]
pub(crate) fn key_hash(key: &[u8]) -> u64 {
  ihash::hash64(key)
}

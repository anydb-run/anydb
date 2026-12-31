//! Seedless FNV-1a 64-bit fingerprint.

/// FNV-1a 64-bit offset basis.
pub const FNV1A64_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
const FNV1A64_PRIME: u64 = 0x0000_0100_0000_01b3;

/// Extends an FNV-1a 64-bit state over `data`.
#[inline]
#[must_use]
pub const fn fnv1a64_update(mut hash: u64, data: &[u8]) -> u64 {
  let mut idx = 0;
  while idx < data.len() {
    hash ^= data[idx] as u64;
    hash = hash.wrapping_mul(FNV1A64_PRIME);
    idx += 1;
  }
  hash
}

/// Computes the seedless FNV-1a 64-bit fingerprint of `data`.
#[inline]
#[must_use]
pub const fn fnv1a64(data: &[u8]) -> u64 {
  fnv1a64_update(FNV1A64_OFFSET, data)
}

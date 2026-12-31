//! Shared constant-time comparison, memory zeroization, and RFC 2104 HMAC-SHA256 primitives.

use core::hint::black_box;

pub(crate) use crypto_base::{
  ct_eq, hmac_sha256_parts as hmac_sha256_slices, wipe_bytes as zeroize_bytes,
};

/// Constant-time ASCII case-insensitive byte-slice equality check.
pub(crate) fn ct_eq_ignore_ascii_case(left: &[u8], right: &[u8]) -> bool {
  if left.len() != right.len() {
    return false;
  }
  let mut diff = 0u8;
  for (&a, &b) in left.iter().zip(right.iter()) {
    diff |= black_box(a.to_ascii_uppercase() ^ b.to_ascii_uppercase());
  }
  black_box(diff) == 0
}

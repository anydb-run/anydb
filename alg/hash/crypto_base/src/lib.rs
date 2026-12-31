//! Shared SHA-256, HMAC-SHA256, SplitMix64, wipe, and constant-time comparison primitives.
//!
//! The default feature set stays lightweight with only `ct_eq`, `wipe_bytes`, and
//! `splitmix64`; SHA-256 and HMAC-SHA256 are compiled behind the `hash` feature.

#![no_std]
#![forbid(unsafe_code)]

use core::{
  hint::black_box,
  sync::atomic::{Ordering, compiler_fence},
};

#[cfg(feature = "hash")]
use hmac::{Hmac, KeyInit as _, Mac as _};
#[cfg(feature = "hash")]
use sha2::{Digest, Sha256};

#[cfg(feature = "hash")]
const BLOCK_LEN: usize = 64;
/// SHA-256 digest width in bytes.
#[cfg(feature = "hash")]
pub const SHA256_LEN: usize = 32;
/// Fixed increment of the frozen SplitMix64 mixer.
pub const SPLITMIX_GAMMA: u64 = 0x9E37_79B9_7F4A_7C15;
/// First odd multiplier of the frozen SplitMix64 mixer.
pub const SPLITMIX_MIX1: u64 = 0xBF58_476D_1CE4_E5B9;
/// Second odd multiplier of the frozen SplitMix64 mixer.
pub const SPLITMIX_MIX2: u64 = 0x94D0_49BB_1331_11EB;

/// Frozen SplitMix64 avalanche mixer over `u64`.
#[inline]
#[must_use]
pub const fn splitmix64(x: u64) -> u64 {
  let mut z = x.wrapping_add(SPLITMIX_GAMMA);
  z = (z ^ (z >> 30)).wrapping_mul(SPLITMIX_MIX1);
  z = (z ^ (z >> 27)).wrapping_mul(SPLITMIX_MIX2);
  z ^ (z >> 31)
}

/// Zeroes sensitive stack buffers with a compiler fence and `black_box` to stop dead-store removal.
#[inline]
pub fn wipe_bytes(buf: &mut [u8]) {
  buf.fill(0);
  compiler_fence(Ordering::SeqCst);
  black_box(buf);
}

/// Constant-time byte comparison.
///
/// Lengths are public, so the unequal-length fast path only leaks the width an
/// attacker already sees on the wire. Equal-length inputs fold every byte into
/// one accumulator, and the `black_box` boundary stops the optimizer from
/// proving the accumulator zero and short-circuiting the loop.
#[inline]
#[must_use]
pub fn ct_eq(left: &[u8], right: &[u8]) -> bool {
  if left.len() != right.len() {
    return false;
  }
  let mut diff = 0_u8;
  for (&lhs, &rhs) in left.iter().zip(right) {
    diff |= black_box(lhs ^ rhs);
  }
  black_box(diff) == 0
}

/// One-shot SHA-256 digest.
#[cfg(feature = "hash")]
#[must_use]
pub fn sha256(data: &[u8]) -> [u8; SHA256_LEN] {
  Sha256::digest(data).into()
}

/// Streaming SHA-256 hasher for incremental inputs.
#[cfg(feature = "hash")]
pub struct Sha256Hasher {
  inner: Sha256,
}

#[cfg(feature = "hash")]
impl Sha256Hasher {
  /// Creates a fresh hasher with an empty input buffer.
  #[must_use]
  pub fn new() -> Self {
    Self {
      inner: <Sha256 as Digest>::new(),
    }
  }

  /// Feeds `data` into the running digest.
  pub fn update(&mut self, data: &[u8]) {
    <Sha256 as Digest>::update(&mut self.inner, data);
  }

  /// Finalizes the digest and returns all 32 bytes.
  #[must_use]
  pub fn finalize(self) -> [u8; SHA256_LEN] {
    Digest::finalize(self.inner).into()
  }
}

#[cfg(feature = "hash")]
impl Default for Sha256Hasher {
  fn default() -> Self {
    Self::new()
  }
}

/// HMAC-SHA256 over concatenated `part_li` with RFC 2104 key normalization.
#[cfg(feature = "hash")]
#[must_use]
pub fn hmac_sha256_parts(key: &[u8], part_li: &[&[u8]]) -> [u8; SHA256_LEN] {
  let mut key_block = [0_u8; BLOCK_LEN];
  if key.len() > BLOCK_LEN {
    let mut digest: [u8; SHA256_LEN] = Sha256::digest(key).into();
    key_block[..SHA256_LEN].copy_from_slice(&digest);
    wipe_bytes(&mut digest);
  } else {
    key_block[..key.len()].copy_from_slice(key);
  }
  let mut mac = Hmac::<Sha256>::new(&key_block.into());
  wipe_bytes(&mut key_block);
  for part in part_li {
    mac.update(part);
  }
  mac.finalize().into_bytes().into()
}

/// One-shot HMAC-SHA256 with the standard 64-byte block size.
#[cfg(feature = "hash")]
#[must_use]
pub fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; SHA256_LEN] {
  hmac_sha256_parts(key, &[data])
}

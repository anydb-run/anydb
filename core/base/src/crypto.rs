//! Stack-only SHA-1, HMAC, SHA-256 and operating-system randomness shared by
//! every engine authentication path.
//!
//! The SHA-1 hasher keeps only the five state words, one 64-byte block and a
//! byte counter, so hashing a password or a namespace plus name never copies
//! the payload onto the heap. SHA-256 and HMAC-SHA256 reuse the workspace
//! `sha2` crate behind one-shot helpers, so no wire front end carries a second
//! wrapper.

use core::hint::black_box;
use std::io;

use sha2::{Digest as _, Sha256};

use crate::error::{Error, Result};

/// SHA-1 block width in bytes.
const BLOCK_LEN: usize = 64;
/// SHA-1 digest width in bytes.
const DIGEST_LEN: usize = 20;
/// SHA-256 digest width in bytes.
pub const SHA256_LEN: usize = 32;

/// Streaming SHA-1 accumulator.
#[derive(Clone)]
pub struct Sha1 {
  state: [u32; 5],
  block: [u8; BLOCK_LEN],
  block_len: usize,
  byte_len: u64,
}

impl Sha1 {
  /// Creates a fresh hasher.
  pub const fn new() -> Self {
    Self {
      state: [
        0x6745_2301,
        0xEFCD_AB89,
        0x98BA_DCFE,
        0x1032_5476,
        0xC3D2_E1F0,
      ],
      block: [0_u8; BLOCK_LEN],
      block_len: 0,
      byte_len: 0,
    }
  }

  /// Feeds more input into the accumulator.
  pub fn update(&mut self, data: &[u8]) {
    self.byte_len = self.byte_len.wrapping_add(data.len() as u64);
    let mut rest = data;
    if self.block_len > 0 {
      let take = (BLOCK_LEN - self.block_len).min(rest.len());
      self.block[self.block_len..self.block_len + take].copy_from_slice(&rest[..take]);
      self.block_len += take;
      rest = &rest[take..];
      if self.block_len == BLOCK_LEN {
        let block = self.block;
        compress(&mut self.state, &block);
        self.block_len = 0;
      }
    }
    let (block_li, tail) = rest.as_chunks::<BLOCK_LEN>();
    for block in block_li {
      compress(&mut self.state, block);
    }
    if !tail.is_empty() {
      self.block[..tail.len()].copy_from_slice(tail);
      self.block_len = tail.len();
    }
  }

  /// Finishes the hash and returns the 20-byte digest.
  pub fn finalize(mut self) -> [u8; DIGEST_LEN] {
    let bit_len = self.byte_len.wrapping_mul(8);
    let pad_len = if self.block_len < 56 {
      56 - self.block_len
    } else {
      120 - self.block_len
    };
    let mut pad = [0_u8; 120];
    pad[0] = 0x80;
    pad[pad_len..pad_len + 8].copy_from_slice(&bit_len.to_be_bytes());
    self.update(&pad[..pad_len + 8]);

    let mut out = [0_u8; DIGEST_LEN];
    for (dst, word) in out.as_chunks_mut::<4>().0.iter_mut().zip(self.state.iter()) {
      *dst = word.to_be_bytes();
    }
    out
  }
}

impl Default for Sha1 {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

/// One-shot SHA-1 digest.
pub fn sha1(data: &[u8]) -> [u8; DIGEST_LEN] {
  let mut hasher = Sha1::new();
  hasher.update(data);
  hasher.finalize()
}

/// HMAC-SHA1 with the standard 64-byte block size.
pub fn hmac_sha1(key: &[u8], data: &[u8]) -> [u8; DIGEST_LEN] {
  let mut padded_key = [0_u8; BLOCK_LEN];
  if key.len() > BLOCK_LEN {
    padded_key[..DIGEST_LEN].copy_from_slice(&sha1(key));
  } else {
    padded_key[..key.len()].copy_from_slice(key);
  }
  let mut inner_pad = [0x36_u8; BLOCK_LEN];
  let mut outer_pad = [0x5c_u8; BLOCK_LEN];
  for idx in 0..BLOCK_LEN {
    inner_pad[idx] ^= padded_key[idx];
    outer_pad[idx] ^= padded_key[idx];
  }

  let mut inner = Sha1::new();
  inner.update(&inner_pad);
  inner.update(data);
  let inner_digest = inner.finalize();

  let mut outer = Sha1::new();
  outer.update(&outer_pad);
  outer.update(&inner_digest);
  outer.finalize()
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
#[must_use]
pub fn sha256(data: &[u8]) -> [u8; SHA256_LEN] {
  Sha256::digest(data).into()
}

/// HMAC-SHA256 with the standard 64-byte block size.
#[must_use]
pub fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; SHA256_LEN] {
  let mut padded_key = [0_u8; BLOCK_LEN];
  if key.len() > BLOCK_LEN {
    padded_key[..SHA256_LEN].copy_from_slice(&sha256(key));
  } else {
    padded_key[..key.len()].copy_from_slice(key);
  }
  let mut inner_pad = [0x36_u8; BLOCK_LEN];
  let mut outer_pad = [0x5c_u8; BLOCK_LEN];
  for idx in 0..BLOCK_LEN {
    inner_pad[idx] ^= padded_key[idx];
    outer_pad[idx] ^= padded_key[idx];
  }

  let mut inner = Sha256::new();
  inner.update(inner_pad);
  inner.update(data);
  let inner_digest = inner.finalize();

  let mut outer = Sha256::new();
  outer.update(outer_pad);
  outer.update(inner_digest);
  outer.finalize().into()
}

/// Fills `buf` from the operating-system CSPRNG.
///
/// # Errors
///
/// Returns [`Error::Io`] carrying the operating-system entropy failure. A
/// caller must refuse to start rather than fall back to a predictable nonce.
pub fn random_fill(buf: &mut [u8]) -> Result<()> {
  getrandom::fill(buf).map_err(|err| Error::Io(io::Error::other(err)))
}

fn compress(state: &mut [u32; 5], block: &[u8; BLOCK_LEN]) {
  let mut word_li = [0_u32; 80];
  for (dst, chunk) in word_li.iter_mut().take(16).zip(block.as_chunks::<4>().0) {
    *dst = u32::from_be_bytes(*chunk);
  }
  for idx in 16..80 {
    word_li[idx] =
      (word_li[idx - 3] ^ word_li[idx - 8] ^ word_li[idx - 14] ^ word_li[idx - 16]).rotate_left(1);
  }

  let [mut a, mut b, mut c, mut d, mut e] = *state;
  for (idx, &word) in word_li.iter().enumerate() {
    let (f, k) = match idx {
      0..=19 => ((b & c) | ((!b) & d), 0x5A82_7999_u32),
      20..=39 => (b ^ c ^ d, 0x6ED9_EBA1_u32),
      40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1B_BCDC_u32),
      _ => (b ^ c ^ d, 0xCA62_C1D6_u32),
    };
    let temp = a
      .rotate_left(5)
      .wrapping_add(f)
      .wrapping_add(e)
      .wrapping_add(k)
      .wrapping_add(word);
    e = d;
    d = c;
    c = b.rotate_left(30);
    b = a;
    a = temp;
  }
  state[0] = state[0].wrapping_add(a);
  state[1] = state[1].wrapping_add(b);
  state[2] = state[2].wrapping_add(c);
  state[3] = state[3].wrapping_add(d);
  state[4] = state[4].wrapping_add(e);
}

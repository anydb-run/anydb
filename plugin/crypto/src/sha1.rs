//! Stack-only RFC 3174 SHA-1 used by `digest`, `hmac` and UUID v5.
//!
//! The hasher keeps only the five state words, one 64-byte block and a byte
//! counter, so hashing a namespace + name never copies the payload onto the
//! heap.

const BLOCK_LEN: usize = 64;
const DIGEST_LEN: usize = 20;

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
    while rest.len() >= BLOCK_LEN {
      let (head, tail) = rest.split_at(BLOCK_LEN);
      let block: &[u8; BLOCK_LEN] = head
        .try_into()
        .expect("split_at(BLOCK_LEN) always yields a full block");
      compress(&mut self.state, block);
      rest = tail;
    }
    if !rest.is_empty() {
      self.block[..rest.len()].copy_from_slice(rest);
      self.block_len = rest.len();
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
  fn default() -> Self {
    Self::new()
  }
}

/// One-shot SHA-1 digest.
#[cfg(feature = "pgcrypto")]
pub fn digest(data: &[u8]) -> [u8; DIGEST_LEN] {
  let mut hasher = Sha1::new();
  hasher.update(data);
  hasher.finalize()
}

/// HMAC-SHA1 with the standard 64-byte block size.
#[cfg(feature = "pgcrypto")]
pub fn hmac(key: &[u8], data: &[u8]) -> [u8; DIGEST_LEN] {
  let mut padded_key = [0_u8; BLOCK_LEN];
  if key.len() > BLOCK_LEN {
    padded_key[..DIGEST_LEN].copy_from_slice(&digest(key));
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

fn compress(state: &mut [u32; 5], block: &[u8; BLOCK_LEN]) {
  let mut words = [0_u32; 80];
  for (dst, chunk) in words.iter_mut().take(16).zip(block.as_chunks::<4>().0) {
    *dst = u32::from_be_bytes(*chunk);
  }
  for idx in 16..80 {
    words[idx] =
      (words[idx - 3] ^ words[idx - 8] ^ words[idx - 14] ^ words[idx - 16]).rotate_left(1);
  }

  let [mut a, mut b, mut c, mut d, mut e] = *state;
  for (idx, &word) in words.iter().enumerate() {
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

//! Pure-Rust MD5 and SHA-1 accumulators shared by `plugin/builtin` and `plugin/pg_abi`.

/// MD5 digest length in bytes.
pub const MD5_LEN: usize = 16;
/// SHA-1 digest length in bytes.
pub const SHA1_LEN: usize = 20;
const BLOCK_LEN: usize = 64;

const MD5_SHIFT_LI: [u32; 64] = [
  7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 5, 9, 14, 20, 5, 9, 14, 20, 5, 9, 14,
  20, 5, 9, 14, 20, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 6, 10, 15, 21, 6,
  10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21,
];

const MD5_K_LI: [u32; 64] = [
  0xd76a_a478, 0xe8c7_b756, 0x2420_70db, 0xc1bd_ceee, 0xf57c_0faf, 0x4787_c62a, 0xa830_4613,
  0xfd46_9501, 0x6980_98d8, 0x8b44_f7af, 0xffff_5bb1, 0x895c_d7be, 0x6b90_1122, 0xfd98_7193,
  0xa679_438e, 0x49b4_0821, 0xf61e_2562, 0xc040_b340, 0x265e_5a51, 0xe9b6_c7aa, 0xd62f_105d,
  0x0244_1453, 0xd8a1_e681, 0xe7d3_fbc8, 0x21e1_cde6, 0xc337_07d6, 0xf4d5_0d87, 0x455a_14ed,
  0xa9e3_e905, 0xfcef_a3f8, 0x676f_02d9, 0x8d2a_4c8a, 0xfffa_3942, 0x8771_f681, 0x6d9d_6122,
  0xfde5_380c, 0xa4be_ea44, 0x4bde_cfa9, 0xf6bb_4b60, 0xbebf_bc70, 0x289b_7ec6, 0xeaa1_27fa,
  0xd4ef_3085, 0x0488_1d05, 0xd9d4_d039, 0xe6db_99e5, 0x1fa2_7cf8, 0xc4ac_5665, 0xf429_2244,
  0x432a_ff97, 0xab94_23a7, 0xfc93_a039, 0x655b_59c3, 0x8f0c_cc92, 0xffef_f47d, 0x8584_5dd1,
  0x6fa8_7e4f, 0xfe2c_e6e0, 0xa301_4314, 0x4e08_11a1, 0xf753_7e82, 0xbd3a_f235, 0x2ad7_d2bb,
  0xeb86_d391,
];

const MD5_INIT_LI: [u32; 4] = [0x6745_2301, 0xefcd_ab89, 0x98ba_dcfe, 0x1032_5476];

/// Streaming SHA-1 accumulator.
#[derive(Clone)]
pub struct Sha1 {
  state: [u32; 5],
  block: [u8; BLOCK_LEN],
  block_len: usize,
  byte_len: u64,
}

impl Sha1 {
  /// Creates a fresh SHA-1 hasher.
  #[must_use]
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
        sha1_compress(&mut self.state, &block);
        self.block_len = 0;
      }
    }
    let (block_li, tail) = rest.as_chunks::<BLOCK_LEN>();
    for block in block_li {
      sha1_compress(&mut self.state, block);
    }
    if !tail.is_empty() {
      self.block[..tail.len()].copy_from_slice(tail);
      self.block_len = tail.len();
    }
  }

  /// Finishes the hash and returns the 20-byte digest.
  #[must_use]
  pub fn finalize(mut self) -> [u8; SHA1_LEN] {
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

    let mut out = [0_u8; SHA1_LEN];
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
#[must_use]
pub fn sha1(data: &[u8]) -> [u8; SHA1_LEN] {
  let mut hasher = Sha1::new();
  hasher.update(data);
  hasher.finalize()
}

/// HMAC-SHA1 with the standard 64-byte block size.
#[must_use]
pub fn hmac_sha1(key: &[u8], data: &[u8]) -> [u8; SHA1_LEN] {
  let mut padded_key = [0_u8; BLOCK_LEN];
  if key.len() > BLOCK_LEN {
    padded_key[..SHA1_LEN].copy_from_slice(&sha1(key));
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

/// Streaming RFC 1321 MD5 accumulator.
#[derive(Clone)]
pub struct Md5 {
  state: [u32; 4],
  block: [u8; BLOCK_LEN],
  block_len: usize,
  byte_len: u64,
}

impl Md5 {
  /// Creates a fresh MD5 hasher.
  #[must_use]
  pub const fn new() -> Self {
    Self {
      state: MD5_INIT_LI,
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
        md5_compress(&mut self.state, &block);
        self.block_len = 0;
      }
    }
    let (block_li, tail) = rest.as_chunks::<BLOCK_LEN>();
    for block in block_li {
      md5_compress(&mut self.state, block);
    }
    if !tail.is_empty() {
      self.block[..tail.len()].copy_from_slice(tail);
      self.block_len = tail.len();
    }
  }

  /// Finishes the hash and returns the 16-byte digest.
  #[must_use]
  pub fn finalize(mut self) -> [u8; MD5_LEN] {
    let bit_len = self.byte_len.wrapping_mul(8);
    let pad_len = if self.block_len < 56 {
      56 - self.block_len
    } else {
      120 - self.block_len
    };
    let mut pad = [0_u8; 120];
    pad[0] = 0x80;
    pad[pad_len..pad_len + 8].copy_from_slice(&bit_len.to_le_bytes());
    self.update(&pad[..pad_len + 8]);

    let mut out = [0_u8; MD5_LEN];
    for (dst, word) in out.as_chunks_mut::<4>().0.iter_mut().zip(self.state.iter()) {
      *dst = word.to_le_bytes();
    }
    out
  }
}

impl Default for Md5 {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

/// One-shot RFC 1321 MD5 digest.
#[must_use]
pub fn md5(data: &[u8]) -> [u8; MD5_LEN] {
  let mut hasher = Md5::new();
  hasher.update(data);
  hasher.finalize()
}

fn md5_compress(state: &mut [u32; 4], block: &[u8; BLOCK_LEN]) {
  let mut word_li = [0_u32; 16];
  for (slot, bytes) in word_li.iter_mut().zip(block.as_chunks::<4>().0) {
    *slot = u32::from_le_bytes(*bytes);
  }
  let [mut a, mut b, mut c, mut d] = *state;
  for idx in 0..64 {
    let (mix, word_idx) = match idx / 16 {
      0 => ((b & c) | (!b & d), idx),
      1 => ((d & b) | (!d & c), (5 * idx + 1) % 16),
      2 => (b ^ c ^ d, (3 * idx + 5) % 16),
      _ => (c ^ (b | !d), (7 * idx) % 16),
    };
    let rotated = b.wrapping_add(
      a.wrapping_add(mix)
        .wrapping_add(MD5_K_LI[idx])
        .wrapping_add(word_li[word_idx])
        .rotate_left(MD5_SHIFT_LI[idx]),
    );
    a = d;
    d = c;
    c = b;
    b = rotated;
  }
  state[0] = state[0].wrapping_add(a);
  state[1] = state[1].wrapping_add(b);
  state[2] = state[2].wrapping_add(c);
  state[3] = state[3].wrapping_add(d);
}

fn sha1_compress(state: &mut [u32; 5], block: &[u8; BLOCK_LEN]) {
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

//! Stack-only FIPS 180-4 SHA-256 used by `caching_sha2_password`.

const BLOCK_LEN: usize = 64;
/// SHA-256 digest length.
pub(crate) const DIGEST_LEN: usize = 32;

const K: [u32; 64] = [
  0x428a_2f98,
  0x7137_4491,
  0xb5c0_fbcf,
  0xe9b5_dba5,
  0x3956_c25b,
  0x59f1_11f1,
  0x923f_82a4,
  0xab1c_5ed5,
  0xd807_aa98,
  0x1283_5b01,
  0x2431_85be,
  0x550c_7dc3,
  0x72be_5d74,
  0x80de_b1fe,
  0x9bdc_06a7,
  0xc19b_f174,
  0xe49b_69c1,
  0xefbe_4786,
  0x0fc1_9dc6,
  0x240c_a1cc,
  0x2de9_2c6f,
  0x4a74_84aa,
  0x5cb0_a9dc,
  0x76f9_88da,
  0x983e_5152,
  0xa831_c66d,
  0xb003_27c8,
  0xbf59_7fc7,
  0xc6e0_0bf3,
  0xd5a7_9147,
  0x06ca_6351,
  0x1429_2967,
  0x27b7_0a85,
  0x2e1b_2138,
  0x4d2c_6dfc,
  0x5338_0d13,
  0x650a_7354,
  0x766a_0abb,
  0x81c2_c92e,
  0x9272_2c85,
  0xa2bf_e8a1,
  0xa81a_664b,
  0xc24b_8b70,
  0xc76c_51a3,
  0xd192_e819,
  0xd699_0624,
  0xf40e_3585,
  0x106a_a070,
  0x19a4_c116,
  0x1e37_6c08,
  0x2748_774c,
  0x34b0_bcb5,
  0x391c_0cb3,
  0x4ed8_aa4a,
  0x5b9c_ca4f,
  0x682e_6ff3,
  0x748f_82ee,
  0x78a5_636f,
  0x84c8_7814,
  0x8cc7_0208,
  0x90be_fffa,
  0xa450_6ceb,
  0xbef9_a3f7,
  0xc671_78f2,
];

/// Streaming SHA-256 accumulator.
#[derive(Clone)]
pub(crate) struct Sha256 {
  state: [u32; 8],
  block: [u8; BLOCK_LEN],
  block_len: usize,
  byte_len: u64,
}

impl Sha256 {
  pub(crate) const fn new() -> Self {
    Self {
      state: [
        0x6a09_e667,
        0xbb67_ae85,
        0x3c6e_f372,
        0xa54f_f53a,
        0x510e_527f,
        0x9b05_688c,
        0x1f83_d9ab,
        0x5be0_cd19,
      ],
      block: [0_u8; BLOCK_LEN],
      block_len: 0,
      byte_len: 0,
    }
  }

  pub(crate) fn update(&mut self, data: &[u8]) {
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

  pub(crate) fn finalize(mut self) -> [u8; DIGEST_LEN] {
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

pub(crate) fn digest(data: &[u8]) -> [u8; DIGEST_LEN] {
  let mut hasher = Sha256::new();
  hasher.update(data);
  hasher.finalize()
}

fn compress(state: &mut [u32; 8], block: &[u8; BLOCK_LEN]) {
  let mut word_li = [0_u32; 64];
  for (dst, chunk) in word_li.iter_mut().take(16).zip(block.as_chunks::<4>().0) {
    *dst = u32::from_be_bytes(*chunk);
  }
  for idx in 16..64 {
    let s0 = word_li[idx - 15].rotate_right(7)
      ^ word_li[idx - 15].rotate_right(18)
      ^ (word_li[idx - 15] >> 3);
    let s1 = word_li[idx - 2].rotate_right(17)
      ^ word_li[idx - 2].rotate_right(19)
      ^ (word_li[idx - 2] >> 10);
    word_li[idx] = word_li[idx - 16]
      .wrapping_add(s0)
      .wrapping_add(word_li[idx - 7])
      .wrapping_add(s1);
  }

  let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut h] = *state;
  for (idx, &word) in word_li.iter().enumerate() {
    let sum1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
    let choose = (e & f) ^ ((!e) & g);
    let temp1 = h
      .wrapping_add(sum1)
      .wrapping_add(choose)
      .wrapping_add(K[idx])
      .wrapping_add(word);
    let sum0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
    let majority = (a & b) ^ (a & c) ^ (b & c);
    let temp2 = sum0.wrapping_add(majority);
    h = g;
    g = f;
    f = e;
    e = d.wrapping_add(temp1);
    d = c;
    c = b;
    b = a;
    a = temp1.wrapping_add(temp2);
  }
  state[0] = state[0].wrapping_add(a);
  state[1] = state[1].wrapping_add(b);
  state[2] = state[2].wrapping_add(c);
  state[3] = state[3].wrapping_add(d);
  state[4] = state[4].wrapping_add(e);
  state[5] = state[5].wrapping_add(f);
  state[6] = state[6].wrapping_add(g);
  state[7] = state[7].wrapping_add(h);
}

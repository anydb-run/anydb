//! `md5(text)` built-in: RFC 1321 accumulator rendered as lowercase hex.
//!
//! The digest is a fixed 16-byte state; the routine streams 64-byte blocks and
//! allocates only the final 32-character hexadecimal string.

const BLOCK_LEN: usize = 64;
const DIGEST_LEN: usize = 16;

/// Per-round left-rotation amounts.
const SHIFT_LI: [u32; 64] = [
  7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 5, 9, 14, 20, 5, 9, 14, 20, 5, 9, 14,
  20, 5, 9, 14, 20, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 6, 10, 15, 21, 6,
  10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21,
];

/// Sine-derived round constants `floor(2^32 * abs(sin(i + 1)))`.
const K_LI: [u32; 64] = [
  0xd76a_a478,
  0xe8c7_b756,
  0x2420_70db,
  0xc1bd_ceee,
  0xf57c_0faf,
  0x4787_c62a,
  0xa830_4613,
  0xfd46_9501,
  0x6980_98d8,
  0x8b44_f7af,
  0xffff_5bb1,
  0x895c_d7be,
  0x6b90_1122,
  0xfd98_7193,
  0xa679_438e,
  0x49b4_0821,
  0xf61e_2562,
  0xc040_b340,
  0x265e_5a51,
  0xe9b6_c7aa,
  0xd62f_105d,
  0x0244_1453,
  0xd8a1_e681,
  0xe7d3_fbc8,
  0x21e1_cde6,
  0xc337_07d6,
  0xf4d5_0d87,
  0x455a_14ed,
  0xa9e3_e905,
  0xfcef_a3f8,
  0x676f_02d9,
  0x8d2a_4c8a,
  0xfffa_3942,
  0x8771_f681,
  0x6d9d_6122,
  0xfde5_380c,
  0xa4be_ea44,
  0x4bde_cfa9,
  0xf6bb_4b60,
  0xbebf_bc70,
  0x289b_7ec6,
  0xeaa1_27fa,
  0xd4ef_3085,
  0x0488_1d05,
  0xd9d4_d039,
  0xe6db_99e5,
  0x1fa2_7cf8,
  0xc4ac_5665,
  0xf429_2244,
  0x432a_ff97,
  0xab94_23a7,
  0xfc93_a039,
  0x655b_59c3,
  0x8f0c_cc92,
  0xffef_f47d,
  0x8584_5dd1,
  0x6fa8_7e4f,
  0xfe2c_e6e0,
  0xa301_4314,
  0x4e08_11a1,
  0xf753_7e82,
  0xbd3a_f235,
  0x2ad7_d2bb,
  0xeb86_d391,
];

/// Initial state defined by RFC 1321.
const INIT_LI: [u32; 4] = [0x6745_2301, 0xefcd_ab89, 0x98ba_dcfe, 0x1032_5476];

/// Hashes `data` and returns the lowercase hexadecimal digest.
pub(crate) fn md5_hex(data: &[u8]) -> String {
  const HEX: &[u8; 16] = b"0123456789abcdef";
  let mut out = String::with_capacity(DIGEST_LEN * 2);
  // RFC 1321 serializes each state word little-endian before hex encoding.
  for byte in digest(data).into_iter().flat_map(u32::to_le_bytes) {
    out.push(char::from(HEX[(byte >> 4) as usize]));
    out.push(char::from(HEX[(byte & 0xf) as usize]));
  }
  out
}

/// Returns the raw little-endian digest of `data`.
fn digest(data: &[u8]) -> [u32; 4] {
  let mut state = INIT_LI;
  let (block_li, tail) = data.as_chunks::<BLOCK_LEN>();
  for block in block_li {
    compress(&mut state, block);
  }
  let mut last = [0_u8; BLOCK_LEN * 2];
  last[..tail.len()].copy_from_slice(tail);
  last[tail.len()] = 0x80;
  let bit_len = (data.len() as u64).wrapping_mul(8);
  let len_at = if tail.len() < BLOCK_LEN - 8 {
    BLOCK_LEN - 8
  } else {
    BLOCK_LEN * 2 - 8
  };
  last[len_at..len_at + 8].copy_from_slice(&bit_len.to_le_bytes());
  for block in last[..len_at + 8].as_chunks::<BLOCK_LEN>().0 {
    compress(&mut state, block);
  }
  state
}

/// Mixes one 64-byte block into the running state.
fn compress(state: &mut [u32; 4], block: &[u8]) {
  let mut word_li = [0_u32; 16];
  for (slot, bytes) in word_li.iter_mut().zip(block.as_chunks::<4>().0) {
    *slot = u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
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
        .wrapping_add(K_LI[idx])
        .wrapping_add(word_li[word_idx])
        .rotate_left(SHIFT_LI[idx]),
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

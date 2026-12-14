//! MD5, used only by the 11g `O5LOGON` session-key combination.

const SHIFT: [u32; 64] = [
  7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 5, 9, 14, 20, 5, 9, 14, 20, 5, 9, 14,
  20, 5, 9, 14, 20, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 6, 10, 15, 21, 6,
  10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21,
];

const TABLE: [u32; 64] = [
  0xd76aa478, 0xe8c7b756, 0x242070db, 0xc1bdceee, 0xf57c0faf, 0x4787c62a, 0xa8304613, 0xfd469501,
  0x698098d8, 0x8b44f7af, 0xffff5bb1, 0x895cd7be, 0x6b901122, 0xfd987193, 0xa679438e, 0x49b40821,
  0xf61e2562, 0xc040b340, 0x265e5a51, 0xe9b6c7aa, 0xd62f105d, 0x02441453, 0xd8a1e681, 0xe7d3fbc8,
  0x21e1cde6, 0xc33707d6, 0xf4d50d87, 0x455a14ed, 0xa9e3e905, 0xfcefa3f8, 0x676f02d9, 0x8d2a4c8a,
  0xfffa3942, 0x8771f681, 0x6d9d6122, 0xfde5380c, 0xa4beea44, 0x4bdecfa9, 0xf6bb4b60, 0xbebfbc70,
  0x289b7ec6, 0xeaa127fa, 0xd4ef3085, 0x04881d05, 0xd9d4d039, 0xe6db99e5, 0x1fa27cf8, 0xc4ac5665,
  0xf4292244, 0x432aff97, 0xab9423a7, 0xfc93a039, 0x655b59c3, 0x8f0ccc92, 0xffeff47d, 0x85845dd1,
  0x6fa87e4f, 0xfe2ce6e0, 0xa3014314, 0x4e0811a1, 0xf7537e82, 0xbd3af235, 0x2ad7d2bb, 0xeb86d391,
];

/// Computes the MD5 digest of `data`.
#[must_use]
pub fn md5(data: &[u8]) -> [u8; 16] {
  let mut state = [0x67452301_u32, 0xefcdab89, 0x98badcfe, 0x10325476];
  let bit_len = (data.len() as u64).wrapping_mul(8);
  let mut padded = Vec::with_capacity(data.len() + 72);
  padded.extend_from_slice(data);
  padded.push(0x80);
  while padded.len() % 64 != 56 {
    padded.push(0);
  }
  padded.extend_from_slice(&bit_len.to_le_bytes());
  for chunk in padded.as_chunks::<64>().0 {
    let mut words = [0_u32; 16];
    for (index, word) in words.iter_mut().enumerate() {
      let raw = &chunk[4 * index..4 * index + 4];
      *word = u32::from_le_bytes([raw[0], raw[1], raw[2], raw[3]]);
    }
    let mut a = state[0];
    let mut b = state[1];
    let mut c = state[2];
    let mut d = state[3];
    for round in 0..64 {
      let (func, index) = match round / 16 {
        0 => ((b & c) | (!b & d), round),
        1 => ((d & b) | (!d & c), (5 * round + 1) % 16),
        2 => (b ^ c ^ d, (3 * round + 5) % 16),
        _ => (c ^ (b | !d), (7 * round) % 16),
      };
      let temp = d;
      d = c;
      c = b;
      b = b.wrapping_add(
        a.wrapping_add(func)
          .wrapping_add(TABLE[round])
          .wrapping_add(words[index])
          .rotate_left(SHIFT[round]),
      );
      a = temp;
    }
    state[0] = state[0].wrapping_add(a);
    state[1] = state[1].wrapping_add(b);
    state[2] = state[2].wrapping_add(c);
    state[3] = state[3].wrapping_add(d);
  }
  let mut out = [0_u8; 16];
  for (index, word) in state.iter().enumerate() {
    out[4 * index..4 * index + 4].copy_from_slice(&word.to_le_bytes());
  }
  out
}

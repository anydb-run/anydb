//! Minimal SHA-1 used by `redis.sha1hex` and the script cache.
//!
//! The digest only feeds script identity, so this module keeps the algorithm
//! in one place instead of threading an extra crate through the runtime.

/// Size of one SHA-1 digest.
pub const DIGEST_LEN: usize = 20;

const BLOCK_LEN: usize = 64;

/// Computes the SHA-1 digest of one byte slice.
#[must_use]
pub fn digest(raw: &[u8]) -> [u8; DIGEST_LEN] {
  let mut state = [
    0x6745_2301u32,
    0xEFCD_AB89,
    0x98BA_DCFE,
    0x1032_5476,
    0xC3D2_E1F0,
  ];
  let mut msg = Vec::with_capacity(raw.len() + BLOCK_LEN);
  msg.extend_from_slice(raw);
  msg.push(0x80);
  while msg.len() % BLOCK_LEN != 56 {
    msg.push(0);
  }
  let bit_len = (raw.len() as u64).wrapping_mul(8);
  msg.extend_from_slice(&bit_len.to_be_bytes());
  let mut block = [0u8; BLOCK_LEN];
  let mut at = 0usize;
  while at < msg.len() {
    let Some(chunk) = msg.get(at..at + BLOCK_LEN) else {
      break;
    };
    block.copy_from_slice(chunk);
    compress(&mut state, &block);
    at += BLOCK_LEN;
  }
  let mut out = [0u8; DIGEST_LEN];
  for (idx, word) in state.iter().enumerate() {
    let at = idx * 4;
    if let Some(slot) = out.get_mut(at..at + 4) {
      slot.copy_from_slice(&word.to_be_bytes());
    }
  }
  out
}

/// Renders one digest as lowercase hexadecimal bytes.
#[must_use]
pub fn hex(raw: &[u8]) -> Box<[u8]> {
  const HEX: &[u8; 16] = b"0123456789abcdef";
  let mut out = Vec::with_capacity(DIGEST_LEN * 2);
  for byte in digest(raw) {
    out.push(HEX[usize::from(byte >> 4)]);
    out.push(HEX[usize::from(byte & 0x0f)]);
  }
  out.into_boxed_slice()
}

fn compress(state: &mut [u32; 5], block: &[u8; BLOCK_LEN]) {
  let mut word = [0u32; 80];
  for (idx, slot) in word.iter_mut().take(16).enumerate() {
    let at = idx * 4;
    let mut bytes = [0u8; 4];
    if let Some(raw) = block.get(at..at + 4) {
      bytes.copy_from_slice(raw);
    }
    *slot = u32::from_be_bytes(bytes);
  }
  for idx in 16..80 {
    let prev = |back: usize| word.get(idx - back).copied().unwrap_or(0);
    word[idx] = (prev(3) ^ prev(8) ^ prev(14) ^ prev(16)).rotate_left(1);
  }
  let mut a = state[0];
  let mut b = state[1];
  let mut c = state[2];
  let mut d = state[3];
  let mut e = state[4];
  for (idx, &value) in word.iter().enumerate() {
    let (f, k) = match idx {
      0..=19 => ((b & c) | (!b & d), 0x5A82_7999),
      20..=39 => (b ^ c ^ d, 0x6ED9_EBA1),
      40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1B_BCDC),
      _ => (b ^ c ^ d, 0xCA62_C1D6),
    };
    let temp = a
      .rotate_left(5)
      .wrapping_add(f)
      .wrapping_add(e)
      .wrapping_add(k)
      .wrapping_add(value);
    e = d;
    d = c;
    c = b.rotate_left(30);
    b = a;
    a = temp;
  }
  if let Some(slot) = state.get_mut(0) {
    *slot = slot.wrapping_add(a);
  }
  if let Some(slot) = state.get_mut(1) {
    *slot = slot.wrapping_add(b);
  }
  if let Some(slot) = state.get_mut(2) {
    *slot = slot.wrapping_add(c);
  }
  if let Some(slot) = state.get_mut(3) {
    *slot = slot.wrapping_add(d);
  }
  if let Some(slot) = state.get_mut(4) {
    *slot = slot.wrapping_add(e);
  }
}

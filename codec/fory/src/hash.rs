//! MurmurHash3 x64 128 used by Fory TypeDef headers.

const C1: u64 = 0x87c3_7b91_1142_53d5;
const C2: u64 = 0x4cf5_ad43_2745_937f;

#[inline]
fn fmix(mut value: u64) -> u64 {
  value ^= value >> 33;
  value = value.wrapping_mul(0xff51_afd7_ed55_8ccd);
  value ^= value >> 33;
  value = value.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
  value ^= value >> 33;
  value
}

#[inline]
fn block(k1: u64, k2: u64, h1: &mut u64, h2: &mut u64) {
  let mut k1 = k1.wrapping_mul(C1);
  k1 = k1.rotate_left(31);
  k1 = k1.wrapping_mul(C2);
  *h1 ^= k1;
  *h1 = h1.rotate_left(27);
  *h1 = h1.wrapping_add(*h2);
  *h1 = h1.wrapping_mul(5).wrapping_add(0x52dc_e729);

  let mut k2 = k2.wrapping_mul(C2);
  k2 = k2.rotate_left(33);
  k2 = k2.wrapping_mul(C1);
  *h2 ^= k2;
  *h2 = h2.rotate_left(31);
  *h2 = h2.wrapping_add(*h1);
  *h2 = h2.wrapping_mul(5).wrapping_add(0x3849_5ab5);
}

#[inline]
fn tail_block(raw: &[u8]) -> (u64, u64) {
  let mut k1 = 0u64;
  let mut k2 = 0u64;
  let len = raw.len();
  if len >= 15 {
    k2 ^= u64::from(raw[14]) << 48;
  }
  if len >= 14 {
    k2 ^= u64::from(raw[13]) << 40;
  }
  if len >= 13 {
    k2 ^= u64::from(raw[12]) << 32;
  }
  if len >= 12 {
    k2 ^= u64::from(raw[11]) << 24;
  }
  if len >= 11 {
    k2 ^= u64::from(raw[10]) << 16;
  }
  if len >= 10 {
    k2 ^= u64::from(raw[9]) << 8;
  }
  if len >= 9 {
    k2 ^= u64::from(raw[8]);
    k2 = k2.wrapping_mul(C2).rotate_left(33).wrapping_mul(C1);
  }
  if len >= 8 {
    k1 ^= u64::from(raw[7]) << 56;
  }
  if len >= 7 {
    k1 ^= u64::from(raw[6]) << 48;
  }
  if len >= 6 {
    k1 ^= u64::from(raw[5]) << 40;
  }
  if len >= 5 {
    k1 ^= u64::from(raw[4]) << 32;
  }
  if len >= 4 {
    k1 ^= u64::from(raw[3]) << 24;
  }
  if len >= 3 {
    k1 ^= u64::from(raw[2]) << 16;
  }
  if len >= 2 {
    k1 ^= u64::from(raw[1]) << 8;
  }
  if len >= 1 {
    k1 ^= u64::from(raw[0]);
    k1 = k1.wrapping_mul(C1).rotate_left(31).wrapping_mul(C2);
  }
  (k1, k2)
}

/// Computes MurmurHash3 over `raw` followed by a two-byte tail without
/// allocating a joined buffer.
pub(crate) fn murmur3_x64_128_with_tail(raw: &[u8], tail: [u8; 2], seed: u64) -> (u64, u64) {
  let mut h1 = seed;
  let mut h2 = seed;
  let (chunk_li, remainder) = raw.as_chunks::<16>();
  for chunk in chunk_li {
    let k1 = u64::from_le_bytes(chunk[..8].try_into().unwrap_or_default());
    let k2 = u64::from_le_bytes(chunk[8..].try_into().unwrap_or_default());
    block(k1, k2, &mut h1, &mut h2);
  }
  // The remainder plus the two tail bytes can form at most one extra block
  // followed by a short tail, so a single stack buffer covers every case.
  let mut buf = [0u8; 17];
  buf[..remainder.len()].copy_from_slice(remainder);
  buf[remainder.len()..remainder.len() + tail.len()].copy_from_slice(&tail);
  let total = remainder.len() + tail.len();
  let block_cnt = total / 16;
  for index in 0..block_cnt {
    let start = index * 16;
    let chunk = &buf[start..start + 16];
    let k1 = u64::from_le_bytes(chunk[..8].try_into().unwrap_or_default());
    let k2 = u64::from_le_bytes(chunk[8..].try_into().unwrap_or_default());
    block(k1, k2, &mut h1, &mut h2);
  }
  let (k1, k2) = tail_block(&buf[block_cnt * 16..total]);
  finish(h1, h2, k1, k2, raw.len() as u64 + tail.len() as u64)
}

#[inline]
fn finish(mut h1: u64, mut h2: u64, k1: u64, k2: u64, len: u64) -> (u64, u64) {
  h1 ^= k1;
  h2 ^= k2;
  h1 ^= len;
  h2 ^= len;
  h1 = h1.wrapping_add(h2);
  h2 = h2.wrapping_add(h1);
  h1 = fmix(h1);
  h2 = fmix(h2);
  h1 = h1.wrapping_add(h2);
  h2 = h2.wrapping_add(h1);
  (h1, h2)
}

//! `fearless_simd` banded GF(2) dot-product kernels with zero `unsafe`.

use fearless_simd::{Bytes, Level, Select, Simd, SimdBase, u8x16, u8x32, u64x4};

use crate::hash::mask_for_bits;

const SHUF16_0: [u8; 32] = [
  0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1,
];
const SHUF16_1: [u8; 32] = [
  2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3,
];
const SHUF16_2: [u8; 32] = [
  4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5,
];
const SHUF16_3: [u8; 32] = [
  6, 6, 6, 6, 6, 6, 6, 6, 6, 6, 6, 6, 6, 6, 6, 6, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7,
];
const BIT_MASK_16_32: [u8; 32] = [
  1, 1, 2, 2, 4, 4, 8, 8, 16, 16, 32, 32, 64, 64, 128, 128, 1, 1, 2, 2, 4, 4, 8, 8, 16, 16, 32, 32,
  64, 64, 128, 128,
];
const MASK32_PAIR: [u64; 4] = [
  0x0000_0000_0000_0000,
  0x0000_0000_FFFF_FFFF,
  0xFFFF_FFFF_0000_0000,
  0xFFFF_FFFF_FFFF_FFFF,
];

/// Returns the active SIMD dispatch level (`Level::new()` under `std`,
/// compile-time `Level::baseline()` otherwise).
#[inline(always)]
pub(crate) fn simd_level() -> Level {
  #[cfg(feature = "std")]
  {
    Level::new()
  }
  #[cfg(not(feature = "std"))]
  {
    Level::baseline()
  }
}

/// Evaluates a 64-column band dot product using SIMD when an aligned-length
/// window fits in `data`, falling back to scalar at layer edges.
#[inline(always)]
pub(crate) fn dot_simd<S: Simd>(simd: S, data: &[u8], start: u32, bits: u8, coeff: u64) -> u64 {
  match bits {
    8 => {
      let at = start as usize;
      if let Some(win) = data
        .get(at..at + 64)
        .and_then(|s| <&[u8; 64]>::try_from(s).ok())
      {
        return u64::from(xor_filter::dot8_simd(simd, win, coeff));
      }
      u64::from(xor_filter::dot8_scalar(data, start, coeff))
    }
    16 => {
      let at = start as usize * 2;
      if let Some(win) = data
        .get(at..at + 128)
        .and_then(|s| <&[u8; 128]>::try_from(s).ok())
      {
        return u64::from(dot16_simd(simd, win, coeff));
      }
      dot16_scalar(data, start, coeff)
    }
    32 => {
      let at = start as usize * 4;
      if let Some(win) = data
        .get(at..at + 256)
        .and_then(|s| <&[u8; 256]>::try_from(s).ok())
      {
        return u64::from(dot32_simd(simd, win, coeff));
      }
      dot32_scalar(data, start, coeff)
    }
    64 => {
      let at = start as usize * 8;
      if let Some(win) = data
        .get(at..at + 512)
        .and_then(|s| <&[u8; 512]>::try_from(s).ok())
      {
        return dot64_simd(simd, win, coeff);
      }
      dot64_scalar(data, start, coeff)
    }
    _ => dot_packed_scalar(data, start, bits, coeff),
  }
}

/// Scalar band dot product across all widths `1..=64`.
#[inline(always)]
pub(crate) fn dot_scalar(data: &[u8], start: u32, bits: u8, coeff: u64) -> u64 {
  match bits {
    8 => u64::from(xor_filter::dot8_scalar(data, start, coeff)),
    16 => dot16_scalar(data, start, coeff),
    32 => dot32_scalar(data, start, coeff),
    64 => dot64_scalar(data, start, coeff),
    _ => dot_packed_scalar(data, start, bits, coeff),
  }
}

/// Evaluates a 128-byte `bits == 16` band window with zero branches and zero `unsafe`.
#[inline(always)]
fn dot16_simd<S: Simd>(simd: S, win: &[u8; 128], coeff: u64) -> u16 {
  let cb = coeff.to_le_bytes();
  let c16 = u8x16::load_array(
    simd,
    [
      cb[0], cb[1], cb[2], cb[3], cb[4], cb[5], cb[6], cb[7], 0, 0, 0, 0, 0, 0, 0, 0,
    ],
  );
  let c_dup = u8x32::block_splat(c16);
  let bit_mask = u8x32::load_array_ref(simd, &BIT_MASK_16_32);
  let zero = u8x32::splat(simd, 0);
  let m0 = (c_dup.swizzle_dyn_within_blocks(u8x32::load_array_ref(simd, &SHUF16_0)) & bit_mask)
    .simd_eq(bit_mask);
  let m1 = (c_dup.swizzle_dyn_within_blocks(u8x32::load_array_ref(simd, &SHUF16_1)) & bit_mask)
    .simd_eq(bit_mask);
  let m2 = (c_dup.swizzle_dyn_within_blocks(u8x32::load_array_ref(simd, &SHUF16_2)) & bit_mask)
    .simd_eq(bit_mask);
  let m3 = (c_dup.swizzle_dyn_within_blocks(u8x32::load_array_ref(simd, &SHUF16_3)) & bit_mask)
    .simd_eq(bit_mask);
  let (chunk_li, _) = win.as_chunks::<32>();
  let v0 = u8x32::load_array_ref(simd, &chunk_li[0]);
  let v1 = u8x32::load_array_ref(simd, &chunk_li[1]);
  let v2 = u8x32::load_array_ref(simd, &chunk_li[2]);
  let v3 = u8x32::load_array_ref(simd, &chunk_li[3]);
  let acc =
    (m0.select(v0, zero) ^ m1.select(v1, zero)) ^ (m2.select(v2, zero) ^ m3.select(v3, zero));
  let [a, b, c, d] = u64x4::from_bytes(acc).to_array();
  let mut x = a ^ b ^ c ^ d;
  x ^= x >> 32;
  x ^= x >> 16;
  x as u16
}

/// Evaluates a 256-byte `bits == 32` band window across `u64x4` lanes.
#[inline(always)]
fn dot32_simd<S: Simd>(simd: S, win: &[u8; 256], coeff: u64) -> u32 {
  let (block_li, _) = win.as_chunks::<32>();
  let mut acc0 = u64x4::splat(simd, 0);
  let mut acc1 = u64x4::splat(simd, 0);
  for (i, block) in block_li.iter().enumerate() {
    let shift = i * 8;
    let c = (coeff >> shift) as usize;
    let m = u64x4::load_array(
      simd,
      [
        MASK32_PAIR[c & 3],
        MASK32_PAIR[(c >> 2) & 3],
        MASK32_PAIR[(c >> 4) & 3],
        MASK32_PAIR[(c >> 6) & 3],
      ],
    );
    let v = u64x4::from_bytes(u8x32::load_array_ref(simd, block));
    let masked = v & m;
    if i & 1 == 0 {
      acc0 ^= masked;
    } else {
      acc1 ^= masked;
    }
  }
  let [a, b, c, d] = (acc0 ^ acc1).to_array();
  let mut x = a ^ b ^ c ^ d;
  x ^= x >> 32;
  x as u32
}

/// Evaluates a 512-byte `bits == 64` band window across `u64x4` lanes.
#[inline(always)]
fn dot64_simd<S: Simd>(simd: S, win: &[u8; 512], coeff: u64) -> u64 {
  let (block_li, _) = win.as_chunks::<32>();
  let mut acc0 = u64x4::splat(simd, 0);
  let mut acc1 = u64x4::splat(simd, 0);
  for (i, block) in block_li.iter().enumerate() {
    let c = coeff >> (i * 4);
    let m = u64x4::load_array(
      simd,
      [
        0u64.wrapping_sub(c & 1),
        0u64.wrapping_sub((c >> 1) & 1),
        0u64.wrapping_sub((c >> 2) & 1),
        0u64.wrapping_sub((c >> 3) & 1),
      ],
    );
    let v = u64x4::from_bytes(u8x32::load_array_ref(simd, block));
    let masked = v & m;
    if i & 1 == 0 {
      acc0 ^= masked;
    } else {
      acc1 ^= masked;
    }
  }
  let [a, b, c, d] = (acc0 ^ acc1).to_array();
  a ^ b ^ c ^ d
}

#[inline(always)]
fn dot16_scalar(data: &[u8], start: u32, coeff: u64) -> u64 {
  let mut acc = 0u16;
  let mut rest = coeff;
  while rest != 0 {
    let col = start as usize + rest.trailing_zeros() as usize;
    let at = col * 2;
    if let Some(s) = data.get(at..at + 2) {
      acc ^= u16::from_le_bytes([s[0], s[1]]);
    }
    rest &= rest - 1;
  }
  u64::from(acc)
}

#[inline(always)]
fn dot32_scalar(data: &[u8], start: u32, coeff: u64) -> u64 {
  let mut acc = 0u32;
  let mut rest = coeff;
  while rest != 0 {
    let col = start as usize + rest.trailing_zeros() as usize;
    let at = col * 4;
    if let Some(s) = data.get(at..at + 4) {
      acc ^= u32::from_le_bytes([s[0], s[1], s[2], s[3]]);
    }
    rest &= rest - 1;
  }
  u64::from(acc)
}

#[inline(always)]
fn dot64_scalar(data: &[u8], start: u32, coeff: u64) -> u64 {
  let mut acc = 0u64;
  let mut rest = coeff;
  while rest != 0 {
    let col = start as usize + rest.trailing_zeros() as usize;
    let at = col * 8;
    if let Some(s) = data.get(at..at + 8) {
      acc ^= u64::from_le_bytes([s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7]]);
    }
    rest &= rest - 1;
  }
  acc
}

#[inline(always)]
fn dot_packed_scalar(data: &[u8], start: u32, bits: u8, coeff: u64) -> u64 {
  let bits_n = usize::from(bits);
  let bits_u32 = u32::from(bits);
  let mut acc = 0u64;
  let mut rest = coeff;
  while rest != 0 {
    let col = start as usize + rest.trailing_zeros() as usize;
    let bit_at = col * bits_n;
    let byte = bit_at >> 3;
    let shift = (bit_at & 7) as u32;
    let lo = read_u64_le_padded(data, byte);
    let mut v = lo >> shift;
    if shift > 0
      && shift + bits_u32 > 64
      && let Some(&b8) = data.get(byte + 8)
    {
      v |= u64::from(b8) << (64 - shift);
    }
    acc ^= v;
    rest &= rest - 1;
  }
  acc & mask_for_bits(bits)
}

#[inline(always)]
fn read_u64_le_padded(data: &[u8], off: usize) -> u64 {
  if let Some(s) = data.get(off..off + 8) {
    return u64::from_le_bytes([s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7]]);
  }
  let mut buf = [0u8; 8];
  if let Some(tail) = data.get(off..) {
    let take = tail.len().min(8);
    buf[..take].copy_from_slice(&tail[..take]);
  }
  u64::from_le_bytes(buf)
}

//! SIMD byte/nibble/PFor packing and scanning kernels.

use std::mem::MaybeUninit;

use fearless_simd::{Bytes, Simd, SimdBase, SimdMask, u8x16, u16x8};

use super::{LANE, scalar, store16};
use crate::{Error, Result};

pub(super) fn xor80_impl<S: Simd>(s: S, src: &[u8], dst: &mut [MaybeUninit<u8>]) {
  let (chunk_li, tail) = src.as_chunks::<LANE>();
  let (dst_li, dst_tail) = dst.as_chunks_mut::<LANE>();
  let mask = u8x16::splat(s, 0x80);
  for (c, d) in chunk_li.iter().zip(dst_li) {
    let v = u8x16::from_slice(s, c) ^ mask;
    // SAFETY: `d` has `LANE` bytes.
    unsafe { store16(v, d) };
  }
  scalar::xor80(tail, dst_tail);
}

#[inline(always)]
fn sum_block<S: Simd>(s: S, chunk_li: &[[u8; LANE]], max_v: &mut u8x16<S>) -> u64 {
  let zero = u8x16::splat(s, 0);
  let mut acc_lo = u16x8::splat(s, 0);
  let mut acc_hi = u16x8::splat(s, 0);
  for c in chunk_li {
    let v = u8x16::from_slice(s, c);
    *max_v = (*max_v).max(v);
    acc_lo += v.zip_low(zero).bitcast::<u16x8<S>>();
    acc_hi += v.zip_high(zero).bitcast::<u16x8<S>>();
  }
  let mut lane = [0u16; 8];
  (acc_lo + acc_hi).store_slice(&mut lane);
  lane.iter().map(|&x| u64::from(x)).sum()
}

#[inline(always)]
pub(super) fn sum_and_max_impl<S: Simd>(s: S, src: &[u8]) -> (u64, u8) {
  // 64 * 255 = 16320 per lane, so `acc_lo + acc_hi <= 32640` never overflows `u16`.
  let (block_li, rem) = src.as_chunks::<{ 64 * LANE }>();
  let mut max_v = u8x16::splat(s, 0);
  let mut total = 0u64;
  for block in block_li {
    total += sum_block(s, block.as_chunks::<LANE>().0, &mut max_v);
  }
  let (chunk_li, tail) = rem.as_chunks::<LANE>();
  if !chunk_li.is_empty() {
    total += sum_block(s, chunk_li, &mut max_v);
  }
  let (ts, tm) = scalar::sum_and_max(tail);
  (total + ts, max_v.reduce_max().max(tm))
}

#[inline(always)]
pub(super) fn is_ascii_impl<S: Simd>(s: S, src: &[u8]) -> bool {
  let (chunk_li, tail) = src.as_chunks::<{ 8 * LANE }>();
  let mut acc = u8x16::splat(s, 0);
  for c in chunk_li {
    let v0 = u8x16::from_slice(s, &c[..LANE]);
    let v1 = u8x16::from_slice(s, &c[LANE..2 * LANE]);
    let v2 = u8x16::from_slice(s, &c[2 * LANE..3 * LANE]);
    let v3 = u8x16::from_slice(s, &c[3 * LANE..4 * LANE]);
    let v4 = u8x16::from_slice(s, &c[4 * LANE..5 * LANE]);
    let v5 = u8x16::from_slice(s, &c[5 * LANE..6 * LANE]);
    let v6 = u8x16::from_slice(s, &c[6 * LANE..7 * LANE]);
    let v7 = u8x16::from_slice(s, &c[7 * LANE..]);
    acc = acc | ((v0 | v1) | (v2 | v3)) | ((v4 | v5) | (v6 | v7));
  }
  let (rem, tail) = tail.as_chunks::<LANE>();
  for c in rem {
    acc |= u8x16::from_slice(s, c);
  }
  acc.reduce_max() < 0x80 && tail.is_ascii()
}

#[inline(always)]
pub(super) fn minmax_impl<S: Simd>(s: S, src: &[u8]) -> (u8, u8) {
  let (chunk_li, tail) = src.as_chunks::<LANE>();
  let mut lo = u8x16::splat(s, u8::MAX);
  let mut hi = u8x16::splat(s, u8::MIN);
  for c in chunk_li {
    let v = u8x16::from_slice(s, c);
    lo = lo.min(v);
    hi = hi.max(v);
  }
  let (tl, th) = scalar::minmax(tail);
  (lo.reduce_min().min(tl), hi.reduce_max().max(th))
}

#[inline(always)]
pub(super) fn nibble_impl<S: Simd>(
  s: S,
  packed: &[u8],
  base: u8,
  dst: &mut [MaybeUninit<u8>],
) -> u8 {
  let (chunk_li, tail) = packed.as_chunks::<LANE>();
  let mut acc = u8x16::splat(s, 0);
  let (dst_li, dst_tail) = dst.as_chunks_mut::<{ 2 * LANE }>();
  for (c, d) in chunk_li.iter().zip(dst_li) {
    let v = u8x16::from_slice(s, c);
    let lo = v & 15;
    let hi = v >> 4;
    acc = acc.max(lo.max(hi));
    let (d0, d1) = d.split_at_mut(LANE);
    // SAFETY: `d0` and `d1` each have length `LANE`.
    unsafe {
      store16(lo.zip_low(hi) + base, d0);
      store16(lo.zip_high(hi) + base, d1);
    }
  }
  acc.reduce_max().max(scalar::nibble(tail, base, dst_tail))
}

#[inline(always)]
fn for_each_esc(
  mut mask: u32,
  esc_li: &[u8],
  k: &mut usize,
  mut f: impl FnMut(usize, u8),
) -> Result<()> {
  while mask != 0 {
    let pos = mask.trailing_zeros() as usize;
    let e = *esc_li.get(*k).ok_or(Error::Packing)?;
    f(pos, e);
    *k += 1;
    mask &= mask - 1;
  }
  Ok(())
}

#[inline(always)]
fn push_pfor_esc<S: Simd>(
  v: u8x16<S>,
  esc_v: u8x16<S>,
  base_idx: usize,
  esc_li: &[u8],
  k: &mut usize,
  out: &mut Vec<(u32, u8)>,
) -> Result<()> {
  let lo = v & 15;
  let hi = v >> 4;
  let m0 = lo.zip_low(hi).simd_eq(esc_v).to_bitmask() as u32;
  let m1 = lo.zip_high(hi).simd_eq(esc_v).to_bitmask() as u32;
  for_each_esc(m0 | (m1 << 16), esc_li, k, |pos, e| {
    out.push(((base_idx + pos) as u32, e));
  })
}

#[inline(always)]
pub(super) fn unpfor_nibble_impl<S: Simd>(
  s: S,
  packed: &[u8],
  base: u8,
  n: usize,
  dst: &mut [MaybeUninit<u8>],
  esc_li: &[u8],
) -> Result<usize> {
  let full = n / 2;
  let (chunk_li, tail) = packed[..full].as_chunks::<LANE>();
  let (dst_li, dst_tail) = dst[..2 * full].as_chunks_mut::<{ 2 * LANE }>();
  let mut k = 0usize;
  let base_v = u8x16::splat(s, base);
  let esc_v = u8x16::splat(s, 15);
  for (c, d) in chunk_li.iter().zip(dst_li) {
    let v = u8x16::from_slice(s, c);
    let lo = v & 15;
    let hi = v >> 4;
    let n0 = lo.zip_low(hi);
    let n1 = lo.zip_high(hi);
    let (d0, d1) = d.split_at_mut(LANE);
    // SAFETY: `d0` and `d1` each have length `LANE`.
    unsafe {
      store16(n0 + base_v, d0);
      store16(n1 + base_v, d1);
    }
    let m0 = n0.simd_eq(esc_v).to_bitmask() as u32;
    let m1 = n1.simd_eq(esc_v).to_bitmask() as u32;
    for_each_esc(m0 | (m1 << 16), esc_li, &mut k, |pos, e| {
      d[pos].write(e);
    })?;
  }
  scalar::unpfor_nibble_chunk(tail, base, dst_tail, esc_li, &mut k)?;
  if n & 1 == 1 {
    dst[n - 1].write(scalar::unpfor_nib(packed[full] & 15, base, esc_li, &mut k)?);
  }
  Ok(k)
}

#[inline(always)]
pub(super) fn scan_pfor_esc_impl<S: Simd>(
  s: S,
  packed: &[u8],
  n: usize,
  esc_li: &[u8],
  out: &mut Vec<(u32, u8)>,
) -> Result<()> {
  let full = n / 2;
  let (c4_li, rem4) = packed[..full].as_chunks::<{ 4 * LANE }>();
  let esc_v = u8x16::splat(s, 15);
  let mut k = 0usize;
  for (ci, c) in c4_li.iter().enumerate() {
    let v0 = u8x16::from_slice(s, &c[..LANE]);
    let v1 = u8x16::from_slice(s, &c[LANE..2 * LANE]);
    let v2 = u8x16::from_slice(s, &c[2 * LANE..3 * LANE]);
    let v3 = u8x16::from_slice(s, &c[3 * LANE..]);
    let m0 = (v0 & 15).max(v0 >> 4);
    let m1 = (v1 & 15).max(v1 >> 4);
    let m2 = (v2 & 15).max(v2 >> 4);
    let m3 = (v3 & 15).max(v3 >> 4);
    if (m0.max(m1)).max(m2.max(m3)).simd_eq(esc_v).to_bitmask() != 0 {
      for (j, v) in [v0, v1, v2, v3].into_iter().enumerate() {
        push_pfor_esc(v, esc_v, (ci * 4 + j) * (2 * LANE), esc_li, &mut k, out)?;
      }
    }
  }
  let done4 = c4_li.len() * (4 * LANE);
  let (c1_li, tail) = rem4.as_chunks::<LANE>();
  for (ri, c) in c1_li.iter().enumerate() {
    let v = u8x16::from_slice(s, c);
    let m = (v & 15).max(v >> 4);
    if m.simd_eq(esc_v).to_bitmask() != 0 {
      push_pfor_esc(v, esc_v, (done4 + ri * LANE) * 2, esc_li, &mut k, out)?;
    }
  }
  let done = done4 + c1_li.len() * LANE;
  scalar::scan_pfor_esc_chunk(tail, done * 2, esc_li, &mut k, out)?;
  if n & 1 == 1 && (packed[full] & 15) == 15 {
    let e = *esc_li.get(k).ok_or(Error::Packing)?;
    out.push(((n - 1) as u32, e));
    k += 1;
  }
  if k != esc_li.len() {
    return Err(Error::Packing);
  }
  Ok(())
}

#[inline(always)]
pub(super) fn pack_nibble_impl<S: Simd>(s: S, src: &[u8], base: u8, dst: &mut [MaybeUninit<u8>]) {
  let (chunk_li, tail) = src.as_chunks::<{ 2 * LANE }>();
  let (dst_li, dst_tail) = dst.as_chunks_mut::<LANE>();
  let base_v = u8x16::splat(s, base);
  for (c, d) in chunk_li.iter().zip(dst_li) {
    let a = u8x16::from_slice(s, &c[..LANE]) - base_v;
    let b = u8x16::from_slice(s, &c[LANE..]) - base_v;
    let packed = a.unzip_low(b) | (a.unzip_high(b) << 4);
    // SAFETY: `d` has `LANE` bytes.
    unsafe { store16(packed, d) };
  }
  scalar::pack_nibble(tail, base, dst_tail);
}

#[inline(always)]
pub(super) fn pack_pfor_impl<S: Simd>(
  s: S,
  src: &[u8],
  base: u8,
  dst: &mut [MaybeUninit<u8>],
  esc: &mut Vec<u8>,
) {
  let (chunk_li, tail) = src.as_chunks::<{ 2 * LANE }>();
  let (dst_li, dst_tail) = dst.as_chunks_mut::<LANE>();
  let base_v = u8x16::splat(s, base);
  let esc_v = u8x16::splat(s, 15);
  for (c, d) in chunk_li.iter().zip(dst_li) {
    let a = u8x16::from_slice(s, &c[..LANE]) - base_v;
    let b = u8x16::from_slice(s, &c[LANE..]) - base_v;
    if a.max(b).min(esc_v).simd_eq(esc_v).to_bitmask() == 0 {
      let packed = a.unzip_low(b) | (a.unzip_high(b) << 4);
      // SAFETY: `d` has `LANE` bytes.
      unsafe { store16(packed, d) };
    } else {
      scalar::pack_pfor(c, base, d, esc);
    }
  }
  scalar::pack_pfor(tail, base, dst_tail, esc);
}

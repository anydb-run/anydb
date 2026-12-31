//! Portable kernels; also the tail / odd-width fallback of the vector backend.

use std::mem::MaybeUninit;

use super::{Bit4Plane, Kern};
use crate::{Error, Result, num::UInt};

pub(super) struct Scalar;

impl Kern for Scalar {
  fn is_ascii(s: &[u8]) -> bool {
    s.is_ascii()
  }

  fn minmax(s: &[u8]) -> (u8, u8) {
    minmax(s)
  }

  fn sum_and_max(s: &[u8]) -> (u64, u8) {
    sum_and_max(s)
  }

  fn nibble(packed: &[u8], base: u8, dst: &mut [MaybeUninit<u8>]) -> u8 {
    nibble(packed, base, dst)
  }

  fn unpfor_nibble(
    packed: &[u8],
    base: u8,
    n: usize,
    dst: &mut [MaybeUninit<u8>],
    esc_li: &[u8],
  ) -> Result<usize> {
    let full = n / 2;
    let mut k = 0;
    unpfor_nibble_chunk(&packed[..full], base, &mut dst[..2 * full], esc_li, &mut k)?;
    if n & 1 == 1 {
      dst[n - 1].write(unpfor_nib(packed[full] & 15, base, esc_li, &mut k)?);
    }
    Ok(k)
  }

  fn scan_pfor_esc(packed: &[u8], n: usize, esc_li: &[u8], out: &mut Vec<(u32, u8)>) -> Result<()> {
    let full = n / 2;
    let mut k = 0;
    scan_pfor_esc_chunk(&packed[..full], 0, esc_li, &mut k, out)?;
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

  fn pack_nibble(src: &[u8], base: u8, dst: &mut [MaybeUninit<u8>]) {
    pack_nibble(src, base, dst);
  }

  fn pack_pfor(src: &[u8], base: u8, dst: &mut [MaybeUninit<u8>], esc: &mut Vec<u8>) {
    pack_pfor(src, base, dst, esc);
  }

  fn split_plane_li<U: UInt>(src: &[U], f: impl Fn(U) -> U, dst_li: &mut [&mut [MaybeUninit<u8>]]) {
    split_plane_li(src, &f, 0, dst_li);
  }

  fn split_f32_plane(
    src: &[u32],
    p0: &mut [MaybeUninit<u8>],
    p1: &mut [MaybeUninit<u8>],
    p2: &mut [MaybeUninit<u8>],
    p3: &mut [MaybeUninit<u8>],
  ) {
    split_f32_plane(src, 0, p0, p1, p2, p3);
  }

  unsafe fn merge_f32_strided(ptr_li: [*const u8; 4], n: usize, dst: *mut u8, stride: usize) {
    // SAFETY: caller upholds bounds.
    unsafe { merge_f32_tail(ptr_li, 0, n, dst, stride) };
  }

  unsafe fn merge_f32_bit4_strided(
    ptr_li: [*const u8; 3],
    p3: Bit4Plane,
    n: usize,
    dst: *mut u8,
    stride: usize,
  ) {
    // SAFETY: caller upholds bounds.
    unsafe { merge_f32_bit4_tail(ptr_li, p3, 0, n, dst, stride) };
  }

  unsafe fn merge_f32_group<const K: usize>(
    ptr_li: [[*const u8; 4]; K],
    _raw3_step: Option<usize>,
    n: usize,
    dst: *mut u8,
    off_li: [usize; K],
    stride: usize,
  ) {
    // SAFETY: caller upholds bounds.
    unsafe { merge_f32_group_tail::<K>(ptr_li, 0, n, dst, off_li, stride) };
  }

  unsafe fn merge_f32_bit4_group<const K: usize>(
    ptr_li: [[*const u8; 3]; K],
    p3: [Bit4Plane; K],
    _raw3_step: Option<usize>,
    n: usize,
    dst: *mut u8,
    off_li: [usize; K],
    stride: usize,
  ) {
    // SAFETY: caller upholds bounds.
    unsafe { merge_f32_bit4_group_tail::<K>(ptr_li, p3, 0, n, dst, off_li, stride) };
  }

  fn xor80(src: &[u8], dst: &mut [MaybeUninit<u8>]) {
    xor80(src, dst);
  }

  fn merge_add<U: UInt>(plane_li: &[&[u8]], n: usize, base: U, dst: &mut [MaybeUninit<U>]) {
    merge(plane_li, &|x: U| x.wadd(base), 0, n, dst);
  }

  fn merge_f64_rotr1(plane_li: &[&[u8]], n: usize, dst: &mut [MaybeUninit<u64>]) {
    merge(plane_li, &|x: u64| x.rotate_right(1), 0, n, dst);
  }
}

pub(super) fn minmax(s: &[u8]) -> (u8, u8) {
  s.iter()
    .fold((u8::MAX, u8::MIN), |(lo, hi), &b| (lo.min(b), hi.max(b)))
}

pub(super) fn sum_and_max(s: &[u8]) -> (u64, u8) {
  s.iter()
    .fold((0u64, 0u8), |(sum, hi), &b| (sum + u64::from(b), hi.max(b)))
}

/// Splits `f(src[from..])` across disjoint destination byte planes.
pub(super) fn split_plane_li<U: UInt>(
  src: &[U],
  f: &impl Fn(U) -> U,
  from: usize,
  dst_li: &mut [&mut [MaybeUninit<u8>]],
) {
  if from >= src.len() {
    return;
  }
  for (i, &v) in src.iter().enumerate().skip(from) {
    let v = f(v);
    for (k, dst) in dst_li.iter_mut().enumerate() {
      dst[i].write(v.byte(k));
    }
  }
}

/// Splits `src[from..]` rotated `f32` words into 4 byte planes.
pub(super) fn split_f32_plane(
  src: &[u32],
  from: usize,
  p0: &mut [MaybeUninit<u8>],
  p1: &mut [MaybeUninit<u8>],
  p2: &mut [MaybeUninit<u8>],
  p3: &mut [MaybeUninit<u8>],
) {
  for i in from..src.len() {
    let b = src[i].rotate_left(1).to_le_bytes();
    p0[i].write(b[0]);
    p1[i].write(b[1]);
    p2[i].write(b[2]);
    p3[i].write(b[3]);
  }
}

#[inline(always)]
unsafe fn merge_f32_one(ptr_li: [*const u8; 4], i: usize) -> u32 {
  // SAFETY: `i` stays within every plane.
  unsafe {
    let b0 = *ptr_li[0].add(i);
    let b1 = *ptr_li[1].add(i);
    let b2 = *ptr_li[2].add(i);
    let b3 = *ptr_li[3].add(i);
    u32::from_le_bytes([b0, b1, b2, b3]).rotate_right(1)
  }
}

#[inline(always)]
unsafe fn merge_f32_bit4_one(ptr_li: [*const u8; 3], p3: Bit4Plane, i: usize) -> u32 {
  // SAFETY: `i` stays within planes and packed nibbles.
  unsafe {
    let idx = p3.idx + i;
    let nib = (*p3.ptr.add(idx >> 1) >> ((idx & 1) << 2)) & 15;
    let b0 = *ptr_li[0].add(i);
    let b1 = *ptr_li[1].add(i);
    let b2 = *ptr_li[2].add(i);
    let b3 = p3.base.wrapping_add(nib);
    u32::from_le_bytes([b0, b1, b2, b3]).rotate_right(1)
  }
}

/// Merges `from..n` rotated `f32` values into strided `dst` slots.
///
/// # Safety
/// Every plane has `n` readable bytes; `dst.byte_add(i * stride)` is writable for `from <= i < n`.
#[inline(always)]
pub(super) unsafe fn merge_f32_tail(
  ptr_li: [*const u8; 4],
  from: usize,
  n: usize,
  dst: *mut u8,
  stride: usize,
) {
  for i in from..n {
    // SAFETY: caller upholds plane and destination bounds.
    unsafe {
      let bit = merge_f32_one(ptr_li, i);
      dst.byte_add(i * stride).cast::<u32>().write_unaligned(bit);
    }
  }
}

/// Merges `from..n` rotated `f32` values with 4-bit exponent plane into strided `dst` slots.
///
/// # Safety
/// Planes `0..3` have `n` readable bytes; `p3.ptr` covers `p3.idx + from..p3.idx + n`;
/// `dst.byte_add(i * stride)` is writable for `from <= i < n`.
#[inline(always)]
pub(super) unsafe fn merge_f32_bit4_tail(
  ptr_li: [*const u8; 3],
  p3: Bit4Plane,
  from: usize,
  n: usize,
  dst: *mut u8,
  stride: usize,
) {
  for i in from..n {
    // SAFETY: caller upholds plane and destination bounds.
    unsafe {
      let bit = merge_f32_bit4_one(ptr_li, p3, i);
      dst.byte_add(i * stride).cast::<u32>().write_unaligned(bit);
    }
  }
}

/// Merges `from..n` groups of `K` rotated `f32` fields from raw planes into strided struct slots.
///
/// # Safety
/// Every plane has `n` readable bytes; `dst.byte_add(i * stride + off_li[k])` is writable.
#[inline(always)]
pub(super) unsafe fn merge_f32_group_tail<const K: usize>(
  ptr_li: [[*const u8; 4]; K],
  from: usize,
  n: usize,
  dst: *mut u8,
  off_li: [usize; K],
  stride: usize,
) {
  for i in from..n {
    // SAFETY: caller upholds bounds.
    unsafe {
      let d = dst.add(i * stride);
      for k in 0..K {
        let bit = merge_f32_one(ptr_li[k], i);
        d.add(off_li[k]).cast::<u32>().write_unaligned(bit);
      }
    }
  }
}

/// Merges `from..n` groups of `K` rotated `f32` fields with 4-bit exponent planes.
///
/// # Safety
/// Every plane and packed nibble slice covers `from..n`; `dst.byte_add(i * stride + off_li[k])` is writable.
#[inline(always)]
pub(super) unsafe fn merge_f32_bit4_group_tail<const K: usize>(
  ptr_li: [[*const u8; 3]; K],
  p3: [Bit4Plane; K],
  from: usize,
  n: usize,
  dst: *mut u8,
  off_li: [usize; K],
  stride: usize,
) {
  for i in from..n {
    // SAFETY: caller upholds bounds.
    unsafe {
      let d = dst.add(i * stride);
      for k in 0..K {
        let bit = merge_f32_bit4_one(ptr_li[k], p3[k], i);
        d.add(off_li[k]).cast::<u32>().write_unaligned(bit);
      }
    }
  }
}

pub(super) fn xor80(src: &[u8], dst: &mut [MaybeUninit<u8>]) {
  for (&b, d) in src.iter().zip(dst) {
    d.write(b ^ 0x80);
  }
}

/// Merges values `from..n`.
#[inline(always)]
pub(super) fn merge<U: UInt>(
  plane_li: &[&[u8]],
  f: &impl Fn(U) -> U,
  from: usize,
  n: usize,
  dst: &mut [MaybeUninit<U>],
) {
  for (i, d) in (from..n).zip(&mut dst[from..n]) {
    let v = plane_li
      .iter()
      .enumerate()
      .fold(U::ZERO, |acc, (k, p)| acc.wadd(U::from_byte(p[i], k)));
    d.write(f(v));
  }
}

pub(super) fn nibble(packed: &[u8], base: u8, dst: &mut [MaybeUninit<u8>]) -> u8 {
  let mut hi = 0;
  for (&b, d) in packed.iter().zip(dst.as_chunks_mut::<2>().0) {
    let (l, h) = (b & 15, b >> 4);
    hi = hi.max(l).max(h);
    d[0].write(base.wrapping_add(l));
    d[1].write(base.wrapping_add(h));
  }
  hi
}

#[inline(always)]
pub(super) fn unpfor_nib(nib: u8, base: u8, esc_li: &[u8], k: &mut usize) -> Result<u8> {
  if nib == 15 {
    let e = *esc_li.get(*k).ok_or(Error::Packing)?;
    *k += 1;
    Ok(e)
  } else {
    Ok(base.wrapping_add(nib))
  }
}

#[cold]
pub(super) fn unpfor_nibble_chunk(
  packed: &[u8],
  base: u8,
  dst: &mut [MaybeUninit<u8>],
  esc_li: &[u8],
  k: &mut usize,
) -> Result<()> {
  for (&b, d) in packed.iter().zip(dst.as_chunks_mut::<2>().0) {
    d[0].write(unpfor_nib(b & 15, base, esc_li, k)?);
    d[1].write(unpfor_nib(b >> 4, base, esc_li, k)?);
  }
  Ok(())
}

#[cold]
pub(super) fn scan_pfor_esc_chunk(
  packed: &[u8],
  base_idx: usize,
  esc_li: &[u8],
  k: &mut usize,
  out: &mut Vec<(u32, u8)>,
) -> Result<()> {
  for (i, &b) in packed.iter().enumerate() {
    let idx = base_idx + 2 * i;
    if (b & 15) == 15 {
      let e = *esc_li.get(*k).ok_or(Error::Packing)?;
      out.push((idx as u32, e));
      *k += 1;
    }
    if (b >> 4) == 15 {
      let e = *esc_li.get(*k).ok_or(Error::Packing)?;
      out.push(((idx + 1) as u32, e));
      *k += 1;
    }
  }
  Ok(())
}

pub(super) fn pack_nibble(src: &[u8], base: u8, dst: &mut [MaybeUninit<u8>]) {
  for (p, d) in src.as_chunks::<2>().0.iter().zip(dst) {
    let lo = p[0].wrapping_sub(base);
    let hi = p[1].wrapping_sub(base);
    d.write(lo | (hi << 4));
  }
}

pub(super) fn pack_pfor(src: &[u8], base: u8, dst: &mut [MaybeUninit<u8>], esc: &mut Vec<u8>) {
  let mut enc = |v: u8| {
    let d = v.wrapping_sub(base);
    if d >= 15 {
      esc.push(v);
      15
    } else {
      d
    }
  };
  for (p, d) in src.as_chunks::<2>().0.iter().zip(dst) {
    let lo = enc(p[0]);
    let hi = enc(p[1]);
    d.write(lo | (hi << 4));
  }
}

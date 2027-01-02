//! `fearless_simd` kernels for little-endian targets (memory order == wire order).
//! Each loop step handles 16 values: map them through `f` in registers, then
//! transpose bytes <-> planes with interleaved loads / stores.

mod byte;
mod f32_plane;
mod int_plane;

use std::{mem::MaybeUninit, slice::from_raw_parts};

use byte::{
  is_ascii_impl, minmax_impl, nibble_impl, pack_nibble_impl, pack_pfor_impl, scan_pfor_esc_impl,
  sum_and_max_impl, unpfor_nibble_impl, xor80_impl,
};
use f32_plane::{
  QuadDst, is_contig_f32, merge_f32_bit4_pair_impl, merge_f32_bit4_quad_impl,
  merge_f32_bit4_strided_impl, merge_f32_bit4_triple_impl, merge_f32_pair_impl,
  merge_f32_quad_impl, merge_f32_strided_impl, merge_f32_triple_impl, split_f32_plane_impl,
};
use fearless_simd::{Level, Simd, dispatch, u8x16};
use int_plane::{merge_add_impl, merge_f64_rotr1_impl, split_plane_impl};

use super::{Bit4Plane, F32GroupOut, Kern, scalar};
use crate::{Result, num::UInt};

pub(super) struct Vector;

const LANE: usize = 16;
const HALF: usize = 8;

#[inline(always)]
fn level() -> Level {
  Level::try_detect().unwrap_or_else(Level::baseline)
}

/// Raw byte view of plain integers.
#[inline(always)]
fn as_raw<U: UInt>(s: &[U]) -> &[u8] {
  // SAFETY: `U` is a plain integer without padding.
  unsafe { from_raw_parts(s.as_ptr().cast(), size_of_val(s)) }
}

/// Stores `v` into the first `LANE` uninitialized bytes of `d`.
///
/// # Safety
/// `d.len() >= LANE`.
#[inline(always)]
unsafe fn store16<S: Simd>(v: u8x16<S>, d: &mut [MaybeUninit<u8>]) {
  debug_assert!(d.len() >= LANE);
  let arr: [u8; LANE] = v.into();
  // SAFETY: `d` has at least `LANE` slots and `[MaybeUninit<u8>; LANE]` matches `[u8; LANE]` layout.
  unsafe { d.as_mut_ptr().cast::<[u8; LANE]>().write_unaligned(arr) };
}

/// Stores 16 bytes `v` at `dst.add(byte_off)`.
///
/// # Safety
/// `dst.add(byte_off)..dst.add(byte_off + LANE)` must be writable.
#[inline(always)]
unsafe fn store_byte16<S: Simd>(v: u8x16<S>, dst: *mut u8, byte_off: usize) {
  let arr: [u8; LANE] = v.into();
  // SAFETY: caller ensures `LANE` writable bytes at `dst.add(byte_off)`.
  unsafe { dst.add(byte_off).cast::<[u8; LANE]>().write_unaligned(arr) };
}

const fn simd_size(size: usize) -> bool {
  matches!(size, 2 | 4 | 8)
}

impl Kern for Vector {
  fn is_ascii(s: &[u8]) -> bool {
    dispatch!(level(), simd => is_ascii_impl(simd, s))
  }

  fn minmax(s: &[u8]) -> (u8, u8) {
    dispatch!(level(), simd => minmax_impl(simd, s))
  }

  fn sum_and_max(s: &[u8]) -> (u64, u8) {
    dispatch!(level(), simd => sum_and_max_impl(simd, s))
  }

  fn nibble(packed: &[u8], base: u8, dst: &mut [MaybeUninit<u8>]) -> u8 {
    dispatch!(level(), simd => nibble_impl(simd, packed, base, dst))
  }

  fn unpfor_nibble(
    packed: &[u8],
    base: u8,
    n: usize,
    dst: &mut [MaybeUninit<u8>],
    esc_li: &[u8],
  ) -> Result<usize> {
    dispatch!(level(), simd => unpfor_nibble_impl(simd, packed, base, n, dst, esc_li))
  }

  fn scan_pfor_esc(packed: &[u8], n: usize, esc_li: &[u8], out: &mut Vec<(u32, u8)>) -> Result<()> {
    dispatch!(level(), simd => scan_pfor_esc_impl(simd, packed, n, esc_li, out))
  }

  fn pack_nibble(src: &[u8], base: u8, dst: &mut [MaybeUninit<u8>]) {
    dispatch!(level(), simd => pack_nibble_impl(simd, src, base, dst));
  }

  fn pack_pfor(src: &[u8], base: u8, dst: &mut [MaybeUninit<u8>], esc: &mut Vec<u8>) {
    dispatch!(level(), simd => pack_pfor_impl(simd, src, base, dst, esc));
  }

  fn split_plane_li<U: UInt>(src: &[U], f: impl Fn(U) -> U, dst_li: &mut [&mut [MaybeUninit<u8>]]) {
    let done = if simd_size(U::SIZE) {
      dispatch!(level(), simd => split_plane_impl(simd, src, &f, dst_li))
    } else {
      0
    };
    scalar::split_plane_li(src, &f, done, dst_li);
  }

  fn split_f32_plane(
    src: &[u32],
    p0: &mut [MaybeUninit<u8>],
    p1: &mut [MaybeUninit<u8>],
    p2: &mut [MaybeUninit<u8>],
    p3: &mut [MaybeUninit<u8>],
  ) {
    let done = if src.len() >= LANE {
      dispatch!(level(), simd => split_f32_plane_impl(simd, src, p0, p1, p2, p3))
    } else {
      0
    };
    scalar::split_f32_plane(src, done, p0, p1, p2, p3);
  }

  unsafe fn merge_f32_strided(ptr_li: [*const u8; 4], n: usize, dst: *mut u8, stride: usize) {
    let done = if n >= LANE {
      // SAFETY: caller upholds bounds.
      dispatch!(level(), simd => unsafe { merge_f32_strided_impl(simd, ptr_li, n, dst, stride) })
    } else {
      0
    };
    // SAFETY: caller upholds bounds.
    unsafe { scalar::merge_f32_tail(ptr_li, done, n, dst, stride) };
  }

  unsafe fn merge_f32_bit4_strided(
    mut ptr_li: [*const u8; 3],
    mut p3: Bit4Plane,
    mut n: usize,
    mut dst: *mut u8,
    stride: usize,
  ) {
    if n <= 1 {
      // SAFETY: handle the last row without advancing a strided field pointer beyond it.
      unsafe { scalar::merge_f32_bit4_tail(ptr_li, p3, 0, n, dst, stride) };
      return;
    }
    if p3.idx & 1 == 1 {
      // SAFETY: leading odd element aligns `p3.idx` to a byte boundary.
      unsafe {
        scalar::merge_f32_bit4_tail(ptr_li, p3, 0, 1, dst, stride);
        ptr_li = [ptr_li[0].add(1), ptr_li[1].add(1), ptr_li[2].add(1)];
        p3.idx += 1;
        dst = dst.byte_add(stride);
        n -= 1;
      }
    }
    let done = if n >= 2 * LANE {
      // SAFETY: caller upholds bounds and `p3.idx` is even.
      dispatch!(level(), simd => unsafe {
        merge_f32_bit4_strided_impl(simd, ptr_li, p3, n, dst, stride)
      })
    } else {
      0
    };
    // SAFETY: caller upholds bounds.
    unsafe { scalar::merge_f32_bit4_tail(ptr_li, p3, done, n, dst, stride) };
  }

  unsafe fn merge_f32_group<const K: usize>(
    ptr_li: [[*const u8; 4]; K],
    raw3_step: Option<usize>,
    n: usize,
    dst: *mut u8,
    off_li: [usize; K],
    stride: usize,
  ) {
    if !is_contig_f32::<K>(off_li) {
      for k in 0..K {
        // SAFETY: caller upholds bounds across all `K` fields.
        unsafe {
          Self::merge_f32_strided(ptr_li[k], n, dst.add(off_li[k]), stride);
        }
      }
      return;
    }
    // SAFETY: caller ensures `off_li[0]` starts `K` contiguous `f32` slots per element.
    let d = unsafe { dst.add(off_li[0]) };
    let min_n = if K == 3 { LANE } else { HALF };
    let done = if n < min_n {
      0
    } else {
      match K {
        2 => {
          let pair = [ptr_li[0], ptr_li[1]];
          // SAFETY: caller upholds bounds.
          dispatch!(level(), simd => unsafe { merge_f32_pair_impl(simd, pair, n, d, stride) })
        }
        3 => {
          let triple = [ptr_li[0], ptr_li[1], ptr_li[2]];
          // SAFETY: caller upholds bounds.
          dispatch!(level(), simd => unsafe { merge_f32_triple_impl(simd, triple, n, d, stride) })
        }
        4 => {
          let quad = [ptr_li[0], ptr_li[1], ptr_li[2], ptr_li[3]];
          // SAFETY: caller upholds bounds.
          dispatch!(level(), simd => unsafe {
            merge_f32_quad_impl(simd, quad, raw3_step, n, d, stride)
          })
        }
        _ => 0,
      }
    };
    // SAFETY: caller upholds bounds.
    unsafe { scalar::merge_f32_group_tail::<K>(ptr_li, done, n, dst, off_li, stride) };
  }

  unsafe fn merge_f32_bit4_group<const K: usize>(
    mut ptr_li: [[*const u8; 3]; K],
    mut p3: [Bit4Plane; K],
    raw3_step: Option<usize>,
    mut n: usize,
    mut out: F32GroupOut<K>,
  ) {
    if n <= 1 {
      // SAFETY: handle the last row without advancing a strided field pointer beyond it.
      unsafe { scalar::merge_f32_bit4_group_tail::<K>(ptr_li, p3, 0, n, out) };
      return;
    }
    let parity = p3[0].idx & 1;
    if !is_contig_f32::<K>(out.off_li) || !p3.iter().all(|p| (p.idx & 1) == parity) {
      for k in 0..K {
        // SAFETY: caller upholds bounds; fallback per field for gaps or diverging parities.
        unsafe {
          Self::merge_f32_bit4_strided(ptr_li[k], p3[k], n, out.dst.add(out.off_li[k]), out.stride);
        }
      }
      return;
    }
    if parity == 1 {
      // SAFETY: leading odd element aligns every field's `p3.idx` to a byte boundary.
      unsafe {
        scalar::merge_f32_bit4_group_tail::<K>(ptr_li, p3, 0, 1, out);
        for k in 0..K {
          ptr_li[k] = [
            ptr_li[k][0].add(1),
            ptr_li[k][1].add(1),
            ptr_li[k][2].add(1),
          ];
          p3[k].idx += 1;
        }
        out.dst = out.dst.add(out.stride);
        n -= 1;
      }
    }
    // SAFETY: caller ensures `out.off_li[0]` starts `K` contiguous `f32` slots per element.
    let d = unsafe { out.dst.add(out.off_li[0]) };
    let stride = out.stride;
    let min_n = if K == 3 { LANE } else { HALF };
    let done = if n < min_n {
      0
    } else {
      match K {
        2 => {
          let pair = [ptr_li[0], ptr_li[1]];
          let p3_pair = [p3[0], p3[1]];
          // SAFETY: caller upholds bounds and even nibble indices.
          dispatch!(level(), simd => unsafe {
            merge_f32_bit4_pair_impl(simd, pair, p3_pair, n, d, stride)
          })
        }
        3 => {
          let triple = [ptr_li[0], ptr_li[1], ptr_li[2]];
          let p3_triple = [p3[0], p3[1], p3[2]];
          // SAFETY: caller upholds bounds and even nibble indices.
          dispatch!(level(), simd => unsafe {
            merge_f32_bit4_triple_impl(simd, triple, p3_triple, n, d, stride)
          })
        }
        4 => {
          let quad = [ptr_li[0], ptr_li[1], ptr_li[2], ptr_li[3]];
          let p3_quad = [p3[0], p3[1], p3[2], p3[3]];
          // SAFETY: caller upholds bounds and even nibble indices.
          dispatch!(level(), simd => unsafe {
            merge_f32_bit4_quad_impl(
              simd,
              quad,
              p3_quad,
              QuadDst {
                raw3_step,
                n,
                dst: d,
                stride,
              },
            )
          })
        }
        _ => 0,
      }
    };
    // SAFETY: caller upholds bounds.
    unsafe { scalar::merge_f32_bit4_group_tail::<K>(ptr_li, p3, done, n, out) };
  }

  fn xor80(src: &[u8], dst: &mut [MaybeUninit<u8>]) {
    dispatch!(level(), simd => xor80_impl(simd, src, dst));
  }

  fn merge_add<U: UInt>(plane_li: &[&[u8]], n: usize, base: U, dst: &mut [MaybeUninit<U>]) {
    let done = if n >= LANE && simd_size(U::SIZE) {
      dispatch!(level(), simd => merge_add_impl(simd, plane_li, n, base, dst))
    } else {
      0
    };
    scalar::merge(plane_li, &|x: U| x.wadd(base), done, n, dst);
  }

  fn merge_f64_rotr1(plane_li: &[&[u8]], n: usize, dst: &mut [MaybeUninit<u64>]) {
    let done = if n >= LANE && plane_li.len() >= 8 {
      dispatch!(level(), simd => merge_f64_rotr1_impl(simd, plane_li, n, dst))
    } else {
      0
    };
    scalar::merge(plane_li, &|x: u64| x.rotate_right(1), done, n, dst);
  }
}

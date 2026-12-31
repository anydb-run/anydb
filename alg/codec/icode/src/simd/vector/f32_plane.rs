//! SIMD f32 4-plane split, transpose, and strided multi-column merge kernels.

use std::{mem::MaybeUninit, slice::from_raw_parts};

use fearless_simd::{
  Bytes, Simd, SimdBase, SimdCombine, SimdFrom, SimdInterleaved, SimdSplit, u8x16, u16x8, u32x4,
  u32x8, u64x2,
};

use super::{Bit4Plane, HALF, LANE, as_raw, store_byte16, store16};

/// Quad-field output target and step metadata for `merge_f32_quad_core`.
#[derive(Clone, Copy)]
pub(super) struct QuadDst {
  pub raw3_step: Option<usize>,
  pub n: usize,
  pub dst: *mut u8,
  pub stride: usize,
}

#[inline(always)]
pub(super) fn split_f32_plane_impl<S: Simd>(
  s: S,
  src: &[u32],
  p0: &mut [MaybeUninit<u8>],
  p1: &mut [MaybeUninit<u8>],
  p2: &mut [MaybeUninit<u8>],
  p3: &mut [MaybeUninit<u8>],
) -> usize {
  let (chunk_li, _) = src.as_chunks::<LANE>();
  let (d0_li, _) = p0.as_chunks_mut::<LANE>();
  let (d1_li, _) = p1.as_chunks_mut::<LANE>();
  let (d2_li, _) = p2.as_chunks_mut::<LANE>();
  let (d3_li, _) = p3.as_chunks_mut::<LANE>();
  for ((((&c, d0), d1), d2), d3) in chunk_li.iter().zip(d0_li).zip(d1_li).zip(d2_li).zip(d3_li) {
    let [b0, b1, b2, b3] = u8x16::load_four_interleaved(s, as_raw(&c));
    let v0 = (b0 << 1) | (b3 >> 7);
    let v1 = (b1 << 1) | (b0 >> 7);
    let v2 = (b2 << 1) | (b1 >> 7);
    let v3 = (b3 << 1) | (b2 >> 7);
    // SAFETY: each chunk is `LANE` bytes.
    unsafe {
      store16(v0, d0);
      store16(v1, d1);
      store16(v2, d2);
      store16(v3, d3);
    }
  }
  chunk_li.len() * LANE
}

#[inline(always)]
fn transpose_f32_16<S: Simd>(
  p0: u8x16<S>,
  p1: u8x16<S>,
  p2: u8x16<S>,
  p3: u8x16<S>,
) -> [u32x4<S>; 4] {
  let a0: u16x8<S> = p0.zip_low(p1).bitcast();
  let a1: u16x8<S> = p0.zip_high(p1).bitcast();
  let b0: u16x8<S> = p2.zip_low(p3).bitcast();
  let b1: u16x8<S> = p2.zip_high(p3).bitcast();
  [
    a0.zip_low(b0).bitcast(),
    a0.zip_high(b0).bitcast(),
    a1.zip_low(b1).bitcast(),
    a1.zip_high(b1).bitcast(),
  ]
}

#[inline(always)]
fn merge_f32_16<S: Simd>(p0: u8x16<S>, p1: u8x16<S>, p2: u8x16<S>, p3: u8x16<S>) -> [u32x4<S>; 4] {
  let [w0, w1, w2, w3] = transpose_f32_16(p0, p1, p2, p3);
  [
    (w0 >> 1) | (w0 << 31),
    (w1 >> 1) | (w1 << 31),
    (w2 >> 1) | (w2 << 31),
    (w3 >> 1) | (w3 << 31),
  ]
}

#[inline(always)]
fn merge_f32_16_y<S: Simd>(
  p0: u8x16<S>,
  p1: u8x16<S>,
  p2: u8x16<S>,
  p3: u8x16<S>,
) -> [u32x8<S>; 2] {
  let [w0, w1, w2, w3] = transpose_f32_16(p0, p1, p2, p3);
  let y0 = w0.combine(w1);
  let y1 = w2.combine(w3);
  [(y0 >> 1) | (y0 << 31), (y1 >> 1) | (y1 << 31)]
}

/// Unpacks 4 rotated float byte planes into 8 rotated-back `u32` elements.
#[inline(always)]
fn merge_f32_8<S: Simd>(p0: u8x16<S>, p1: u8x16<S>, p2: u8x16<S>, p3: u8x16<S>) -> [u32x4<S>; 2] {
  let a: u16x8<S> = p0.zip_low(p1).bitcast();
  let b: u16x8<S> = p2.zip_low(p3).bitcast();
  let w0: u32x4<S> = a.zip_low(b).bitcast();
  let w1: u32x4<S> = a.zip_high(b).bitcast();
  [(w0 >> 1) | (w0 << 31), (w1 >> 1) | (w1 << 31)]
}

#[inline(always)]
unsafe fn load3_u8x16<S: Simd>(
  s: S,
  q0: *const u8,
  q1: *const u8,
  q2: *const u8,
) -> (u8x16<S>, u8x16<S>, u8x16<S>) {
  // SAFETY: caller guarantees `LANE` readable bytes at each pointer.
  unsafe {
    (
      u8x16::from_slice(s, from_raw_parts(q0, LANE)),
      u8x16::from_slice(s, from_raw_parts(q1, LANE)),
      u8x16::from_slice(s, from_raw_parts(q2, LANE)),
    )
  }
}

#[inline(always)]
unsafe fn load_and_merge_f32_16_y<S: Simd>(
  s: S,
  ptr_li: [*const u8; 3],
  off: usize,
  p3: u8x16<S>,
) -> [u32x8<S>; 2] {
  // SAFETY: caller guarantees `LANE` readable bytes at `ptr_li[0..3] + off`.
  let (p0, p1, p2) = unsafe {
    load3_u8x16(
      s,
      ptr_li[0].add(off),
      ptr_li[1].add(off),
      ptr_li[2].add(off),
    )
  };
  merge_f32_16_y(p0, p1, p2, p3)
}

#[inline(always)]
unsafe fn load_and_merge_f32_16_step_y<S: Simd>(
  s: S,
  base: *const u8,
  step: usize,
  step2: usize,
  p3: u8x16<S>,
) -> [u32x8<S>; 2] {
  // SAFETY: caller guarantees `LANE` readable bytes at `base`, `base + step`, and `base + step2`.
  let (p0, p1, p2) = unsafe { load3_u8x16(s, base, base.add(step), base.add(step2)) };
  merge_f32_16_y(p0, p1, p2, p3)
}

#[inline(always)]
unsafe fn load8_u8x16<S: Simd>(s: S, ptr: *const u8) -> u8x16<S> {
  // SAFETY: caller guarantees `ptr..ptr + 8` is readable.
  let lo = u64::from_le(unsafe { ptr.cast::<u64>().read_unaligned() });
  u64x2::simd_from(s, [lo, 0]).to_bytes()
}

#[inline(always)]
unsafe fn load4_bit4_8<S: Simd>(s: S, ptr: *const u8, base_v: u8x16<S>) -> u8x16<S> {
  // SAFETY: caller guarantees `ptr..ptr + 4` is readable.
  let raw = u32::from_le(unsafe { ptr.cast::<u32>().read_unaligned() });
  let v = u64x2::simd_from(s, [u64::from(raw), 0]).to_bytes();
  (v & 15).zip_low(v >> 4) + base_v
}

#[inline(always)]
unsafe fn load8_bit4_16<S: Simd>(s: S, ptr: *const u8, base_v: u8x16<S>) -> u8x16<S> {
  // SAFETY: caller guarantees `ptr..ptr + 8` is readable.
  let v = unsafe { load8_u8x16(s, ptr) };
  (v & 15).zip_low(v >> 4) + base_v
}

#[inline(always)]
unsafe fn load_and_merge_f32_8<S: Simd>(
  s: S,
  ptr_li: [*const u8; 3],
  off: usize,
  p3: u8x16<S>,
) -> [u32x4<S>; 2] {
  // SAFETY: caller guarantees `8` readable bytes at `ptr_li[0..3] + off`.
  let (p0, p1, p2) = unsafe {
    (
      load8_u8x16(s, ptr_li[0].add(off)),
      load8_u8x16(s, ptr_li[1].add(off)),
      load8_u8x16(s, ptr_li[2].add(off)),
    )
  };
  merge_f32_8(p0, p1, p2, p3)
}

#[inline(always)]
unsafe fn store4_strided<S: Simd>(w: u32x4<S>, dst: *mut u8, stride: usize) {
  let [w01, w23] = <[u64; 2]>::from(w.bitcast::<u64x2<S>>());
  let s2 = stride * 2;
  let s3 = stride * 3;
  // SAFETY: caller ensures `dst.byte_add(k * stride)` is writable as `u32` for `k in 0..4`.
  unsafe {
    dst.cast::<u32>().write_unaligned(w01 as u32);
    dst
      .add(stride)
      .cast::<u32>()
      .write_unaligned((w01 >> 32) as u32);
    dst.add(s2).cast::<u32>().write_unaligned(w23 as u32);
    dst
      .add(s3)
      .cast::<u32>()
      .write_unaligned((w23 >> 32) as u32);
  }
}

#[inline(always)]
unsafe fn load_and_merge_f32_16_quad<S: Simd>(
  s: S,
  ptr_li: [*const u8; 3],
  off: usize,
  p3: u8x16<S>,
) -> [u32x4<S>; 4] {
  // SAFETY: caller guarantees `LANE` readable bytes at each plane pointer + `off`.
  let (p0, p1, p2) = unsafe {
    load3_u8x16(
      s,
      ptr_li[0].add(off),
      ptr_li[1].add(off),
      ptr_li[2].add(off),
    )
  };
  merge_f32_16(p0, p1, p2, p3)
}

#[inline(always)]
unsafe fn store_16_f32<S: Simd>(r: [u32x4<S>; 4], dst: *mut u8, stride: usize) {
  if stride == size_of::<f32>() {
    // SAFETY: caller ensures `LANE` contiguous writable `f32` slots at `dst`.
    unsafe {
      for (k, w) in r.into_iter().enumerate() {
        let a: [u32; 4] = w.into();
        dst
          .add(k * size_of::<[u32; 4]>())
          .cast::<[u32; 4]>()
          .write_unaligned(a);
      }
    }
  } else {
    let s4 = stride * 4;
    let s8 = stride * 8;
    let s12 = stride * 12;
    // SAFETY: caller ensures `LANE` strided writable `f32` slots at `dst`.
    unsafe {
      store4_strided(r[0], dst, stride);
      store4_strided(r[1], dst.byte_add(s4), stride);
      store4_strided(r[2], dst.byte_add(s8), stride);
      store4_strided(r[3], dst.byte_add(s12), stride);
    }
  }
}

#[inline(always)]
unsafe fn load_and_merge_f32_16<S: Simd>(
  s: S,
  ptr_li: [*const u8; 3],
  off: usize,
  p3: u8x16<S>,
  dst: *mut u8,
  stride: usize,
) {
  // SAFETY: caller guarantees bounds for planes and destination slots.
  unsafe {
    let r = load_and_merge_f32_16_quad(s, ptr_li, off, p3);
    store_16_f32(r, dst, stride);
  }
}

#[inline(always)]
unsafe fn store_4_f32_2<S: Simd>(r0: u32x4<S>, r1: u32x4<S>, dst: *mut u8, stride: usize) {
  let [w0, w1] = <[u64; 2]>::from(r0.zip_low(r1).bitcast::<u64x2<S>>());
  let [w2, w3] = <[u64; 2]>::from(r0.zip_high(r1).bitcast::<u64x2<S>>());
  let (s2, s3) = (stride * 2, stride * 3);
  // SAFETY: caller guarantees 4 strided `2 * f32` slots at `dst`.
  unsafe {
    dst.cast::<u64>().write_unaligned(w0);
    dst.add(stride).cast::<u64>().write_unaligned(w1);
    dst.add(s2).cast::<u64>().write_unaligned(w2);
    dst.add(s3).cast::<u64>().write_unaligned(w3);
  }
}

#[inline(always)]
unsafe fn store_4_f32_3<S: Simd>(
  r0: u32x4<S>,
  r1: u32x4<S>,
  r2: u32x4<S>,
  dst: *mut u8,
  stride: usize,
) {
  let [w0, w1] = <[u64; 2]>::from(r0.zip_low(r1).bitcast::<u64x2<S>>());
  let [w2, w3] = <[u64; 2]>::from(r0.zip_high(r1).bitcast::<u64x2<S>>());
  let [z01, z23] = <[u64; 2]>::from(r2.bitcast::<u64x2<S>>());
  let (s2, s3) = (stride * 2, stride * 3);
  // SAFETY: caller guarantees 4 strided `3 * f32` slots at `dst`.
  unsafe {
    let d1 = dst.add(stride);
    let d2 = dst.add(s2);
    let d3 = dst.add(s3);
    dst.cast::<u64>().write_unaligned(w0);
    dst.add(8).cast::<u32>().write_unaligned(z01 as u32);
    d1.cast::<u64>().write_unaligned(w1);
    d1.add(8).cast::<u32>().write_unaligned((z01 >> 32) as u32);
    d2.cast::<u64>().write_unaligned(w2);
    d2.add(8).cast::<u32>().write_unaligned(z23 as u32);
    d3.cast::<u64>().write_unaligned(w3);
    d3.add(8).cast::<u32>().write_unaligned((z23 >> 32) as u32);
  }
}

#[inline(always)]
unsafe fn store_4_f32_4<S: Simd>(
  r0: u32x4<S>,
  r1: u32x4<S>,
  r2: u32x4<S>,
  r3: u32x4<S>,
  dst: *mut u8,
  stride: usize,
) {
  let ab0 = r0.zip_low(r1).bitcast::<u64x2<S>>();
  let ab1 = r0.zip_high(r1).bitcast::<u64x2<S>>();
  let cd0 = r2.zip_low(r3).bitcast::<u64x2<S>>();
  let cd1 = r2.zip_high(r3).bitcast::<u64x2<S>>();
  let (s2, s3) = (stride * 2, stride * 3);
  // SAFETY: caller guarantees 4 strided `4 * f32` slots at `dst`.
  unsafe {
    store_byte16(ab0.zip_low(cd0).to_bytes(), dst, 0);
    store_byte16(ab0.zip_high(cd0).to_bytes(), dst, stride);
    store_byte16(ab1.zip_low(cd1).to_bytes(), dst, s2);
    store_byte16(ab1.zip_high(cd1).to_bytes(), dst, s3);
  }
}

#[inline(always)]
unsafe fn store_8_f32_4_y<S: Simd>(r: [u32x8<S>; 4], d: &mut *mut u8, stride: usize, s4: usize) {
  let (lo0, hi0) = r[0].split();
  let (lo1, hi1) = r[1].split();
  let (lo2, hi2) = r[2].split();
  let (lo3, hi3) = r[3].split();
  // SAFETY: caller guarantees 8 strided `4 * f32` slots at `*d` and `s4 == 4 * stride`.
  unsafe {
    store_4_f32_4(lo0, lo1, lo2, lo3, *d, stride);
    *d = d.add(s4);
    store_4_f32_4(hi0, hi1, hi2, hi3, *d, stride);
    *d = d.add(s4);
  }
}

#[inline(always)]
pub(super) unsafe fn merge_f32_strided_impl<S: Simd>(
  s: S,
  ptr_li: [*const u8; 4],
  n: usize,
  dst: *mut u8,
  stride: usize,
) -> usize {
  let full = n / LANE;
  let step = LANE * stride;
  for i in 0..full {
    let o = i * LANE;
    // SAFETY: caller ensures `n` readable bytes at plane 3.
    let p3 = unsafe { u8x16::from_slice(s, from_raw_parts(ptr_li[3].add(o), LANE)) };
    // SAFETY: caller ensures readable planes and strided writable target slots.
    unsafe {
      load_and_merge_f32_16(
        s,
        [ptr_li[0], ptr_li[1], ptr_li[2]],
        o,
        p3,
        dst.byte_add(i * step),
        stride,
      );
    }
  }
  full * LANE
}

#[inline(always)]
pub(super) unsafe fn merge_f32_bit4_strided_impl<S: Simd>(
  s: S,
  ptr_li: [*const u8; 3],
  p3: Bit4Plane,
  n: usize,
  dst: *mut u8,
  stride: usize,
) -> usize {
  let full = n / (2 * LANE);
  let base_v = u8x16::splat(s, p3.base);
  let p3_byte0 = p3.idx >> 1;
  let step = LANE * stride;
  for i in 0..full {
    let o = i * (2 * LANE);
    // SAFETY: caller ensures readable packed nibble bytes at `p3_byte0 + i * LANE`.
    let v = unsafe { u8x16::from_slice(s, from_raw_parts(p3.ptr.add(p3_byte0 + i * LANE), LANE)) };
    let lo = v & 15;
    let hi = v >> 4;
    let p3_a = lo.zip_low(hi) + base_v;
    let p3_b = lo.zip_high(hi) + base_v;
    // SAFETY: caller ensures `2 * LANE` readable bytes in planes 0..3 and strided target slots.
    unsafe {
      load_and_merge_f32_16(s, ptr_li, o, p3_a, dst.byte_add(o * stride), stride);
      load_and_merge_f32_16(
        s,
        ptr_li,
        o + LANE,
        p3_b,
        dst.byte_add(o * stride + step),
        stride,
      );
    }
  }
  full * (2 * LANE)
}

#[inline(always)]
fn head3<const N: usize>(p: [*const u8; N]) -> [*const u8; 3] {
  [p[0], p[1], p[2]]
}

#[inline(always)]
unsafe fn merge_f32_pair_core<S: Simd, const N: usize>(
  s: S,
  ptr_li: [[*const u8; N]; 2],
  n: usize,
  dst: *mut u8,
  stride: usize,
  mut load_p3: impl FnMut(usize, usize) -> [u8x16<S>; 2],
) -> usize {
  let full = n / HALF;
  let step4 = 4 * stride;
  for i in 0..full {
    let o = i * HALF;
    let [p3_0, p3_1] = load_p3(i, o);
    // SAFETY: caller ensures `n` readable bytes at every plane and `dst` slots.
    unsafe {
      let r0 = load_and_merge_f32_8(s, head3(ptr_li[0]), o, p3_0);
      let r1 = load_and_merge_f32_8(s, head3(ptr_li[1]), o, p3_1);
      let d = dst.add(o * stride);
      store_4_f32_2(r0[0], r1[0], d, stride);
      store_4_f32_2(r0[1], r1[1], d.add(step4), stride);
    }
  }
  full * HALF
}

#[inline(always)]
pub(super) unsafe fn merge_f32_pair_impl<S: Simd>(
  s: S,
  ptr_li: [[*const u8; 4]; 2],
  n: usize,
  dst: *mut u8,
  stride: usize,
) -> usize {
  // SAFETY: caller ensures `n` readable bytes at every plane.
  unsafe {
    merge_f32_pair_core(s, ptr_li, n, dst, stride, |_, o| {
      [
        load8_u8x16(s, ptr_li[0][3].add(o)),
        load8_u8x16(s, ptr_li[1][3].add(o)),
      ]
    })
  }
}

#[inline(always)]
pub(super) unsafe fn merge_f32_bit4_pair_impl<S: Simd>(
  s: S,
  ptr_li: [[*const u8; 3]; 2],
  p3: [Bit4Plane; 2],
  n: usize,
  dst: *mut u8,
  stride: usize,
) -> usize {
  let base_0 = u8x16::splat(s, p3[0].base);
  let base_1 = u8x16::splat(s, p3[1].base);
  let byte0_0 = p3[0].idx >> 1;
  let byte0_1 = p3[1].idx >> 1;
  // SAFETY: caller ensures readable planes and nibbles.
  unsafe {
    merge_f32_pair_core(s, ptr_li, n, dst, stride, |i, _| {
      [
        load4_bit4_8(s, p3[0].ptr.add(byte0_0 + i * 4), base_0),
        load4_bit4_8(s, p3[1].ptr.add(byte0_1 + i * 4), base_1),
      ]
    })
  }
}

#[inline(always)]
unsafe fn merge_f32_triple_core<S: Simd, const N: usize>(
  s: S,
  ptr_li: [[*const u8; N]; 3],
  n: usize,
  dst: *mut u8,
  stride: usize,
  mut load_p3: impl FnMut(usize, usize) -> ([u8x16<S>; 2], u8x16<S>, u8x16<S>),
) -> usize {
  let full = n / LANE;
  let (step4, step8, step12) = (4 * stride, 8 * stride, 12 * stride);
  for i in 0..full {
    let o = i * LANE;
    let ([p3_0, p3_1], p3_2_lo, p3_2_hi) = load_p3(i, o);
    // SAFETY: caller ensures `n` readable bytes at every plane and `dst` slots.
    unsafe {
      let r0 = load_and_merge_f32_16_quad(s, head3(ptr_li[0]), o, p3_0);
      let r1 = load_and_merge_f32_16_quad(s, head3(ptr_li[1]), o, p3_1);
      let d = dst.add(o * stride);
      let r2_lo = load_and_merge_f32_8(s, head3(ptr_li[2]), o, p3_2_lo);
      store_4_f32_3(r0[0], r1[0], r2_lo[0], d, stride);
      store_4_f32_3(r0[1], r1[1], r2_lo[1], d.add(step4), stride);
      let r2_hi = load_and_merge_f32_8(s, head3(ptr_li[2]), o + HALF, p3_2_hi);
      store_4_f32_3(r0[2], r1[2], r2_hi[0], d.add(step8), stride);
      store_4_f32_3(r0[3], r1[3], r2_hi[1], d.add(step12), stride);
    }
  }
  full * LANE
}

#[inline(always)]
pub(super) unsafe fn merge_f32_triple_impl<S: Simd>(
  s: S,
  ptr_li: [[*const u8; 4]; 3],
  n: usize,
  dst: *mut u8,
  stride: usize,
) -> usize {
  // SAFETY: caller ensures `n` readable bytes at every plane.
  unsafe {
    merge_f32_triple_core(s, ptr_li, n, dst, stride, |_, o| {
      (
        [
          u8x16::from_slice(s, from_raw_parts(ptr_li[0][3].add(o), LANE)),
          u8x16::from_slice(s, from_raw_parts(ptr_li[1][3].add(o), LANE)),
        ],
        load8_u8x16(s, ptr_li[2][3].add(o)),
        load8_u8x16(s, ptr_li[2][3].add(o + HALF)),
      )
    })
  }
}

#[inline(always)]
pub(super) unsafe fn merge_f32_bit4_triple_impl<S: Simd>(
  s: S,
  ptr_li: [[*const u8; 3]; 3],
  p3: [Bit4Plane; 3],
  n: usize,
  dst: *mut u8,
  stride: usize,
) -> usize {
  let base_0 = u8x16::splat(s, p3[0].base);
  let base_1 = u8x16::splat(s, p3[1].base);
  let base_2 = u8x16::splat(s, p3[2].base);
  let byte0_0 = p3[0].idx >> 1;
  let byte0_1 = p3[1].idx >> 1;
  let byte0_2 = p3[2].idx >> 1;
  // SAFETY: caller ensures readable planes and nibbles.
  unsafe {
    merge_f32_triple_core(s, ptr_li, n, dst, stride, |i, _| {
      (
        [
          load8_bit4_16(s, p3[0].ptr.add(byte0_0 + i * HALF), base_0),
          load8_bit4_16(s, p3[1].ptr.add(byte0_1 + i * HALF), base_1),
        ],
        load4_bit4_8(s, p3[2].ptr.add(byte0_2 + i * HALF), base_2),
        load4_bit4_8(s, p3[2].ptr.add(byte0_2 + i * HALF + 4), base_2),
      )
    })
  }
}

#[inline(always)]
unsafe fn merge_f32_quad_core<S: Simd, const N: usize>(
  s: S,
  ptr_li: [[*const u8; N]; 4],
  out: QuadDst,
  mut load_p3_16: impl FnMut(usize, usize) -> [u8x16<S>; 4],
  load_p3_8: impl FnOnce(usize) -> [u8x16<S>; 4],
) -> usize {
  let QuadDst {
    raw3_step,
    n,
    dst: mut d,
    stride,
  } = out;
  let full16 = n / LANE;
  let s4 = 4 * stride;
  if let Some(step) = raw3_step {
    let step2 = step.wrapping_mul(2);
    let (b0, b1, b2, b3) = (ptr_li[0][0], ptr_li[1][0], ptr_li[2][0], ptr_li[3][0]);
    for i in 0..full16 {
      let o = i * LANE;
      let [p3_0, p3_1, p3_2, p3_3] = load_p3_16(i, o);
      // SAFETY: caller ensures `n` readable bytes at every plane and `dst` slots.
      unsafe {
        let r0 = load_and_merge_f32_16_step_y(s, b0.add(o), step, step2, p3_0);
        let r1 = load_and_merge_f32_16_step_y(s, b1.add(o), step, step2, p3_1);
        let r2 = load_and_merge_f32_16_step_y(s, b2.add(o), step, step2, p3_2);
        let r3 = load_and_merge_f32_16_step_y(s, b3.add(o), step, step2, p3_3);
        store_8_f32_4_y([r0[0], r1[0], r2[0], r3[0]], &mut d, stride, s4);
        store_8_f32_4_y([r0[1], r1[1], r2[1], r3[1]], &mut d, stride, s4);
      }
    }
  } else {
    for i in 0..full16 {
      let o = i * LANE;
      let [p3_0, p3_1, p3_2, p3_3] = load_p3_16(i, o);
      // SAFETY: caller ensures `n` readable bytes at every plane and `dst` slots.
      unsafe {
        let r0 = load_and_merge_f32_16_y(s, head3(ptr_li[0]), o, p3_0);
        let r1 = load_and_merge_f32_16_y(s, head3(ptr_li[1]), o, p3_1);
        let r2 = load_and_merge_f32_16_y(s, head3(ptr_li[2]), o, p3_2);
        let r3 = load_and_merge_f32_16_y(s, head3(ptr_li[3]), o, p3_3);
        store_8_f32_4_y([r0[0], r1[0], r2[0], r3[0]], &mut d, stride, s4);
        store_8_f32_4_y([r0[1], r1[1], r2[1], r3[1]], &mut d, stride, s4);
      }
    }
  }
  let mut done = full16 * LANE;
  if n - done >= HALF {
    let [p3_0, p3_1, p3_2, p3_3] = load_p3_8(done);
    // SAFETY: caller ensures `done + HALF <= n` readable bytes at every plane and `dst` slots.
    unsafe {
      let r0 = load_and_merge_f32_8(s, head3(ptr_li[0]), done, p3_0);
      let r1 = load_and_merge_f32_8(s, head3(ptr_li[1]), done, p3_1);
      let r2 = load_and_merge_f32_8(s, head3(ptr_li[2]), done, p3_2);
      let r3 = load_and_merge_f32_8(s, head3(ptr_li[3]), done, p3_3);
      store_4_f32_4(r0[0], r1[0], r2[0], r3[0], d, stride);
      store_4_f32_4(r0[1], r1[1], r2[1], r3[1], d.add(s4), stride);
    }
    done += HALF;
  }
  done
}

#[inline(always)]
pub(super) unsafe fn merge_f32_quad_impl<S: Simd>(
  s: S,
  ptr_li: [[*const u8; 4]; 4],
  raw3_step: Option<usize>,
  n: usize,
  dst: *mut u8,
  stride: usize,
) -> usize {
  let (q0, q1, q2, q3) = (ptr_li[0][3], ptr_li[1][3], ptr_li[2][3], ptr_li[3][3]);
  // SAFETY: caller ensures `n` readable bytes at every plane.
  unsafe {
    merge_f32_quad_core(
      s,
      ptr_li,
      QuadDst {
        raw3_step,
        n,
        dst,
        stride,
      },
      |_, o| {
        [
          u8x16::from_slice(s, from_raw_parts(q0.add(o), LANE)),
          u8x16::from_slice(s, from_raw_parts(q1.add(o), LANE)),
          u8x16::from_slice(s, from_raw_parts(q2.add(o), LANE)),
          u8x16::from_slice(s, from_raw_parts(q3.add(o), LANE)),
        ]
      },
      |done| {
        [
          load8_u8x16(s, q0.add(done)),
          load8_u8x16(s, q1.add(done)),
          load8_u8x16(s, q2.add(done)),
          load8_u8x16(s, q3.add(done)),
        ]
      },
    )
  }
}

#[inline(always)]
pub(super) unsafe fn merge_f32_bit4_quad_impl<S: Simd>(
  s: S,
  ptr_li: [[*const u8; 3]; 4],
  p3: [Bit4Plane; 4],
  out: QuadDst,
) -> usize {
  let base_0 = u8x16::splat(s, p3[0].base);
  let base_1 = u8x16::splat(s, p3[1].base);
  let base_2 = u8x16::splat(s, p3[2].base);
  let base_3 = u8x16::splat(s, p3[3].base);
  let byte0_0 = p3[0].idx >> 1;
  let byte0_1 = p3[1].idx >> 1;
  let byte0_2 = p3[2].idx >> 1;
  let byte0_3 = p3[3].idx >> 1;
  // SAFETY: caller ensures readable planes and nibbles.
  unsafe {
    merge_f32_quad_core(
      s,
      ptr_li,
      out,
      |i, _| {
        let p_off = i * HALF;
        [
          load8_bit4_16(s, p3[0].ptr.add(byte0_0 + p_off), base_0),
          load8_bit4_16(s, p3[1].ptr.add(byte0_1 + p_off), base_1),
          load8_bit4_16(s, p3[2].ptr.add(byte0_2 + p_off), base_2),
          load8_bit4_16(s, p3[3].ptr.add(byte0_3 + p_off), base_3),
        ]
      },
      |done| {
        let p_off = done >> 1;
        [
          load4_bit4_8(s, p3[0].ptr.add(byte0_0 + p_off), base_0),
          load4_bit4_8(s, p3[1].ptr.add(byte0_1 + p_off), base_1),
          load4_bit4_8(s, p3[2].ptr.add(byte0_2 + p_off), base_2),
          load4_bit4_8(s, p3[3].ptr.add(byte0_3 + p_off), base_3),
        ]
      },
    )
  }
}

/// Transposes 16 values (`b`, `16 * SIZE` bytes) into `dst_li` planes at offset `o`.
///
/// # Safety
/// Every pointer in `ptr_li[..w]` must be writable at `o..o + LANE`.
#[inline(always)]
pub(super) fn is_contig_f32<const K: usize>(off_li: [usize; K]) -> bool {
  (2..=4).contains(&K) && (1..K).all(|k| off_li[k] == off_li[0] + 4 * k)
}

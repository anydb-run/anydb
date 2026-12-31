//! SIMD integer plane split, delta merge, and f64 byte-plane merge kernels.

use std::{array::from_fn, mem::MaybeUninit, ptr::null_mut};

use fearless_simd::{Bytes, Simd, SimdBase, SimdInterleaved, u8x16, u16x8, u32x4, u64x2};

use super::{LANE, as_raw, store_byte16};
use crate::num::UInt;

unsafe fn split16<S: Simd>(s: S, size: usize, b: &[u8], o: usize, w: usize, ptr_li: &[*mut u8; 8]) {
  let put = |k: usize, v: u8x16<S>| {
    if k < w {
      // SAFETY: caller ensures `ptr_li[k].add(o..o + LANE)` is writable.
      unsafe { store_byte16(v, ptr_li[k], o) };
    }
  };
  match size {
    2 => {
      let a = u8x16::from_slice(s, &b[..LANE]);
      let c = u8x16::from_slice(s, &b[LANE..2 * LANE]);
      put(0, a.unzip_low(c));
      put(1, a.unzip_high(c));
    }
    4 => {
      for (k, v) in u8x16::load_four_interleaved(s, &b[..4 * LANE])
        .into_iter()
        .enumerate()
      {
        put(k, v);
      }
    }
    _ => {
      // a[k] / c[k] alternate byte k and byte k + 4 of consecutive values.
      let a = u8x16::load_four_interleaved(s, &b[..4 * LANE]);
      let c = u8x16::load_four_interleaved(s, &b[4 * LANE..8 * LANE]);
      for k in 0..4 {
        put(k, a[k].unzip_low(c[k]));
      }
      if w > 4 {
        for k in 0..4 {
          put(k + 4, a[k].unzip_high(c[k]));
        }
      }
    }
  }
}

#[inline(always)]
fn unpack_u32x4<S: Simd>(s: S, plane_li: &[&[u8]], o: usize) -> [u32x4<S>; 4] {
  let z = u8x16::splat(s, 0);
  let p0 = u8x16::from_slice(s, &plane_li[0][o..o + LANE]);
  let p1 = plane_li
    .get(1)
    .map_or(z, |p| u8x16::from_slice(s, &p[o..o + LANE]));
  let a0: u16x8<S> = p0.zip_low(p1).bitcast();
  let a1: u16x8<S> = p0.zip_high(p1).bitcast();
  if plane_li.len() <= 2 {
    let z16 = u16x8::splat(s, 0);
    [
      a0.zip_low(z16).bitcast(),
      a0.zip_high(z16).bitcast(),
      a1.zip_low(z16).bitcast(),
      a1.zip_high(z16).bitcast(),
    ]
  } else {
    let p2 = u8x16::from_slice(s, &plane_li[2][o..o + LANE]);
    let p3 = plane_li
      .get(3)
      .map_or(z, |p| u8x16::from_slice(s, &p[o..o + LANE]));
    let b0: u16x8<S> = p2.zip_low(p3).bitcast();
    let b1: u16x8<S> = p2.zip_high(p3).bitcast();
    [
      a0.zip_low(b0).bitcast(),
      a0.zip_high(b0).bitcast(),
      a1.zip_low(b1).bitcast(),
      a1.zip_high(b1).bitcast(),
    ]
  }
}

#[inline(always)]
pub(super) fn merge_add_impl<S: Simd, U: UInt>(
  s: S,
  plane_li: &[&[u8]],
  n: usize,
  base: U,
  dst: &mut [MaybeUninit<U>],
) -> usize {
  let full = n / LANE;
  let dst_ptr = dst.as_mut_ptr().cast::<u8>();
  match U::SIZE {
    2 => {
      let z = u8x16::splat(s, 0);
      let bv = u16x8::splat(s, u16::from(base.byte(0)) | (u16::from(base.byte(1)) << 8));
      let has_hi = plane_li.len() > 1;
      for i in 0..full {
        let o = i * LANE;
        let p0 = u8x16::from_slice(s, &plane_li[0][o..o + LANE]);
        let p1 = if has_hi {
          u8x16::from_slice(s, &plane_li[1][o..o + LANE])
        } else {
          z
        };
        let lo = p0.zip_low(p1).bitcast::<u16x8<S>>() + bv;
        let hi = p0.zip_high(p1).bitcast::<u16x8<S>>() + bv;
        // SAFETY: `dst` holds `n >= (i + 1) * LANE` `u16` slots (`32` bytes per `LANE`).
        unsafe {
          store_byte16(lo.to_bytes(), dst_ptr, o * 2);
          store_byte16(hi.to_bytes(), dst_ptr, o * 2 + LANE);
        }
      }
    }
    4 => {
      let bv = u32x4::splat(
        s,
        u32::from_le_bytes([base.byte(0), base.byte(1), base.byte(2), base.byte(3)]),
      );
      for i in 0..full {
        let o = i * LANE;
        let v = unpack_u32x4(s, plane_li, o);
        for (j, w) in v.into_iter().enumerate() {
          // SAFETY: `dst` holds `n >= (i + 1) * LANE` `u32` slots (`64` bytes per `LANE`).
          unsafe { store_byte16((w + bv).to_bytes(), dst_ptr, o * 4 + j * LANE) };
        }
      }
    }
    8 => {
      let bv = u64x2::splat(s, u64::from_le_bytes(from_fn(|k| base.byte(k))));
      let has_hi = plane_li.len() > 4;
      let z32 = u32x4::splat(s, 0);
      for i in 0..full {
        let o = i * LANE;
        let lo = unpack_u32x4(s, &plane_li[..plane_li.len().min(4)], o);
        let hi = if has_hi {
          unpack_u32x4(s, &plane_li[4..], o)
        } else {
          [z32; 4]
        };
        for (j, (vl, vh)) in lo.into_iter().zip(hi).enumerate() {
          let a = vl.zip_low(vh).bitcast::<u64x2<S>>() + bv;
          let b = vl.zip_high(vh).bitcast::<u64x2<S>>() + bv;
          // SAFETY: `dst` holds `n >= (i + 1) * LANE` `u64` slots (`128` bytes per `LANE`).
          unsafe {
            store_byte16(a.to_bytes(), dst_ptr, o * 8 + j * 32);
            store_byte16(b.to_bytes(), dst_ptr, o * 8 + j * 32 + LANE);
          }
        }
      }
    }
    _ => return 0,
  }
  full * LANE
}

#[inline(always)]
pub(super) fn merge_f64_rotr1_impl<S: Simd>(
  s: S,
  plane_li: &[&[u8]],
  n: usize,
  dst: &mut [MaybeUninit<u64>],
) -> usize {
  let full = n / LANE;
  let dst_ptr = dst.as_mut_ptr().cast::<u8>();
  for i in 0..full {
    let o = i * LANE;
    let lo = unpack_u32x4(s, &plane_li[..4], o);
    let hi = unpack_u32x4(s, &plane_li[4..8], o);
    for (j, (vl, vh)) in lo.into_iter().zip(hi).enumerate() {
      let a: u64x2<S> = vl.zip_low(vh).bitcast();
      let b: u64x2<S> = vl.zip_high(vh).bitcast();
      let ra = (a >> 1) | (a << 63);
      let rb = (b >> 1) | (b << 63);
      // SAFETY: `dst` holds `n >= (i + 1) * LANE` `u64` slots.
      unsafe {
        store_byte16(ra.to_bytes(), dst_ptr, o * 8 + j * 32);
        store_byte16(rb.to_bytes(), dst_ptr, o * 8 + j * 32 + LANE);
      }
    }
  }
  full * LANE
}

#[inline(always)]
pub(super) fn split_plane_impl<S: Simd, U: UInt>(
  s: S,
  src: &[U],
  f: &impl Fn(U) -> U,
  dst_li: &mut [&mut [MaybeUninit<u8>]],
) -> usize {
  let (chunk_li, _) = src.as_chunks::<LANE>();
  let done = chunk_li.len() * LANE;
  let w = dst_li.len();
  if w > 8 || dst_li.iter().any(|d| d.len() < done) {
    return 0;
  }
  let mut ptr_li = [null_mut::<u8>(); 8];
  for (p, d) in ptr_li[..w].iter_mut().zip(dst_li.iter_mut()) {
    *p = d.as_mut_ptr().cast::<u8>();
  }
  if U::SIZE == 8 && w <= 4 {
    for (i, c) in chunk_li.iter().enumerate() {
      let t = c.map(|v| f(v).low_u32());
      // SAFETY: `dst_li[k].len() >= done` ensures `o..o + LANE` is writable for `k < w`.
      unsafe { split16(s, 4, as_raw(&t), i * LANE, w, &ptr_li) };
    }
  } else {
    for (i, c) in chunk_li.iter().enumerate() {
      let t = c.map(f);
      // SAFETY: `dst_li[k].len() >= done` ensures `o..o + LANE` is writable for `k < w`.
      unsafe { split16(s, U::SIZE, as_raw(&t), i * LANE, w, &ptr_li) };
    }
  }
  done
}

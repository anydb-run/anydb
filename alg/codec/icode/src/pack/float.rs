//! Float columns: `bits.rotate_left(1)` moves the sign to bit 0 so the top byte
//! holds the exponent (`f32`) or high exponent bits (`f64`), packed as byte
//! planes through [`byte`]. Dense `f32` columns decode straight from unpacked
//! planes (or fuse 4-bit exponent expansion) into the caller's target memory
//! without intermediate `f32` allocation.

use std::{
  array::from_fn,
  marker::PhantomData,
  mem::{MaybeUninit, transmute_copy},
  ptr,
  slice::{from_raw_parts, from_raw_parts_mut},
};

use super::{
  byte::{self, SMALL},
  int,
};
use crate::{
  Error, Result,
  coder::{Decoder, Encoder, In, Out},
  fast::{Col, ColView, FastVec},
  num::UInt,
  simd::{self, Bit4Plane, F32GroupOut},
};

pub trait Float: Copy + Send + Sync + 'static {
  type U: UInt;
}

impl Float for f32 {
  type U = u32;
}

impl Float for f64 {
  type U = u64;
}

pub struct FloatEnc<F: Float> {
  vec: FastVec<F>,
  plane: Vec<u8>,
}

impl<F: Float> Default for FloatEnc<F> {
  fn default() -> Self {
    Self {
      vec: FastVec::default(),
      plane: Vec::new(),
    }
  }
}

#[inline(always)]
fn as_u<F: Float>(s: &[F]) -> &[F::U] {
  // SAFETY: floats and their bit integers share size and alignment.
  unsafe { from_raw_parts(s.as_ptr().cast(), s.len()) }
}

fn pack_f64(src: &[u64], plane_buf: &mut Vec<u8>, out: &mut Out) {
  let n = src.len();
  let sparse = n < 64
    || src[..16].iter().all(|&v| {
      let r = v.rotate_left(1);
      (r as u8 | (r >> 8) as u8 | (r >> 16) as u8) == 0
    });
  if sparse {
    pack_plane(src, 8, plane_buf, out);
  } else {
    let head6: [u8; byte::PROBE] = from_fn(|i| (src[i].rotate_left(1) >> 48) as u8);
    let raw_n = if byte::is_raw_head(&head6) { 7 } else { 6 };
    byte::split_pack_plane(
      src,
      8,
      raw_n,
      UInt::rotl1,
      byte::PlaneOut {
        plane: plane_buf,
        out: &mut out.buf,
        esc: &mut out.esc,
      },
    );
  }
}

fn pack_plane<U: UInt>(src: &[U], w: usize, plane_buf: &mut Vec<u8>, out: &mut Out) {
  byte::split_pack_plane(
    src,
    w,
    0,
    UInt::rotl1,
    byte::PlaneOut {
      plane: plane_buf,
      out: &mut out.buf,
      esc: &mut out.esc,
    },
  );
}

impl<F: Float> Encoder<F> for FloatEnc<F> {
  const HAS_PRIM: bool = true;

  #[inline(always)]
  fn reserve(&mut self, n: usize) {
    self.vec.reserve(n);
  }

  #[inline(always)]
  fn encode(&mut self, v: &F) {
    // SAFETY: caller reserved capacity.
    unsafe { self.vec.push(*v) };
  }

  #[inline(always)]
  fn encode_iter<'v>(&mut self, it: impl Iterator<Item = &'v F> + Clone)
  where
    F: 'v,
  {
    // SAFETY: caller reserved capacity.
    unsafe { self.vec.extend_iter(it) };
  }

  fn collect(&mut self, out: &mut Out) {
    let src = as_u(self.vec.as_slice());
    let n = src.len();
    if n < SMALL {
      simd::put_le(src, &mut out.buf);
    } else if F::U::SIZE == 4 {
      // SAFETY: `F::U::SIZE == 4` ensures `u32` layout.
      let src_u32 = unsafe { from_raw_parts(src.as_ptr().cast::<u32>(), n) };
      let sparse = src_u32[..n.min(16)].iter().all(|&v| {
        let r = v.rotate_left(1);
        (r as u8 | (r >> 8) as u8) == 0
      });
      if sparse {
        self.plane.clear();
        self.plane.reserve(4 * n);
        let spare = &mut self.plane.spare_capacity_mut()[..4 * n];
        let (p0, rest) = spare.split_at_mut(n);
        let (p1, rest) = rest.split_at_mut(n);
        let (p2, p3) = rest.split_at_mut(n);
        simd::split_f32_plane(src_u32, p0, p1, p2, p3);
        // SAFETY: `split_f32_plane` initialized all `4 * n` bytes.
        unsafe { self.plane.set_len(4 * n) };
        for p in self.plane.chunks_exact(n) {
          byte::pack(p, &mut out.buf, &mut out.esc);
        }
      } else {
        let start = out.buf.len();
        let raw_len = 3 * (1 + n);
        out.buf.reserve(raw_len);
        self.plane.clear();
        self.plane.reserve(n);
        let spare = &mut out.buf.spare_capacity_mut()[..raw_len];
        let (h0_p0, rest) = spare.split_at_mut(1 + n);
        let (h1_p1, h2_p2) = rest.split_at_mut(1 + n);
        h0_p0[0].write(byte::RAW);
        h1_p1[0].write(byte::RAW);
        h2_p2[0].write(byte::RAW);
        let p3 = &mut self.plane.spare_capacity_mut()[..n];
        simd::split_f32_plane(
          src_u32,
          &mut h0_p0[1..],
          &mut h1_p1[1..],
          &mut h2_p2[1..],
          p3,
        );
        // SAFETY: `split_f32_plane` initialized all 3 raw planes in `out.buf` plus `p3` in `self.plane`.
        unsafe {
          out.buf.set_len(start + raw_len);
          self.plane.set_len(n);
        }
        byte::pack(&self.plane, &mut out.buf, &mut out.esc);
      }
    } else {
      // SAFETY: `F::U::SIZE == 8` ensures `u64` layout.
      let src_u64 = unsafe { from_raw_parts(src.as_ptr().cast::<u64>(), n) };
      pack_f64(src_u64, &mut self.plane, out);
    }
    self.vec.clear();
  }

  #[inline(always)]
  fn prim(&mut self) -> Option<&mut FastVec<F>> {
    Some(&mut self.vec)
  }
}

#[derive(Default, Clone, Copy, PartialEq, Eq)]
enum FloatMode {
  #[default]
  Col,
  Bit4,
  Raw4,
}

pub struct FloatDec<'a, F: Float> {
  mode: FloatMode,
  p: [*const u8; 4],
  raw3_step: usize,
  p3_base: u8,
  p3_idx: usize,
  patch_li: Vec<(u32, u8)>,
  patch_cur: usize,
  patch_next: usize,
  col: Col<'a, F::U>,
  plane_li: Vec<Vec<u8>>,
  _f: PhantomData<F>,
}

// SAFETY: pointers only read immutable input borrowed for `'a` or owned `col` / `plane_li`.
unsafe impl<F: Float> Send for FloatDec<'_, F> {}
// SAFETY: see above.
unsafe impl<F: Float> Sync for FloatDec<'_, F> {}

impl<F: Float> Default for FloatDec<'_, F> {
  fn default() -> Self {
    Self {
      mode: FloatMode::Col,
      p: [ptr::null(); 4],
      raw3_step: 0,
      p3_base: 0,
      p3_idx: 0,
      patch_li: Vec::new(),
      patch_cur: 0,
      patch_next: usize::MAX,
      col: Col::default(),
      plane_li: Vec::new(),
      _f: PhantomData,
    }
  }
}

impl<'a, F: Float> FloatDec<'a, F> {
  #[inline(always)]
  fn refresh_patch_next(&mut self) {
    self.patch_next = self
      .patch_li
      .get(self.patch_cur)
      .map_or(usize::MAX, |&(pos, _)| pos as usize);
  }

  fn unpack_plane(&mut self, inp: &mut In<'a>, n: usize) -> Result<()> {
    let view = byte::unpack_plane::<8>(inp, n, &mut self.plane_li, 8)?;
    inp.charge_alloc::<F::U>(n)?;
    let v = self.col.owned();
    v.reserve(n);
    // SAFETY: `unpack_plane` only runs for `f64` (`F::U::SIZE == 8`), sharing `MaybeUninit<u64>` layout.
    let dst = unsafe {
      from_raw_parts_mut(
        v.spare_capacity_mut()
          .as_mut_ptr()
          .cast::<MaybeUninit<u64>>(),
        n,
      )
    };
    simd::merge_f64_rotr1(&view[..8], n, dst);
    // SAFETY: `n` values were initialized above.
    unsafe { v.set_len(n) };
    self.col.seal();
    Ok(())
  }

  #[cold]
  #[inline(never)]
  unsafe fn apply_patch(&mut self, start: usize, end: usize, out: *mut u8, stride: usize) {
    while self.patch_cur < self.patch_li.len() {
      let (pos, b3) = self.patch_li[self.patch_cur];
      let pos = pos as usize;
      if pos >= end {
        break;
      }
      self.patch_cur += 1;
      let rel = pos - start;
      // SAFETY: `pos` stays within `[start..end)` of populated planes and caller's strided `out`.
      unsafe {
        let b0 = *self.p[0].add(rel);
        let b1 = *self.p[1].add(rel);
        let b2 = *self.p[2].add(rel);
        let bit = u32::from_le_bytes([b0, b1, b2, b3]).rotate_right(1);
        out
          .byte_add(rel * stride)
          .cast::<u32>()
          .write_unaligned(bit);
      }
    }
    self.refresh_patch_next();
  }

  #[inline(never)]
  unsafe fn decode_bit4_to(&mut self, out: *mut u8, stride: usize, n: usize) {
    let start = self.p3_idx;
    let end = start + n;
    let p3 = Bit4Plane {
      ptr: self.p[3],
      base: self.p3_base,
      idx: start,
    };
    // SAFETY: planes and caller's strided buffer cover `n` items.
    unsafe {
      simd::merge_f32_bit4_strided([self.p[0], self.p[1], self.p[2]], p3, n, out, stride);
      if self.patch_next < end {
        self.apply_patch(start, end, out, stride);
      }
      self.p[0] = self.p[0].add(n);
      self.p[1] = self.p[1].add(n);
      self.p[2] = self.p[2].add(n);
    }
    self.p3_idx = end;
  }

  #[inline(never)]
  unsafe fn decode_raw4_to(&mut self, out: *mut u8, stride: usize, n: usize) {
    // SAFETY: all 4 planes and caller's strided buffer cover `n` items.
    unsafe {
      simd::merge_f32_strided(self.p, n, out, stride);
      for q in &mut self.p {
        *q = q.add(n);
      }
    }
  }
}

impl<'a> FloatDec<'a, f32> {
  #[inline(always)]
  unsafe fn decode_bytes_to(&mut self, out: *mut u8, stride: usize, n: usize) {
    match self.mode {
      // SAFETY: caller guarantees `n` writable slots at `stride`.
      FloatMode::Bit4 => unsafe { self.decode_bit4_to(out, stride, n) },
      // SAFETY: caller guarantees `n` writable slots at `stride`.
      FloatMode::Raw4 => unsafe { self.decode_raw4_to(out, stride, n) },
      FloatMode::Col => {
        for i in 0..n {
          // SAFETY: `n` items remain in `self.col`; caller guarantees writable slots at `stride`.
          unsafe {
            let bit = self.col.next();
            out.add(i * stride).cast::<u32>().write_unaligned(bit);
          }
        }
      }
    }
  }

  #[inline(always)]
  fn shared_raw3_step<const K: usize>(dec_li: &[&mut Self; K]) -> Option<usize> {
    let step0 = dec_li[0].raw3_step;
    (step0 != 0 && dec_li.iter().all(|d| d.raw3_step == step0)).then_some(step0)
  }

  /// Fuses `K` `f32` fields per struct/tuple slot into one strided decode pass.
  ///
  /// # Safety
  /// Each field slot `dst.add(off_li[k])` must be writable across `n` steps of `stride`,
  /// and every decoder must have at least `n` items remaining.
  #[inline(always)]
  pub unsafe fn decode_group<const K: usize>(
    dec_li: [&mut Self; K],
    out: *mut u8,
    off_li: [usize; K],
    stride: usize,
    n: usize,
  ) {
    if dec_li.iter().all(|d| d.mode == FloatMode::Bit4) {
      let raw3_step = Self::shared_raw3_step(&dec_li);
      let mut ptr_li = [[ptr::null(); 3]; K];
      let mut p3 = [Bit4Plane {
        ptr: ptr::null(),
        base: 0,
        idx: 0,
      }; K];
      for k in 0..K {
        let d = &dec_li[k];
        ptr_li[k] = [d.p[0], d.p[1], d.p[2]];
        p3[k] = Bit4Plane {
          ptr: d.p[3],
          base: d.p3_base,
          idx: d.p3_idx,
        };
      }
      // SAFETY: all decoders are `Bit4` with `n` remaining items; caller upholds target bounds.
      unsafe {
        simd::merge_f32_bit4_group::<K>(
          ptr_li,
          p3,
          raw3_step,
          n,
          F32GroupOut {
            dst: out,
            off_li,
            stride,
          },
        );
        for (k, d) in dec_li.into_iter().enumerate() {
          let start = d.p3_idx;
          let end = start + n;
          if d.patch_next < end {
            d.apply_patch(start, end, out.add(off_li[k]), stride);
          }
          d.p[0] = d.p[0].add(n);
          d.p[1] = d.p[1].add(n);
          d.p[2] = d.p[2].add(n);
          d.p3_idx = end;
        }
      }
    } else if dec_li.iter().all(|d| d.mode == FloatMode::Raw4) {
      let raw3_step = Self::shared_raw3_step(&dec_li);
      let mut ptr_li = [[ptr::null(); 4]; K];
      for k in 0..K {
        ptr_li[k] = dec_li[k].p;
      }
      // SAFETY: all decoders are `Raw4` with `n` remaining items; caller upholds target bounds.
      unsafe {
        simd::merge_f32_group::<K>(ptr_li, raw3_step, n, out, off_li, stride);
        for d in dec_li {
          for q in &mut d.p {
            *q = q.add(n);
          }
        }
      }
    } else {
      for k in 0..K {
        // SAFETY: fallback decodes each column individually; caller upholds target bounds.
        unsafe { dec_li[k].decode_bytes_to(out.add(off_li[k]), stride, n) };
      }
    }
  }

  /// Decodes a flat sequence of `f32` leaf columns in 4-wide quad groups.
  ///
  /// # Safety
  /// `dec_li` and `off_li` must share length; every pointer must point to a distinct initialized
  /// decoder with `n` items left, and every `out.byte_add(i * stride + off_li[k])` must be writable.
  #[inline(always)]
  pub unsafe fn decode_flat(
    dec_li: &[*mut Self],
    off_li: &[usize],
    out: *mut u8,
    stride: usize,
    n: usize,
  ) {
    let mut i = 0usize;
    let len = dec_li.len();
    while i + 4 <= len {
      // SAFETY: caller guarantees distinct leaf pointers and valid target slots.
      unsafe {
        Self::decode_group::<4>(
          [
            &mut *dec_li[i],
            &mut *dec_li[i + 1],
            &mut *dec_li[i + 2],
            &mut *dec_li[i + 3],
          ],
          out,
          [off_li[i], off_li[i + 1], off_li[i + 2], off_li[i + 3]],
          stride,
          n,
        );
      }
      i += 4;
    }
    match len - i {
      3 => {
        // SAFETY: 3 remaining columns; caller upholds bounds.
        unsafe {
          Self::decode_group::<3>(
            [&mut *dec_li[i], &mut *dec_li[i + 1], &mut *dec_li[i + 2]],
            out,
            [off_li[i], off_li[i + 1], off_li[i + 2]],
            stride,
            n,
          );
        }
      }
      2 => {
        // SAFETY: 2 remaining columns; caller upholds bounds.
        unsafe {
          Self::decode_group::<2>(
            [&mut *dec_li[i], &mut *dec_li[i + 1]],
            out,
            [off_li[i], off_li[i + 1]],
            stride,
            n,
          );
        }
      }
      1 => {
        // SAFETY: 1 remaining column; caller upholds bounds.
        unsafe {
          (&mut *dec_li[i]).decode_bytes_to(out.add(off_li[i]), stride, n);
        }
      }
      _ => {}
    }
  }
}

impl<'a, F: Float> Decoder<'a, F> for FloatDec<'a, F> {
  const HAS_PRIM: bool = F::U::SIZE != 4;
  const HAS_F32: bool = F::U::SIZE == 4;
  const F32_N: usize = if F::U::SIZE == 4 { 1 } else { 0 };
  const BATCH_DECODE: bool = F::U::SIZE == 4;

  fn populate(&mut self, inp: &mut In<'a>, n: usize) -> Result<()> {
    self.mode = FloatMode::Col;
    self.raw3_step = 0;
    self.patch_li.clear();
    self.patch_cur = 0;
    self.patch_next = usize::MAX;
    if n < SMALL {
      return int::unpack_raw(inp, n, &mut self.col);
    }
    if F::U::SIZE == 4 {
      self.plane_li.resize_with(4, Vec::new);
      let mut bor: [Option<&'a [u8]>; 4] = [None; 4];
      let step = n + 1;
      let raw3 = if let Some(raw3_len) = step.checked_mul(3)
        && let Some(b) = inp.buf.get(..raw3_len)
        && b[0] == byte::RAW
        && b[step] == byte::RAW
        && b[2 * step] == byte::RAW
      {
        self.raw3_step = step;
        Some(inp.take(raw3_len)?)
      } else {
        for k in 0..3 {
          bor[k] = byte::unpack(inp, n, &mut self.plane_li[k])?.0;
        }
        None
      };
      if let Some(all) = raw3 {
        let base = all.as_ptr();
        for (k, q) in self.p[..3].iter_mut().enumerate() {
          // SAFETY: `all` has length `3 * (n + 1)` covering `[1 + k * step..1 + k * step + n]`.
          *q = unsafe { base.add(1 + k * step) };
        }
      } else {
        for k in 0..3 {
          self.p[k] = bor[k].unwrap_or(&self.plane_li[k]).as_ptr();
        }
      }
      if inp.buf.first() == Some(&byte::BIT4) {
        let _ = inp.byte()?;
        let (base, packed) = byte::delta_read::<4>(inp, n)?;
        self.p3_base = base;
        self.p[3] = packed.as_ptr();
        self.p3_idx = 0;
        self.mode = FloatMode::Bit4;
      } else if inp.buf.first() == Some(&byte::PFOR) {
        let _ = inp.byte()?;
        let (base, packed, esc_li) = byte::pfor_read(inp, n)?;
        let esc_n = esc_li.len();
        if n <= u32::MAX as usize && (esc_n <= 256 || esc_n.saturating_mul(32) <= n) {
          inp.charge_alloc::<(u32, u8)>(esc_n)?;
          simd::scan_pfor_esc(packed, n, esc_li, &mut self.patch_li)?;
          self.refresh_patch_next();
          self.p[3] = packed.as_ptr();
          self.p3_base = base;
          self.p3_idx = 0;
          self.mode = FloatMode::Bit4;
        } else {
          inp.charge_bytes(n)?;
          let dst = &mut self.plane_li[3];
          dst.clear();
          dst.reserve(n);
          let spare = &mut dst.spare_capacity_mut()[..n];
          let k = simd::unpfor_nibble(packed, base, n, spare, esc_li)?;
          if k != esc_n {
            return Err(Error::Packing);
          }
          // SAFETY: `unpfor_nibble` initialized `n` bytes.
          unsafe { dst.set_len(n) };
          self.p[3] = self.plane_li[3].as_ptr();
          self.mode = FloatMode::Raw4;
        }
      } else {
        bor[3] = byte::unpack(inp, n, &mut self.plane_li[3])?.0;
        self.p[3] = bor[3].unwrap_or(&self.plane_li[3]).as_ptr();
        self.mode = FloatMode::Raw4;
      }
      Ok(())
    } else {
      self.unpack_plane(inp, n)
    }
  }

  #[inline(always)]
  fn decode(&mut self) -> F {
    if F::U::SIZE != 4 {
      // SAFETY: bounded by populate; bit integers and floats share layout.
      return unsafe { transmute_copy(&self.col.next()) };
    }
    match self.mode {
      FloatMode::Bit4 => {
        // SAFETY: `p[0..3]` have remaining bytes and `p3_idx < n`.
        unsafe {
          let idx = self.p3_idx;
          self.p3_idx = idx + 1;
          let b3 = if self.patch_next == idx {
            let e = self.patch_li[self.patch_cur].1;
            self.patch_cur += 1;
            self.refresh_patch_next();
            e
          } else {
            let nib = (*self.p[3].add(idx >> 1) >> ((idx & 1) << 2)) & 15;
            self.p3_base.wrapping_add(nib)
          };
          let b0 = *self.p[0];
          let b1 = *self.p[1];
          let b2 = *self.p[2];
          self.p[0] = self.p[0].add(1);
          self.p[1] = self.p[1].add(1);
          self.p[2] = self.p[2].add(1);
          let bit = u32::from_le_bytes([b0, b1, b2, b3]).rotate_right(1);
          transmute_copy(&bit)
        }
      }
      FloatMode::Raw4 => {
        // SAFETY: `p[0..4]` each have remaining bytes.
        unsafe {
          let b0 = *self.p[0];
          let b1 = *self.p[1];
          let b2 = *self.p[2];
          let b3 = *self.p[3];
          for q in &mut self.p {
            *q = q.add(1);
          }
          let bit = u32::from_le_bytes([b0, b1, b2, b3]).rotate_right(1);
          transmute_copy(&bit)
        }
      }
      FloatMode::Col => {
        // SAFETY: bounded by populate; bit integers and floats share layout.
        unsafe { transmute_copy(&self.col.next()) }
      }
    }
  }

  #[inline(always)]
  unsafe fn decode_to(&mut self, out: *mut F, stride: usize, n: usize) {
    if F::U::SIZE != 4 {
      // SAFETY: `F` and `F::U` share layout; caller guarantees `n` writable slots at `stride`.
      unsafe { self.col.decode_transmute_to(out, stride, n) };
      return;
    }
    match self.mode {
      // SAFETY: caller guarantees `n` writable slots at `stride`.
      FloatMode::Bit4 => unsafe { self.decode_bit4_to(out.cast::<u8>(), stride, n) },
      // SAFETY: caller guarantees `n` writable slots at `stride`.
      FloatMode::Raw4 => unsafe { self.decode_raw4_to(out.cast::<u8>(), stride, n) },
      // SAFETY: `F` and `F::U` share layout; caller guarantees `n` writable slots at `stride`.
      FloatMode::Col => unsafe { self.col.decode_transmute_to(out, stride, n) },
    }
  }

  #[inline(always)]
  fn prim(&mut self) -> Option<&mut ColView<'a, F>> {
    if F::U::SIZE != 4 || matches!(self.mode, FloatMode::Col) {
      // SAFETY: `F` and `F::U` share size and plain bit representations.
      Some(unsafe { self.col.view_as_mut::<F>() })
    } else {
      None
    }
  }

  #[inline(always)]
  fn as_f32(&mut self) -> Option<&mut FloatDec<'a, f32>> {
    if F::U::SIZE == 4 {
      // SAFETY: `F::U::SIZE == 4` holds only for `F = f32`.
      Some(unsafe { &mut *ptr::from_mut(self).cast::<FloatDec<'a, f32>>() })
    } else {
      None
    }
  }

  #[inline(always)]
  unsafe fn collect_f32(
    &mut self,
    base_off: usize,
    dec_li: &mut [*mut FloatDec<'a, f32>],
    off_li: &mut [usize],
    idx: &mut usize,
  ) {
    if F::U::SIZE == 4 {
      let i = *idx;
      dec_li[i] = ptr::from_mut(self).cast::<FloatDec<'a, f32>>();
      off_li[i] = base_off;
      *idx = i + 1;
    }
  }
}

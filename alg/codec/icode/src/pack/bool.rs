//! Bool column: bytes 0 / 1 through [`byte`] (1-bit or constant packing).

use std::slice::from_raw_parts;

use super::byte;
use crate::{
  Error, Result,
  coder::{Decoder, Encoder, In, Out},
  fast::{Col, ColView, FastVec},
  simd,
};

#[derive(Default)]
pub struct BoolEnc(FastVec<bool>);

impl BoolEnc {
  #[inline(always)]
  pub(crate) fn end_ptr(&mut self) -> *mut bool {
    self.0.end_ptr()
  }

  /// # Safety
  /// Must stay within reserved capacity.
  #[inline(always)]
  pub(crate) unsafe fn set_end_ptr(&mut self, p: *mut bool) {
    // SAFETY: caller upholds invariants.
    unsafe { self.0.set_end_ptr(p) };
  }

  #[inline(always)]
  pub(crate) fn push(&mut self, v: bool) {
    // SAFETY: caller reserved capacity.
    unsafe { self.0.push(v) };
  }
}

impl Encoder<bool> for BoolEnc {
  const HAS_PRIM: bool = true;

  #[inline(always)]
  fn reserve(&mut self, n: usize) {
    self.0.reserve(n);
  }

  #[inline(always)]
  fn encode(&mut self, v: &bool) {
    self.push(*v);
  }

  #[inline(always)]
  fn encode_iter<'v>(&mut self, it: impl Iterator<Item = &'v bool> + Clone)
  where
    bool: 'v,
  {
    // SAFETY: caller reserved capacity.
    unsafe { self.0.extend_iter(it) };
  }

  fn collect(&mut self, out: &mut Out) {
    let s = self.0.as_slice();
    // SAFETY: `bool` is one byte holding 0 or 1.
    let b = unsafe { from_raw_parts(s.as_ptr().cast::<u8>(), s.len()) };
    byte::pack_bool(b, &mut out.buf);
    self.0.clear();
  }

  #[inline(always)]
  fn prim(&mut self) -> Option<&mut FastVec<bool>> {
    Some(&mut self.0)
  }
}

#[derive(Default)]
pub struct BoolDec<'a> {
  col: Col<'a, u8>,
}

impl<'a> BoolDec<'a> {
  #[inline(always)]
  pub(crate) fn ptr(&self) -> *const u8 {
    self.col.ptr()
  }

  /// # Safety
  /// Must stay within the populated region.
  #[inline(always)]
  pub(crate) unsafe fn set_ptr(&mut self, p: *const u8) {
    // SAFETY: caller upholds bounds.
    unsafe { self.col.set_ptr(p) };
  }

  #[inline(always)]
  pub(crate) fn next(&mut self) -> bool {
    // SAFETY: bounded by populate; bytes validated to be 0 / 1.
    unsafe { self.col.next() != 0 }
  }

  /// Unpacks `n` booleans and returns the count of `true` values in one pass.
  pub(crate) fn populate_count(&mut self, inp: &mut In<'a>, n: usize) -> Result<usize> {
    byte::unpack_bool_count(inp, n, &mut self.col)
  }

  /// Decodes `n` strided values driven by each validated boolean tag.
  ///
  /// # Safety
  /// Caller must ensure `n` tags remain in `self` and `out.byte_add(i * stride)` is writable for `0..n`.
  #[inline(always)]
  pub(crate) unsafe fn decode_tagged<T>(
    &mut self,
    out: *mut T,
    stride: usize,
    n: usize,
    mut on_true: impl FnMut() -> T,
    mut on_false: impl FnMut() -> T,
  ) {
    let mut tp = self.ptr();
    for i in 0..n {
      // SAFETY: `n` validated tags remain; caller guarantees writable targets.
      unsafe {
        let v = if *tp != 0 { on_true() } else { on_false() };
        tp = tp.add(1);
        out.byte_add(i * stride).write(v);
      }
    }
    // SAFETY: advanced by `n` tags.
    unsafe { self.set_ptr(tp) };
  }
}

impl<'a> Decoder<'a, bool> for BoolDec<'a> {
  const HAS_PRIM: bool = true;

  fn populate(&mut self, inp: &mut In<'a>, n: usize) -> Result<()> {
    let (s, bound) = byte::unpack_col(inp, n, &mut self.col)?;
    if n != 0 && bound.is_none_or(|m| m > 1) && simd::minmax(s).1 > 1 {
      return Err(Error::BitPattern);
    }
    Ok(())
  }

  #[inline(always)]
  fn decode(&mut self) -> bool {
    self.next()
  }

  #[inline(always)]
  unsafe fn decode_to(&mut self, out: *mut bool, stride: usize, n: usize) {
    // SAFETY: bytes are validated 0 / 1, `bool` shares `u8` layout; caller guarantees `n` writable slots at `stride`.
    unsafe { self.col.decode_transmute_to(out, stride, n) };
  }

  #[inline(always)]
  fn prim(&mut self) -> Option<&mut ColView<'a, bool>> {
    // SAFETY: bytes are validated 0 / 1, `bool` shares `u8` size and layout.
    Some(unsafe { self.col.view_as_mut::<bool>() })
  }
}

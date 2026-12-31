//! Length column: one byte per length (`255` escapes to a `u64` side column).

use super::{
  byte,
  int::{self, IntDec},
};
use crate::{
  Error, Result,
  coder::{Decoder, In, Out},
  fast::{Col, ColView, FastVec},
  simd,
};

const ESC: u8 = u8::MAX;

#[derive(Default)]
pub struct LenEnc {
  small: FastVec<u8>,
  large: Vec<u64>,
  plane: Vec<u8>,
}

impl LenEnc {
  #[inline(always)]
  pub(crate) fn reserve(&mut self, n: usize) {
    self.small.reserve(n);
  }

  #[inline(always)]
  pub(crate) fn small_end_ptr(&mut self) -> *mut u8 {
    self.small.end_ptr()
  }

  /// # Safety
  /// Must stay within reserved capacity of `small`.
  #[inline(always)]
  pub(crate) unsafe fn set_small_end_ptr(&mut self, p: *mut u8) {
    // SAFETY: caller upholds invariants.
    unsafe { self.small.set_end_ptr(p) };
  }

  /// # Safety
  /// `lp` must point into `small`'s reserved spare capacity and `n >= 255`.
  #[cold]
  #[inline(never)]
  pub(crate) unsafe fn push_large_at(&mut self, lp: *mut u8, n: usize) -> *mut u8 {
    // SAFETY: caller guarantees `lp` lies inside `small`'s reserved spare capacity.
    unsafe {
      lp.write(ESC);
      self.small.set_end_ptr(lp.add(1));
    }
    self.large.push(n as u64);
    self.small.end_ptr()
  }

  /// SAFETY-free given `reserve`: pushes one length.
  #[inline(always)]
  pub(crate) fn push(&mut self, n: usize) {
    if n < ESC as usize {
      // SAFETY: caller reserved capacity.
      unsafe { self.small.push(n as u8) };
    } else {
      self.push_large(n);
    }
  }

  #[cold]
  #[inline(never)]
  fn push_large(&mut self, n: usize) {
    // SAFETY: caller reserved capacity.
    unsafe { self.small.push(ESC) };
    self.large.push(n as u64);
  }

  /// Writes one length per item into pre-reserved `small` capacity and returns the checked total.
  #[inline(always)]
  pub(crate) fn push_len_iter(&mut self, it: impl Iterator<Item = usize>) -> usize {
    let mut total = 0usize;
    let mut lp = self.small_end_ptr();
    for n in it {
      if n < usize::from(ESC) {
        // SAFETY: caller reserved capacity in `small`.
        unsafe {
          lp.write(n as u8);
          lp = lp.add(1);
        }
      } else {
        // SAFETY: caller reserved capacity in `small` and `n >= 255`.
        lp = unsafe { self.push_large_at(lp, n) };
      }
      total = total.saturating_add(n);
    }
    // SAFETY: wrote one byte per length inside reserved capacity.
    unsafe { self.set_small_end_ptr(lp) };
    total
  }

  pub(crate) fn collect(&mut self, out: &mut Out) {
    byte::pack(self.small.as_slice(), &mut out.buf, &mut out.esc);
    int::pack(
      &self.large,
      false,
      &mut out.buf,
      &mut out.esc,
      &mut self.plane,
    );
    self.small.clear();
    self.large.clear();
  }
}

#[derive(Default)]
pub struct LenDec<'a> {
  small: Col<'a, u8>,
  large: IntDec<'a, u64>,
  /// Sum of all populated lengths.
  pub(crate) sum: usize,
  /// Whether any length escaped to the `u64` side column.
  pub(crate) has_large: bool,
}

impl<'a> LenDec<'a> {
  pub(crate) fn populate(&mut self, inp: &mut In<'a>, n: usize) -> Result<()> {
    let (s, bound) = byte::unpack_col(inp, n, &mut self.small)?;
    let (mut sum, max_b) = simd::sum_and_max(s);
    let mut has_large = false;
    if bound.is_none_or(|m| m == ESC) && max_b == ESC {
      let esc = s.iter().filter(|&&b| b == ESC).count();
      has_large = true;
      self.large.populate(inp, esc)?;
      sum -= esc as u64 * u64::from(ESC);
      let mut c = self.large.cursor();
      for _ in 0..esc {
        // SAFETY: `esc` values were populated.
        let value = unsafe { c.next() };
        if value < u64::from(ESC) {
          return Err(Error::Packing);
        }
        // Validate every escape before checking the total. MAX_LEN is below u64::MAX.
        sum = sum.saturating_add(value);
      }
    }
    let sum = usize::try_from(sum).map_err(|_| Error::Len)?;
    inp.check_len(sum)?;
    self.sum = sum;
    self.has_large = has_large;
    Ok(())
  }

  #[inline(always)]
  pub(crate) fn small_ptr(&self) -> *const u8 {
    self.small.ptr()
  }

  /// # Safety
  /// Must stay within the populated region.
  #[inline(always)]
  pub(crate) unsafe fn set_small_ptr(&mut self, p: *const u8) {
    // SAFETY: caller upholds bounds.
    unsafe { self.small.set_ptr(p) };
  }

  /// Copy of the cursor for validation passes.
  pub(crate) fn cursor(&self) -> LenCursor<'_> {
    LenCursor {
      small: self.small.cursor(),
      large: self.large.cursor(),
    }
  }

  /// Reads one single-byte length when `has_large == false`.
  ///
  /// # Safety
  /// Caller must ensure `has_large == false` and at least one item remains.
  #[inline(always)]
  pub(crate) unsafe fn next_small(&mut self) -> usize {
    // SAFETY: `has_large == false` bounds lengths to `< 255`; caller upholds remaining count.
    unsafe { usize::from(self.small.next()) }
  }

  #[inline(always)]
  pub(crate) fn next(&mut self) -> usize {
    // SAFETY: bounded by populate.
    let v = unsafe { self.small.next() };
    if v < ESC {
      v as usize
    } else {
      self.next_large()
    }
  }

  #[cold]
  pub(crate) fn next_large(&mut self) -> usize {
    self.large.decode() as usize
  }

  /// Extra allocator chunk overhead for non-empty elements smaller than `min_block`.
  #[inline]
  pub(crate) fn small_block_overhead(
    &self,
    n: usize,
    elem_sz: usize,
    min_block: usize,
  ) -> Option<usize> {
    if elem_sz == 0 || elem_sz >= min_block || self.sum == 0 || n == 0 {
      return Some(0);
    }
    let min_len = min_block.div_ceil(elem_sz);
    // SAFETY: `populate` filled `n` byte entries inside `self.small` with 1-byte alignment.
    let small = unsafe { self.small.as_slice(n) };
    let mut extra = 0usize;
    for &b in small {
      let len = usize::from(b);
      if len != 0 && len < min_len {
        extra = extra.checked_add(min_block - len * elem_sz)?;
      }
    }
    Some(extra)
  }
}

pub(crate) struct LenCursor<'c> {
  small: ColView<'c, u8>,
  large: ColView<'c, u64>,
}

impl LenCursor<'_> {
  /// SAFETY: at most the populated count may be read.
  #[inline]
  pub(crate) unsafe fn next(&mut self) -> usize {
    // SAFETY: caller upholds bounds.
    unsafe {
      let v = self.small.next();
      if v < ESC {
        v as usize
      } else {
        self.large.next() as usize
      }
    }
  }
}

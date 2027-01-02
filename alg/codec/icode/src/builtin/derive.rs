//! Runtime helpers referenced by `#[derive(Encode, Decode)]` expansions.

use std::{mem::needs_drop, ptr::from_mut};

use crate::{
  Error, Result,
  coder::{In, Out},
  fast::{Col, ColView, FastVec},
  pack::byte,
  simd,
};

/// Enum discriminant column (`<= 256` variants).
#[derive(Default)]
pub struct VarEnc(FastVec<u8>);

impl VarEnc {
  #[inline(always)]
  pub fn end_ptr(&mut self) -> *mut u8 {
    self.0.end_ptr()
  }

  /// # Safety
  /// Must stay within reserved capacity.
  #[inline(always)]
  pub unsafe fn set_end_ptr(&mut self, p: *mut u8) {
    // SAFETY: caller upholds invariants.
    unsafe { self.0.set_end_ptr(p) };
  }

  #[inline(always)]
  pub fn reserve(&mut self, n: usize) {
    self.0.reserve(n);
  }

  #[inline(always)]
  pub fn push(&mut self, v: u8) {
    // SAFETY: caller reserved capacity via `reserve`.
    unsafe { self.0.push(v) };
  }

  /// Views the tag buffer as a `FastVec` of unit enum `T`.
  ///
  /// # Safety
  /// `T` must be a `#[repr(u8)]` unit enum with contiguous `0..` discriminants matching its bytes.
  #[inline(always)]
  pub unsafe fn vec_as<T>(&mut self) -> &mut FastVec<T> {
    debug_assert!(size_of::<T>() == 1 && align_of::<T>() == 1 && !needs_drop::<T>());
    // SAFETY: caller ensures `T` has `u8` layout, no `Drop`, and valid discriminants are written.
    unsafe { &mut *from_mut(&mut self.0).cast::<FastVec<T>>() }
  }

  pub fn collect(&mut self, out: &mut Out) {
    byte::pack(self.0.as_slice(), &mut out.buf, &mut out.esc);
    self.0.clear();
  }
}

/// Sentinel wire discriminant reserved for `#[icode(other)]` fallback variants.
pub const EXTENSIBLE_OTHER_TAG: u8 = u8::MAX;

/// Validated discriminants plus per-variant counts.
#[derive(Default)]
pub struct VarDec<'a> {
  col: Col<'a, u8>,
  count: Vec<usize>,
}

impl<'a> VarDec<'a> {
  #[inline(always)]
  pub fn ptr(&self) -> *const u8 {
    self.col.ptr()
  }

  /// # Safety
  /// Must stay within the populated region.
  #[inline(always)]
  pub unsafe fn set_ptr(&mut self, p: *const u8) {
    // SAFETY: caller upholds bounds.
    unsafe { self.col.set_ptr(p) };
  }

  /// Reads `n` discriminants, all `< variant_n`; counts each when `hist`.
  pub fn populate(
    &mut self,
    inp: &mut In<'a>,
    n: usize,
    variant_n: usize,
    hist: bool,
  ) -> Result<()> {
    let (s, bound) = byte::unpack_col(inp, n, &mut self.col)?;
    if n != 0
      && bound.is_none_or(|m| usize::from(m) >= variant_n)
      && usize::from(simd::minmax(s).1) >= variant_n
    {
      return Err(Error::Variant);
    }
    if hist {
      inp.charge_alloc::<usize>(variant_n)?;
      self.count.clear();
      self.count.resize(variant_n, 0);
      s.iter().for_each(|&b| self.count[usize::from(b)] += 1);
    }
    Ok(())
  }

  /// Reads `n` extensible-enum discriminants, validating bounds against `normal_n` / `written`
  /// and counting normal tags `< normal_n`.
  pub fn populate_extensible(
    &mut self,
    inp: &mut In<'a>,
    n: usize,
    normal_n: usize,
    written: usize,
    allow_unknown: bool,
  ) -> Result<()> {
    let (s, bound) = byte::unpack_col(inp, n, &mut self.col)?;
    if n != 0 {
      if !allow_unknown {
        if bound.is_none_or(|m| usize::from(m) >= normal_n)
          && usize::from(simd::minmax(s).1) >= normal_n
        {
          return Err(Error::Variant);
        }
      } else if bound.is_none_or(|m| usize::from(m) >= normal_n) {
        let mut saw_unknown = false;
        for &b in s {
          let idx = usize::from(b);
          if idx >= written && b != EXTENSIBLE_OTHER_TAG {
            return Err(Error::Variant);
          }
          if idx >= normal_n && b != EXTENSIBLE_OTHER_TAG {
            saw_unknown = true;
          }
        }
        if saw_unknown {
          inp.mark_skipped();
          if inp.is_exact() {
            return Err(Error::Variant);
          }
        }
      }
    }
    self.count.clear();
    if normal_n > 0 {
      inp.charge_alloc::<usize>(normal_n)?;
      self.count.resize(normal_n, 0);
      for &b in s {
        let idx = usize::from(b);
        if idx < normal_n {
          self.count[idx] += 1;
        }
      }
    }
    Ok(())
  }

  #[inline(always)]
  pub fn count(&self, i: usize) -> usize {
    self.count[i]
  }

  /// Views validated discriminants as a cursor view of unit enum `T`.
  ///
  /// # Safety
  /// `T` must be a `#[repr(u8)]` unit enum whose variants match discriminants `0..variant_n`.
  #[inline(always)]
  pub unsafe fn col_as<T>(&mut self) -> &mut ColView<'a, T> {
    debug_assert!(size_of::<T>() == 1 && align_of::<T>() == 1 && !needs_drop::<T>());
    // SAFETY: `T` matches `u8` size/align, no `Drop`, and discriminants were validated in `populate`.
    unsafe { self.col.view_as_mut::<T>() }
  }

  #[inline(always)]
  pub fn pop_tag(&mut self) -> u8 {
    // SAFETY: bounded by populate.
    unsafe { self.col.next() }
  }
}

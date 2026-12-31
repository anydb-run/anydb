//! Portable safe SIMD kernels powered by `fearless_simd`.
//!
//! Operates on 32-byte chunks (`u8x32`), processing 64 packed 4-bit counters
//! per vector instruction with zero `unsafe` code.

use fearless_simd::{Level, Simd, SimdBase, dispatch, u8x32};

const NIBBLE_MASK: u8 = 0x77;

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

#[inline(always)]
fn halve_nibbles_impl<S: Simd>(simd: S, buf: &mut [u8]) {
  let mask = u8x32::splat(simd, NIBBLE_MASK);
  let (chunk_li, tail) = buf.as_chunks_mut::<32>();
  for chunk in chunk_li {
    let v = u8x32::load_array_ref(simd, chunk);
    ((v >> 1) & mask).store_array(chunk);
  }
  halve_nibbles_scalar(tail);
}

/// Halves every packed 4-bit nibble in `buf` using portable `u8x32` SIMD.
#[inline]
pub fn halve_nibbles_simd(buf: &mut [u8]) {
  if buf.len() < 32 {
    halve_nibbles_scalar(buf);
    return;
  }
  dispatch!(simd_level(), simd => halve_nibbles_impl(simd, buf));
}

/// Halves every packed 4-bit nibble in `buf` using a scalar loop.
#[inline]
pub fn halve_nibbles_scalar(buf: &mut [u8]) {
  for byte in buf {
    *byte = (*byte >> 1) & NIBBLE_MASK;
  }
}

#[inline(always)]
fn zero_slice_impl<S: Simd>(simd: S, buf: &mut [u8]) {
  let zero = u8x32::splat(simd, 0);
  let (chunk_li, tail) = buf.as_chunks_mut::<32>();
  for chunk in chunk_li {
    zero.store_array(chunk);
  }
  tail.fill(0);
}

/// Zeroes `buf` using portable `u8x32` SIMD stores.
#[inline]
pub(crate) fn zero_slice_simd(buf: &mut [u8]) {
  if buf.len() < 32 {
    buf.fill(0);
    return;
  }
  dispatch!(simd_level(), simd => zero_slice_impl(simd, buf));
}

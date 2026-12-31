//! Portable `#![no_std]` SIMD common-prefix-length scanning powered by `fearless_simd`.

#![no_std]

use fearless_simd::{Level, Simd, SimdBase, SimdMask, dispatch, u8x16, u8x32};

/// Returns the active `fearless_simd` dispatch level.
#[inline(always)]
fn simd_level() -> Level {
  #[cfg(feature = "std")]
  {
    Level::new()
  }
  #[cfg(not(feature = "std"))]
  {
    Level::baseline()
  }
}

/// Scalar reference implementation of [`common_prefix_len`] for parity checks and benchmarks.
#[doc(hidden)]
#[inline]
pub fn common_prefix_len_scalar(a: &[u8], b: &[u8]) -> usize {
  let mut idx = 0;
  let limit = a.len().min(b.len());
  while idx < limit && a[idx] == b[idx] {
    idx += 1;
  }
  idx
}

#[inline(always)]
fn cpl_impl<S: Simd>(simd: S, a: &[u8], b: &[u8]) -> usize {
  let mut offset = 0usize;
  let (a32, a_rem) = a.as_chunks::<32>();
  let (b32, b_rem) = b.as_chunks::<32>();
  for (ca, cb) in a32.iter().zip(b32.iter()) {
    let va = u8x32::load_array_ref(simd, ca);
    let vb = u8x32::load_array_ref(simd, cb);
    let eq = va.simd_eq(vb);
    if !eq.all_true() {
      // Truncate to u32 because `to_bitmask()` returns a zero-extended u64.
      let diff_mask = (!eq).to_bitmask() as u32;
      return offset + diff_mask.trailing_zeros() as usize;
    }
    offset += 32;
  }

  let (a_tail, b_tail) = if a_rem.len() >= 16 && b_rem.len() >= 16 {
    let (a16, a_rest) = a_rem.as_chunks::<16>();
    let (b16, b_rest) = b_rem.as_chunks::<16>();
    let va = u8x16::load_array_ref(simd, &a16[0]);
    let vb = u8x16::load_array_ref(simd, &b16[0]);
    let eq = va.simd_eq(vb);
    if !eq.all_true() {
      // Truncate to u16 so trailing_zeros only inspects the 16 active lanes.
      let diff_mask = (!eq).to_bitmask() as u16;
      return offset + diff_mask.trailing_zeros() as usize;
    }
    offset += 16;
    (a_rest, b_rest)
  } else {
    (a_rem, b_rem)
  };

  offset + common_prefix_len_scalar(a_tail, b_tail)
}

/// Returns the length of the longest shared byte prefix between `a` and `b`.
#[inline]
pub fn common_prefix_len(a: &[u8], b: &[u8]) -> usize {
  let limit = a.len().min(b.len());
  if limit < 16 {
    return common_prefix_len_scalar(a, b);
  }
  let a = &a[..limit];
  let b = &b[..limit];
  let level = simd_level();
  dispatch!(level, simd => cpl_impl(simd, a, b))
}

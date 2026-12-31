//! Portable safe SIMD register-merge kernels powered by `fearless_simd`.

use fearless_simd::{Level, Select, Simd, SimdBase, dispatch, u8x16, u8x32};

/// Returns the active `fearless_simd` dispatch level.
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

/// Merges two 8-bit UltraLogLog register bytes using the exact FGRA state rule.
///
/// Format: `0` represents an empty register; non-zero registers encode `(k << 2) | h`
/// where `k` is the primary rank (`1 + nlz`) and `h` tracks whether ranks `k - 1`
/// (bit 1) and `k - 2` (bit 0) were observed.
///
/// Because `hi = max(a, b)` and `lo = min(a, b)` guarantee `r_hi >= r_lo`, the merge
/// reduces cleanly to ORing the shifted history contribution of `lo` into `hi`.
#[inline(always)]
pub fn merge_reg_scalar(a: u8, b: u8) -> u8 {
  if a == 0 {
    return b;
  }
  if b == 0 {
    return a;
  }
  let (hi, lo) = if a >= b { (a, b) } else { (b, a) };
  let diff = (hi >> 2) - (lo >> 2);
  let h_lo = lo & 3;
  let extra = match diff {
    0 => h_lo,
    1 => 2 | (h_lo >> 1),
    2 => 1,
    _ => 0,
  };
  hi | extra
}

/// Scalar reference implementation of [`merge_bytes`] for parity checks and benchmarks.
#[inline]
pub fn merge_bytes_scalar(dst: &mut [u8], src: &[u8]) {
  for (d, &s) in dst.iter_mut().zip(src.iter()) {
    *d = merge_reg_scalar(*d, s);
  }
}

#[inline(always)]
fn merge_u8x32<S: Simd>(simd: S, a: u8x32<S>, b: u8x32<S>) -> u8x32<S> {
  let zero = u8x32::splat(simd, 0);
  let one = u8x32::splat(simd, 1);
  let two = u8x32::splat(simd, 2);
  let three = u8x32::splat(simd, 3);

  let hi = a.max(b);
  let lo = a.min(b);
  let diff = (hi >> 2) - (lo >> 2);
  let h_lo = lo & three;

  let extra0 = diff.simd_eq(zero).select(h_lo, zero);
  let extra1 = diff.simd_eq(one).select(two | (h_lo >> 1), zero);
  let extra2 = diff.simd_eq(two).select(one, zero);
  let extra = lo.simd_eq(zero).select(zero, extra0 | extra1 | extra2);
  hi | extra
}

#[inline(always)]
fn merge_u8x16<S: Simd>(simd: S, a: u8x16<S>, b: u8x16<S>) -> u8x16<S> {
  let zero = u8x16::splat(simd, 0);
  let one = u8x16::splat(simd, 1);
  let two = u8x16::splat(simd, 2);
  let three = u8x16::splat(simd, 3);

  let hi = a.max(b);
  let lo = a.min(b);
  let diff = (hi >> 2) - (lo >> 2);
  let h_lo = lo & three;

  let extra0 = diff.simd_eq(zero).select(h_lo, zero);
  let extra1 = diff.simd_eq(one).select(two | (h_lo >> 1), zero);
  let extra2 = diff.simd_eq(two).select(one, zero);
  let extra = lo.simd_eq(zero).select(zero, extra0 | extra1 | extra2);
  hi | extra
}

#[inline(always)]
fn merge_bytes_impl<S: Simd>(simd: S, dst: &mut [u8], src: &[u8]) {
  let (dst32, dst_rem) = dst.as_chunks_mut::<32>();
  let (src32, src_rem) = src.as_chunks::<32>();
  for (cd, cs) in dst32.iter_mut().zip(src32.iter()) {
    let va = u8x32::load_array_ref(simd, cd);
    let vb = u8x32::load_array_ref(simd, cs);
    *cd = merge_u8x32(simd, va, vb).to_array();
  }

  let (dst_tail, src_tail) = if dst_rem.len() >= 16 && src_rem.len() >= 16 {
    let (dst16, d_rest) = dst_rem.as_chunks_mut::<16>();
    let (src16, s_rest) = src_rem.as_chunks::<16>();
    let va = u8x16::load_array_ref(simd, &dst16[0]);
    let vb = u8x16::load_array_ref(simd, &src16[0]);
    dst16[0] = merge_u8x16(simd, va, vb).to_array();
    (d_rest, s_rest)
  } else {
    (dst_rem, src_rem)
  };

  merge_bytes_scalar(dst_tail, src_tail);
}

/// Merges register bytes from `src` into `dst` in place using branchless SIMD.
///
/// Only the first `dst.len().min(src.len())` bytes are processed.
#[inline]
pub fn merge_bytes(dst: &mut [u8], src: &[u8]) {
  let len = dst.len().min(src.len());
  if len < 16 {
    merge_bytes_scalar(&mut dst[..len], &src[..len]);
    return;
  }
  let dst = &mut dst[..len];
  let src = &src[..len];
  let level = simd_level();
  dispatch!(level, simd => merge_bytes_impl(simd, dst, src));
}

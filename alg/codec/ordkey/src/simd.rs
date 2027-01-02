//! Safe portable SIMD byte scanning and bitwise complement powered by `fearless_simd`.

use fearless_simd::{Level, Simd, SimdBase, SimdMask, dispatch, u8x16, u8x32};

/// Returns the active `fearless_simd` dispatch level.
#[inline(always)]
pub(crate) fn simd_level() -> Level {
  Level::try_detect().unwrap_or_else(Level::baseline)
}

/// Scalar reference search for the first occurrence of `needle` in `src`.
#[doc(hidden)]
#[inline]
pub fn first_byte_scalar(src: &[u8], needle: u8) -> Option<usize> {
  src.iter().position(|&b| b == needle)
}

/// Scalar reference bitwise-complement copy from `src` into `dst`.
///
/// Requires `dst.len() == src.len()`.
#[doc(hidden)]
#[inline]
pub fn invert_copy_scalar(src: &[u8], dst: &mut [u8]) {
  debug_assert_eq!(src.len(), dst.len());
  for (&s, d) in src.iter().zip(dst.iter_mut()) {
    *d = !s;
  }
}

#[inline(always)]
fn first_byte_impl<S: Simd>(simd: S, src: &[u8], needle: u8) -> Option<usize> {
  let target32 = u8x32::splat(simd, needle);
  let (chunks32, rem) = src.as_chunks::<32>();
  let mut offset = 0usize;
  for chunk in chunks32 {
    let v = u8x32::load_array_ref(simd, chunk);
    let eq = v.simd_eq(target32);
    if eq.any_true() {
      return Some(offset + eq.to_bitmask().trailing_zeros() as usize);
    }
    offset += 32;
  }

  let tail = if rem.len() >= 16 {
    let target16 = u8x16::splat(simd, needle);
    let (chunks16, rest) = rem.as_chunks::<16>();
    let v = u8x16::load_array_ref(simd, &chunks16[0]);
    let eq = v.simd_eq(target16);
    if eq.any_true() {
      return Some(offset + eq.to_bitmask().trailing_zeros() as usize);
    }
    offset += 16;
    rest
  } else {
    rem
  };

  first_byte_scalar(tail, needle).map(|idx| offset + idx)
}

#[inline(always)]
fn invert_copy_impl<S: Simd>(simd: S, src: &[u8], dst: &mut [u8]) {
  let all_ones32 = u8x32::splat(simd, u8::MAX);
  let (src64, src_rem64) = src.as_chunks::<64>();
  let (dst64, dst_rem64) = dst.as_chunks_mut::<64>();
  for (s, d) in src64.iter().zip(dst64.iter_mut()) {
    let (sc, _) = s.as_chunks::<32>();
    let (dc, _) = d.as_chunks_mut::<32>();
    for (s32, d32) in sc.iter().zip(dc.iter_mut()) {
      let v = u8x32::load_array_ref(simd, s32) ^ all_ones32;
      v.store_array(d32);
    }
  }

  let (src32, src_rem) = src_rem64.as_chunks::<32>();
  let (dst32, dst_rem) = dst_rem64.as_chunks_mut::<32>();
  for (s, d) in src32.iter().zip(dst32.iter_mut()) {
    let v = u8x32::load_array_ref(simd, s) ^ all_ones32;
    v.store_array(d);
  }

  let (src_tail, dst_tail) = if src_rem.len() >= 16 {
    let all_ones16 = u8x16::splat(simd, u8::MAX);
    let (src16, s_rest) = src_rem.as_chunks::<16>();
    let (dst16, d_rest) = dst_rem.as_chunks_mut::<16>();
    let v = u8x16::load_array_ref(simd, &src16[0]) ^ all_ones16;
    v.store_array(&mut dst16[0]);
    (s_rest, d_rest)
  } else {
    (src_rem, dst_rem)
  };

  invert_copy_scalar(src_tail, dst_tail);
}

/// Scalar reference reverse search for the last byte in `src` not equal to `skip`.
#[doc(hidden)]
#[inline]
pub fn last_non_byte_scalar(src: &[u8], skip: u8) -> Option<usize> {
  src.iter().rposition(|&b| b != skip)
}

#[inline(always)]
fn last_non_byte_impl<S: Simd>(simd: S, src: &[u8], skip: u8) -> Option<usize> {
  let skip32 = u8x32::splat(simd, skip);
  let (chunks32, rem) = src.as_chunks::<32>();
  let rem_base = chunks32.len() * 32;

  if let Some((head, tail16)) = rem.split_last_chunk::<16>() {
    let skip16 = u8x16::splat(simd, skip);
    let v = u8x16::load_array_ref(simd, tail16);
    let eq = v.simd_eq(skip16);
    if !eq.all_true() {
      let diff = (!eq).to_bitmask();
      let lane = (u64::BITS - 1 - diff.leading_zeros()) as usize;
      return Some(rem_base + head.len() + lane);
    }
    if let Some(pos) = last_non_byte_scalar(head, skip) {
      return Some(rem_base + pos);
    }
  } else if let Some(pos) = last_non_byte_scalar(rem, skip) {
    return Some(rem_base + pos);
  }

  for (idx, chunk) in chunks32.iter().enumerate().rev() {
    let v = u8x32::load_array_ref(simd, chunk);
    let eq = v.simd_eq(skip32);
    if !eq.all_true() {
      let diff = (!eq).to_bitmask();
      let lane = (u64::BITS - 1 - diff.leading_zeros()) as usize;
      return Some(idx * 32 + lane);
    }
  }
  None
}

/// Finds the last index in `src` whose byte differs from `skip` using `fearless_simd`.
#[inline]
pub fn last_non_byte(src: &[u8], skip: u8) -> Option<usize> {
  if src.len() < 16 {
    return last_non_byte_scalar(src, skip);
  }
  let level = simd_level();
  dispatch!(level, simd => last_non_byte_impl(simd, src, skip))
}

/// Finds the first index of `needle` inside `src` using an already-dispatched SIMD token.
#[inline(always)]
pub(crate) fn first_byte_with<S: Simd>(simd: S, src: &[u8], needle: u8) -> Option<usize> {
  if src.len() < 16 {
    return first_byte_scalar(src, needle);
  }
  first_byte_impl(simd, src, needle)
}

/// Finds the first index of `needle` inside `src` using `fearless_simd`.
#[inline]
pub fn first_byte(src: &[u8], needle: u8) -> Option<usize> {
  if src.len() < 16 {
    return first_byte_scalar(src, needle);
  }
  let level = simd_level();
  dispatch!(level, simd => first_byte_impl(simd, src, needle))
}

/// Finds the first zero byte inside `src` using `fearless_simd`.
#[inline]
pub fn first_zero(src: &[u8]) -> Option<usize> {
  first_byte(src, 0)
}

/// Copies the bitwise complement of `src` into `dst` using `fearless_simd`.
///
/// Requires `dst.len() == src.len()`.
#[inline]
pub fn invert_copy(src: &[u8], dst: &mut [u8]) {
  debug_assert_eq!(src.len(), dst.len());
  // Small buffers up to 256 bytes stay on the inline auto-vectorized scalar
  // path because LLVM vectorizes the short loop well enough and skipping the
  // runtime dispatch check avoids the per-call Level selection overhead.
  if src.len() <= 256 {
    invert_copy_scalar(src, dst);
    return;
  }
  let level = simd_level();
  dispatch!(level, simd => invert_copy_impl(simd, src, dst));
}

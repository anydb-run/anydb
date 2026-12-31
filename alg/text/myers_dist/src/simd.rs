//! Portable safe SIMD common-prefix and common-suffix stripping powered by `fearless_simd`.

pub use common_prefix::{common_prefix_len, common_prefix_len_scalar};
use fearless_simd::{Level, Simd, SimdBase, SimdMask, dispatch, u8x16, u8x32};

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

/// Scalar reference implementation of [`common_suffix_len`] for parity checks and benchmarks.
#[doc(hidden)]
#[inline]
pub fn common_suffix_len_scalar(a: &[u8], b: &[u8]) -> usize {
  let limit = a.len().min(b.len());
  let mut offset = 0;
  let a_len = a.len();
  let b_len = b.len();
  while offset < limit && a[a_len - 1 - offset] == b[b_len - 1 - offset] {
    offset += 1;
  }
  offset
}

#[inline(always)]
fn csl_impl<S: Simd>(simd: S, a: &[u8], b: &[u8]) -> usize {
  let mut offset = 0usize;
  let (a_rem, a32) = a.as_rchunks::<32>();
  let (b_rem, b32) = b.as_rchunks::<32>();
  for (ca, cb) in a32.iter().rev().zip(b32.iter().rev()) {
    let va = u8x32::load_array_ref(simd, ca);
    let vb = u8x32::load_array_ref(simd, cb);
    let eq = va.simd_eq(vb);
    if !eq.all_true() {
      // Truncate to u32 because `to_bitmask()` returns a zero-extended u64.
      let diff_mask = (!eq).to_bitmask() as u32;
      return offset + diff_mask.leading_zeros() as usize;
    }
    offset += 32;
  }

  let (a_head, b_head) = if a_rem.len() >= 16 && b_rem.len() >= 16 {
    let (a_rest, a16) = a_rem.as_rchunks::<16>();
    let (b_rest, b16) = b_rem.as_rchunks::<16>();
    let va = u8x16::load_array_ref(simd, &a16[0]);
    let vb = u8x16::load_array_ref(simd, &b16[0]);
    let eq = va.simd_eq(vb);
    if !eq.all_true() {
      // Truncate to u16 so leading_zeros counts from lane 15 downward.
      let diff_mask = (!eq).to_bitmask() as u16;
      return offset + diff_mask.leading_zeros() as usize;
    }
    offset += 16;
    (a_rest, b_rest)
  } else {
    (a_rem, b_rem)
  };

  offset + common_suffix_len_scalar(a_head, b_head)
}

/// Returns the length of the longest shared byte suffix between `a` and `b`.
#[inline]
pub fn common_suffix_len(a: &[u8], b: &[u8]) -> usize {
  let limit = a.len().min(b.len());
  if limit < 16 {
    return common_suffix_len_scalar(a, b);
  }
  let a = &a[a.len() - limit..];
  let b = &b[b.len() - limit..];
  let level = simd_level();
  dispatch!(level, simd => csl_impl(simd, a, b))
}

/// Strips the longest non-overlapping shared byte prefix and suffix.
#[inline]
pub(crate) fn strip_common_bytes<'a, 'b>(left: &'a [u8], right: &'b [u8]) -> (&'a [u8], &'b [u8]) {
  let p = common_prefix_len(left, right);
  let left = &left[p..];
  let right = &right[p..];
  if left.is_empty() || right.is_empty() {
    return (left, right);
  }
  let s = common_suffix_len(left, right);
  (&left[..left.len() - s], &right[..right.len() - s])
}

/// Strips the longest non-overlapping shared UTF-8 prefix and suffix on char boundaries.
#[inline]
pub(crate) fn strip_common_str<'a, 'b>(left: &'a str, right: &'b str) -> (&'a str, &'b str) {
  let mut p = common_prefix_len(left.as_bytes(), right.as_bytes());
  while p > 0 && !left.is_char_boundary(p) {
    p -= 1;
  }
  let left = &left[p..];
  let right = &right[p..];
  if left.is_empty() || right.is_empty() {
    return (left, right);
  }
  let mut s = common_suffix_len(left.as_bytes(), right.as_bytes());
  while s > 0 && !left.is_char_boundary(left.len() - s) {
    s -= 1;
  }
  (&left[..left.len() - s], &right[..right.len() - s])
}

/// Strips the longest non-overlapping shared prefix and suffix from generic slices.
#[inline]
pub(crate) fn strip_common_slice<'a, 'b, T: PartialEq>(
  left: &'a [T],
  right: &'b [T],
) -> (&'a [T], &'b [T]) {
  let limit = left.len().min(right.len());
  let mut p = 0;
  while p < limit && left[p] == right[p] {
    p += 1;
  }
  let left = &left[p..];
  let right = &right[p..];
  let rem = left.len().min(right.len());
  let mut s = 0;
  while s < rem && left[left.len() - 1 - s] == right[right.len() - 1 - s] {
    s += 1;
  }
  (&left[..left.len() - s], &right[..right.len() - s])
}

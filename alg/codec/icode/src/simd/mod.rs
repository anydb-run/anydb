//! SIMD kernels behind one trait. The backend is picked by a single constant,
//! so the rest of the crate never sees `cfg`: little-endian targets run
//! `fearless_simd` vector kernels (memory byte order == wire byte order),
//! big-endian targets run the portable shift-based kernels. Both backends are
//! always compiled and type-checked.

mod scalar;
mod vector;

use std::{mem::MaybeUninit, slice::from_raw_parts};

use crate::{Result, num::UInt};

/// Borrowed 4-bit exponent plane state passed to `merge_f32_bit4`.
#[derive(Clone, Copy)]
pub(crate) struct Bit4Plane {
  pub ptr: *const u8,
  pub base: u8,
  pub idx: usize,
}

/// Strided multi-field output target passed to `merge_f32_bit4_group`.
#[derive(Clone, Copy)]
pub(crate) struct F32GroupOut<const K: usize> {
  pub dst: *mut u8,
  pub off_li: [usize; K],
  pub stride: usize,
}

/// Byte-plane and scan kernels. Planes are plane-major: plane `k` holds byte `k`
/// (little-endian) of every value.
trait Kern {
  fn is_ascii(s: &[u8]) -> bool;

  fn minmax(s: &[u8]) -> (u8, u8);

  /// Returns `(sum, max)` over all bytes of `s`.
  fn sum_and_max(s: &[u8]) -> (u64, u8);

  /// `dst[2i] = base + (packed[i] & 15)`, `dst[2i + 1] = base + (packed[i] >> 4)`
  /// for `dst.len() == 2 * packed.len()`; returns the max nibble seen.
  fn nibble(packed: &[u8], base: u8, dst: &mut [MaybeUninit<u8>]) -> u8;

  /// Fused PFOR nibble expansion with inline escape patching; returns escapes consumed.
  fn unpfor_nibble(
    packed: &[u8],
    base: u8,
    n: usize,
    dst: &mut [MaybeUninit<u8>],
    esc_li: &[u8],
  ) -> Result<usize>;

  /// Scans `packed` PFOR nibbles (`n` values) for `15` escapes and records `(idx, esc)`.
  fn scan_pfor_esc(packed: &[u8], n: usize, esc_li: &[u8], out: &mut Vec<(u32, u8)>) -> Result<()>;

  /// Packs pairs of `src - base` (each `< 16`) into nibbles (`src.len() == 2 * dst.len()`).
  fn pack_nibble(src: &[u8], base: u8, dst: &mut [MaybeUninit<u8>]);

  /// Packs pairs of `src - base` into nibbles, clamping `>= 15` to `15` and pushing raw escapes.
  fn pack_pfor(src: &[u8], base: u8, dst: &mut [MaybeUninit<u8>], esc: &mut Vec<u8>);

  /// Writes byte plane `k` of `f(src[i])` into `dst_li[k][i]` for each `k < dst_li.len()`.
  fn split_plane_li<U: UInt>(src: &[U], f: impl Fn(U) -> U, dst_li: &mut [&mut [MaybeUninit<u8>]]);

  /// Splits rotated `f32` words into 4 byte planes (`p0..p3`).
  fn split_f32_plane(
    src: &[u32],
    p0: &mut [MaybeUninit<u8>],
    p1: &mut [MaybeUninit<u8>],
    p2: &mut [MaybeUninit<u8>],
    p3: &mut [MaybeUninit<u8>],
  );

  /// Merges `n` rotated `f32` values from 4 plane pointers into strided `dst` slots.
  ///
  /// # Safety
  /// Each plane pointer has `n` readable bytes; `dst.byte_add(i * stride)` is writable for `i < n`.
  unsafe fn merge_f32_strided(ptr_li: [*const u8; 4], n: usize, dst: *mut u8, stride: usize);

  /// Fused nibble-expand + merge of `n` rotated `f32` values into strided `dst` slots.
  ///
  /// # Safety
  /// Planes `0..3` have `n` readable bytes; `p3.ptr` has nibbles for `p3.idx..p3.idx + n`;
  /// `dst.byte_add(i * stride)` is writable for `i < n`.
  unsafe fn merge_f32_bit4_strided(
    ptr_li: [*const u8; 3],
    p3: Bit4Plane,
    n: usize,
    dst: *mut u8,
    stride: usize,
  );

  /// Merges `K` rotated `f32` fields per item from raw planes into strided struct slots.
  ///
  /// # Safety
  /// Each field's planes have `n` readable bytes; `dst.byte_add(i * stride + off_li[k])` is
  /// writable as `f32` for `i < n` and `k < K`.
  unsafe fn merge_f32_group<const K: usize>(
    ptr_li: [[*const u8; 4]; K],
    raw3_step: Option<usize>,
    n: usize,
    dst: *mut u8,
    off_li: [usize; K],
    stride: usize,
  );

  /// Fused nibble-expand + merge of `K` rotated `f32` fields per item into strided struct slots.
  ///
  /// # Safety
  /// Each field's planes `0..3` have `n` readable bytes; `p3[k].ptr` has nibbles for
  /// `p3[k].idx..p3[k].idx + n`; `out.dst.byte_add(i * out.stride + out.off_li[k])` is writable as `f32`.
  unsafe fn merge_f32_bit4_group<const K: usize>(
    ptr_li: [[*const u8; 3]; K],
    p3: [Bit4Plane; K],
    raw3_step: Option<usize>,
    n: usize,
    out: F32GroupOut<K>,
  );

  /// Writes `src[i] ^ 0x80` into `dst[i]`.
  fn xor80(src: &[u8], dst: &mut [MaybeUninit<u8>]);

  /// Merges `n` values from byte planes and adds `base`, writing directly into `dst[..n]`.
  fn merge_add<U: UInt>(plane_li: &[&[u8]], n: usize, base: U, dst: &mut [MaybeUninit<U>]);

  /// Merges `8` rotated `f64` byte planes and rotates each word right by `1` bit into `dst[..n]`.
  fn merge_f64_rotr1(plane_li: &[&[u8]], n: usize, dst: &mut [MaybeUninit<u64>]);
}

/// Whether native memory order equals the little-endian wire order.
pub(crate) const NATIVE_LE: bool = cfg!(target_endian = "little");

/// Expands `$f(args)` against the selected backend.
macro_rules! pick {
  ($f:ident($($a:expr),*)) => {
    if NATIVE_LE {
      vector::Vector::$f($($a),*)
    } else {
      scalar::Scalar::$f($($a),*)
    }
  };
}

#[inline]
pub(crate) fn is_ascii(s: &[u8]) -> bool {
  pick!(is_ascii(s))
}

#[inline]
pub(crate) fn minmax(s: &[u8]) -> (u8, u8) {
  pick!(minmax(s))
}

/// Returns `(sum, max)` over all bytes of `s`.
#[inline]
pub(crate) fn sum_and_max(s: &[u8]) -> (u64, u8) {
  pick!(sum_and_max(s))
}

/// Expands nibbles (see [`Kern::nibble`]).
#[inline]
pub(crate) fn nibble(packed: &[u8], base: u8, dst: &mut [MaybeUninit<u8>]) -> u8 {
  pick!(nibble(packed, base, dst))
}

/// Expands PFOR nibbles with inline escape patching (see [`Kern::unpfor_nibble`]).
#[inline]
pub(crate) fn unpfor_nibble(
  packed: &[u8],
  base: u8,
  n: usize,
  dst: &mut [MaybeUninit<u8>],
  esc_li: &[u8],
) -> Result<usize> {
  pick!(unpfor_nibble(packed, base, n, dst, esc_li))
}

/// Scans PFOR nibbles for escape positions (see [`Kern::scan_pfor_esc`]).
#[inline]
pub(crate) fn scan_pfor_esc(
  packed: &[u8],
  n: usize,
  esc_li: &[u8],
  out: &mut Vec<(u32, u8)>,
) -> Result<()> {
  pick!(scan_pfor_esc(packed, n, esc_li, out))
}

/// Packs nibbles (see [`Kern::pack_nibble`]).
#[inline]
pub(crate) fn pack_nibble(src: &[u8], base: u8, dst: &mut [MaybeUninit<u8>]) {
  pick!(pack_nibble(src, base, dst));
}

/// Packs PFOR nibbles (see [`Kern::pack_pfor`]).
#[inline]
pub(crate) fn pack_pfor(src: &[u8], base: u8, dst: &mut [MaybeUninit<u8>], esc: &mut Vec<u8>) {
  pick!(pack_pfor(src, base, dst, esc));
}

/// Writes byte plane `k` of `f(src[i])` into `dst_li[k][i]` for each `k < dst_li.len()`.
#[inline]
pub(crate) fn split_plane_li<U: UInt>(
  src: &[U],
  f: impl Fn(U) -> U,
  dst_li: &mut [&mut [MaybeUninit<u8>]],
) {
  pick!(split_plane_li(src, f, dst_li));
}

/// Splits rotated `f32` words into 4 byte planes (`p0..p3`).
#[inline]
pub(crate) fn split_f32_plane(
  src: &[u32],
  p0: &mut [MaybeUninit<u8>],
  p1: &mut [MaybeUninit<u8>],
  p2: &mut [MaybeUninit<u8>],
  p3: &mut [MaybeUninit<u8>],
) {
  pick!(split_f32_plane(src, p0, p1, p2, p3));
}

/// Merges `n` rotated `f32` values from 4 plane pointers into strided `dst` slots.
///
/// # Safety
/// See [`Kern::merge_f32_strided`].
#[inline(always)]
pub(crate) unsafe fn merge_f32_strided(
  ptr_li: [*const u8; 4],
  n: usize,
  dst: *mut u8,
  stride: usize,
) {
  // SAFETY: caller upholds bounds.
  unsafe { pick!(merge_f32_strided(ptr_li, n, dst, stride)) };
}

/// Fused nibble-expand + merge of `n` rotated `f32` values into strided `dst` slots.
///
/// # Safety
/// See [`Kern::merge_f32_bit4_strided`].
#[inline(always)]
pub(crate) unsafe fn merge_f32_bit4_strided(
  ptr_li: [*const u8; 3],
  p3: Bit4Plane,
  n: usize,
  dst: *mut u8,
  stride: usize,
) {
  // SAFETY: caller upholds bounds.
  unsafe { pick!(merge_f32_bit4_strided(ptr_li, p3, n, dst, stride)) };
}

/// Merges `K` rotated `f32` fields per item from raw planes into strided struct slots.
///
/// # Safety
/// See [`Kern::merge_f32_group`].
#[inline(always)]
pub(crate) unsafe fn merge_f32_group<const K: usize>(
  ptr_li: [[*const u8; 4]; K],
  raw3_step: Option<usize>,
  n: usize,
  dst: *mut u8,
  off_li: [usize; K],
  stride: usize,
) {
  // SAFETY: caller upholds bounds.
  unsafe { pick!(merge_f32_group(ptr_li, raw3_step, n, dst, off_li, stride)) };
}

/// Fused nibble-expand + merge of `K` rotated `f32` fields per item into strided struct slots.
///
/// # Safety
/// See [`Kern::merge_f32_bit4_group`].
#[inline(always)]
pub(crate) unsafe fn merge_f32_bit4_group<const K: usize>(
  ptr_li: [[*const u8; 3]; K],
  p3: [Bit4Plane; K],
  raw3_step: Option<usize>,
  n: usize,
  out: F32GroupOut<K>,
) {
  // SAFETY: caller upholds bounds.
  unsafe { pick!(merge_f32_bit4_group(ptr_li, p3, raw3_step, n, out)) };
}

/// Writes `src[i] ^ 0x80` into `dst[i]`.
#[inline(always)]
pub(crate) fn xor80(src: &[u8], dst: &mut [MaybeUninit<u8>]) {
  pick!(xor80(src, dst));
}

/// Merges `n` values from byte planes and adds `base`, writing directly into `dst[..n]`.
#[inline(always)]
pub(crate) fn merge_add<U: UInt>(
  plane_li: &[&[u8]],
  n: usize,
  base: U,
  dst: &mut [MaybeUninit<U>],
) {
  pick!(merge_add(plane_li, n, base, dst));
}

/// Merges `8` rotated `f64` byte planes and rotates each word right by `1` bit into `dst[..n]`.
#[inline(always)]
pub(crate) fn merge_f64_rotr1(plane_li: &[&[u8]], n: usize, dst: &mut [MaybeUninit<u64>]) {
  pick!(merge_f64_rotr1(plane_li, n, dst));
}

/// Appends `src` as little-endian bytes.
#[inline]
pub(crate) fn put_le<U: UInt>(src: &[U], out: &mut Vec<u8>) {
  if NATIVE_LE {
    // SAFETY: `U` is a plain integer; native layout equals LE here.
    out.extend_from_slice(unsafe { from_raw_parts(src.as_ptr().cast::<u8>(), size_of_val(src)) });
  } else {
    out.reserve(size_of_val(src));
    src.iter().for_each(|v| v.put_le(out));
  }
}

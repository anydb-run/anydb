use fearless_simd::{Level, Select, Simd, SimdBase, SimdMask, dispatch, i16x8, u8x16};

pub(crate) const LOCK_FORBID: u8 = 1 << 0;
pub(crate) const LOCK_FORCE: u8 = 1 << 1;

/// Fills `dst` with `bias` using SIMD 8-lane `i16x8` stores.
#[inline]
pub(crate) fn fill_bias(dst: &mut [i16], bias: i16) {
  dispatch!(Level::baseline(), simd => fill_bias_impl(simd, dst, bias));
}

#[inline]
fn fill_bias_impl<S: Simd>(simd: S, dst: &mut [i16], bias: i16) {
  let splat = i16x8::splat(simd, bias);
  let (chunk_li, rem) = dst.as_chunks_mut::<8>();
  for chunk in chunk_li {
    splat.store_slice(chunk);
  }
  rem.fill(bias);
}

/// Evaluates up to 64 boundaries (`score[0..64]`, `lock[0..64]`) in parallel using `i16x8`
/// and `u8x16` SIMD masks, returning a 64-bit split bitmask clamped to `[lo..hi]`.
#[inline]
pub(crate) fn split_mask_64(score: &[i16; 64], lock: &[u8; 64], lo: usize, hi: usize) -> u64 {
  let raw = dispatch!(Level::baseline(), simd => split_mask_64_impl(simd, score, lock));
  clamp_mask(raw, lo, hi)
}

/// Prefix-bounded SIMD boundary evaluator over `[lo..hi]` (`<= 64`), skipping trailing unused chunks.
#[inline]
pub(crate) fn split_mask_prefix_unlocked(score: &[i16; 64], lo: usize, hi: usize) -> u64 {
  if lo >= hi {
    return 0;
  }
  let n_chunk = hi.div_ceil(8).min(8);
  let raw =
    dispatch!(Level::baseline(), simd => split_mask_prefix_unlocked_impl(simd, score, n_chunk));
  clamp_mask(raw, lo, hi)
}

/// Adds constant `delta` (with saturation) to `score[0..64]` via SIMD `i16x8`.
#[inline]
pub(crate) fn add_const_64(score: &mut [i16; 64], delta: i16) {
  if delta != 0 {
    dispatch!(Level::baseline(), simd => add_const_64_impl(simd, score, delta));
  }
}

#[inline(always)]
const fn clamp_mask(raw: u64, lo: usize, hi: usize) -> u64 {
  let hi_mask = if hi >= 64 { u64::MAX } else { (1u64 << hi) - 1 };
  let lo_mask = if lo >= 64 { 0 } else { u64::MAX << lo };
  raw & hi_mask & lo_mask
}

#[inline]
fn add_const_64_impl<S: Simd>(simd: S, score: &mut [i16; 64], delta: i16) {
  let add_v = i16x8::splat(simd, delta);
  let sat_v = i16x8::splat(simd, if delta > 0 { i16::MAX } else { i16::MIN });
  let (chunk_li, _) = score.as_chunks_mut::<8>();
  for chunk in chunk_li {
    let v = i16x8::from_slice(simd, chunk);
    let wrapped = v + add_v;
    let clamped = if delta > 0 {
      wrapped.simd_lt(v).select(sat_v, wrapped)
    } else {
      wrapped.simd_gt(v).select(sat_v, wrapped)
    };
    clamped.store_slice(chunk);
  }
}

#[inline]
fn split_mask_prefix_unlocked_impl<S: Simd>(simd: S, score: &[i16; 64], n_chunk: usize) -> u64 {
  let zero16 = i16x8::splat(simd, 0);
  let mut pos_mask = 0u64;
  let (s_chunk_li, _) = score.as_chunks::<8>();
  for (idx, chunk) in s_chunk_li[..n_chunk].iter().enumerate() {
    let v = i16x8::from_slice(simd, chunk);
    let m = v.simd_gt(zero16).to_bitmask();
    pos_mask |= m << (idx * 8);
  }
  pos_mask
}

#[inline]
fn split_mask_64_impl<S: Simd>(simd: S, score: &[i16; 64], lock: &[u8; 64]) -> u64 {
  let pos_mask = split_mask_prefix_unlocked_impl(simd, score, 8);

  let forbid_v = u8x16::splat(simd, LOCK_FORBID);
  let force_v = u8x16::splat(simd, LOCK_FORCE);
  let mut forbid_mask = 0u64;
  let mut force_mask = 0u64;
  let (l_chunk_li, _) = lock.as_chunks::<16>();
  for (idx, chunk) in l_chunk_li.iter().enumerate() {
    let v = u8x16::from_slice(simd, chunk);
    let fb = (v & forbid_v).simd_eq(forbid_v).to_bitmask();
    let fc = (v & force_v).simd_eq(force_v).to_bitmask();
    let shift = idx * 16;
    forbid_mask |= fb << shift;
    force_mask |= fc << shift;
  }

  (pos_mask | force_mask) & !forbid_mask
}

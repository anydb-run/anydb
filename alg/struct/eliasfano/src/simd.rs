//! Portable safe SIMD kernels for batch bit splitting and reconstruction.

use fearless_simd::{Level, Simd, SimdBase, dispatch, u32x8, u64x4};

use crate::{codec::lower_get, view::EliasFanoRef};

pub(crate) const ENCODE_BATCH: usize = 64;

/// Returns the active `fearless_simd` dispatch level.
///
/// Uses runtime detection with `std`, and the static platform baseline in
/// `no_std` builds where `force_support_fallback` is not enabled.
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

#[inline(always)]
fn split_u64_impl<S: Simd>(
  simd: S,
  src: &[u64],
  low_bit: u8,
  low_mask: u64,
  lo_out: &mut [u64],
  hi_out: &mut [u64],
) {
  let mask_v = u64x4::splat(simd, low_mask);
  let (src_chunks, src_rem) = src.as_chunks::<4>();
  let (lo_chunks, lo_rem) = lo_out.as_chunks_mut::<4>();
  let (hi_chunks, hi_rem) = hi_out.as_chunks_mut::<4>();

  if low_bit >= 64 {
    for ((s, lo_dst), hi_dst) in src_chunks
      .iter()
      .zip(lo_chunks.iter_mut())
      .zip(hi_chunks.iter_mut())
    {
      let v = u64x4::load_array_ref(simd, s);
      v.store_array(lo_dst);
      *hi_dst = [0; 4];
    }
    for ((&s, lo_dst), hi_dst) in src_rem.iter().zip(lo_rem.iter_mut()).zip(hi_rem.iter_mut()) {
      *lo_dst = s;
      *hi_dst = 0;
    }
    return;
  }

  let shift = low_bit as u32;
  for ((s, lo_dst), hi_dst) in src_chunks
    .iter()
    .zip(lo_chunks.iter_mut())
    .zip(hi_chunks.iter_mut())
  {
    let v = u64x4::load_array_ref(simd, s);
    (v & mask_v).store_array(lo_dst);
    (v >> shift).store_array(hi_dst);
  }
  for ((&s, lo_dst), hi_dst) in src_rem.iter().zip(lo_rem.iter_mut()).zip(hi_rem.iter_mut()) {
    *lo_dst = s & low_mask;
    *hi_dst = s >> shift;
  }
}

#[inline(always)]
fn split_u32_impl<S: Simd>(
  simd: S,
  src: &[u32],
  low_bit: u8,
  low_mask: u32,
  lo_out: &mut [u32],
  hi_out: &mut [u32],
) {
  let mask_v = u32x8::splat(simd, low_mask);
  let shift = u32::from(low_bit & 31);
  let (src_chunks, src_rem) = src.as_chunks::<8>();
  let (lo_chunks, lo_rem) = lo_out.as_chunks_mut::<8>();
  let (hi_chunks, hi_rem) = hi_out.as_chunks_mut::<8>();

  for ((s, lo_dst), hi_dst) in src_chunks
    .iter()
    .zip(lo_chunks.iter_mut())
    .zip(hi_chunks.iter_mut())
  {
    let v = u32x8::load_array_ref(simd, s);
    (v & mask_v).store_array(lo_dst);
    (v >> shift).store_array(hi_dst);
  }
  for ((&s, lo_dst), hi_dst) in src_rem.iter().zip(lo_rem.iter_mut()).zip(hi_rem.iter_mut()) {
    *lo_dst = s & low_mask;
    *hi_dst = s >> shift;
  }
}

#[inline(always)]
fn split_u64_as_u32_impl<S: Simd>(
  simd: S,
  src: &[u64],
  low_bit: u8,
  low_mask: u32,
  lo_out: &mut [u32],
  hi_out: &mut [u32],
) {
  let mask_v = u32x8::splat(simd, low_mask);
  let shift = u32::from(low_bit & 31);
  let (src_chunks, src_rem) = src.as_chunks::<8>();
  let (lo_chunks, lo_rem) = lo_out.as_chunks_mut::<8>();
  let (hi_chunks, hi_rem) = hi_out.as_chunks_mut::<8>();

  for ((s, lo_dst), hi_dst) in src_chunks
    .iter()
    .zip(lo_chunks.iter_mut())
    .zip(hi_chunks.iter_mut())
  {
    let packed = [
      s[0] as u32,
      s[1] as u32,
      s[2] as u32,
      s[3] as u32,
      s[4] as u32,
      s[5] as u32,
      s[6] as u32,
      s[7] as u32,
    ];
    let v = u32x8::load_array(simd, packed);
    (v & mask_v).store_array(lo_dst);
    (v >> shift).store_array(hi_dst);
  }
  for ((&s, lo_dst), hi_dst) in src_rem.iter().zip(lo_rem.iter_mut()).zip(hi_rem.iter_mut()) {
    let s32 = s as u32;
    *lo_dst = s32 & low_mask;
    *hi_dst = s32 >> shift;
  }
}

#[inline(always)]
fn encode_u64_loop<S: Simd>(
  simd: S,
  val_li: &[u64],
  low_bit: u8,
  low_mask: u64,
  mut on_batch: impl FnMut(&[u64], &[u64]),
) {
  let mut lo_buf = [0u64; ENCODE_BATCH];
  let mut hi_buf = [0u64; ENCODE_BATCH];
  for chunk in val_li.chunks(ENCODE_BATCH) {
    let n = chunk.len();
    split_u64_impl(
      simd,
      chunk,
      low_bit,
      low_mask,
      &mut lo_buf[..n],
      &mut hi_buf[..n],
    );
    on_batch(&lo_buf[..n], &hi_buf[..n]);
  }
}

#[inline(always)]
fn encode_u32_loop<S: Simd>(
  simd: S,
  val_li: &[u32],
  low_bit: u8,
  low_mask: u32,
  mut on_batch: impl FnMut(&[u32], &[u32]),
) {
  let mut lo_buf = [0u32; ENCODE_BATCH];
  let mut hi_buf = [0u32; ENCODE_BATCH];
  for chunk in val_li.chunks(ENCODE_BATCH) {
    let n = chunk.len();
    split_u32_impl(
      simd,
      chunk,
      low_bit,
      low_mask,
      &mut lo_buf[..n],
      &mut hi_buf[..n],
    );
    on_batch(&lo_buf[..n], &hi_buf[..n]);
  }
}

#[inline(always)]
fn encode_u64_as_u32_loop<S: Simd>(
  simd: S,
  val_li: &[u64],
  low_bit: u8,
  low_mask: u32,
  mut on_batch: impl FnMut(&[u32], &[u32]),
) {
  let mut lo_buf = [0u32; ENCODE_BATCH];
  let mut hi_buf = [0u32; ENCODE_BATCH];
  for chunk in val_li.chunks(ENCODE_BATCH) {
    let n = chunk.len();
    split_u64_as_u32_impl(
      simd,
      chunk,
      low_bit,
      low_mask,
      &mut lo_buf[..n],
      &mut hi_buf[..n],
    );
    on_batch(&lo_buf[..n], &hi_buf[..n]);
  }
}

/// Splits all `u64` batches using a single `fearless_simd` level detection and dispatch.
#[inline]
pub(crate) fn encode_u64(
  val_li: &[u64],
  low_bit: u8,
  low_mask: u64,
  on_batch: impl FnMut(&[u64], &[u64]),
) {
  let level = simd_level();
  dispatch!(level, simd => encode_u64_loop(simd, val_li, low_bit, low_mask, on_batch));
}

/// Splits all `u32` batches directly from `&[u32]` using a single dispatch.
#[inline]
pub(crate) fn encode_u32(
  val_li: &[u32],
  low_bit: u8,
  low_mask: u32,
  on_batch: impl FnMut(&[u32], &[u32]),
) {
  let level = simd_level();
  dispatch!(level, simd => encode_u32_loop(simd, val_li, low_bit, low_mask, on_batch));
}

/// Splits all `u64` batches whose values fit in `u32` (`low_bit < 32`) using a single dispatch.
#[inline]
pub(crate) fn encode_u64_as_u32(
  val_li: &[u64],
  low_bit: u8,
  low_mask: u32,
  on_batch: impl FnMut(&[u32], &[u32]),
) {
  let level = simd_level();
  dispatch!(level, simd => encode_u64_as_u32_loop(simd, val_li, low_bit, low_mask, on_batch));
}

#[inline(always)]
fn get_batch_impl<S: Simd>(
  simd: S,
  view: &EliasFanoRef<'_>,
  idx_chunks: &[[usize; 4]],
  out_chunks: &mut [[Option<u64>; 4]],
) {
  let shift = u32::from(view.low_bit & 63);
  for (idxs, dst) in idx_chunks.iter().zip(out_chunks.iter_mut()) {
    let mut hi_arr = [0u64; 4];
    let mut lo_arr = [0u64; 4];
    let mut valid = [false; 4];
    for k in 0..4 {
      let idx = idxs[k];
      if idx < view.len {
        let pos = view.select1(idx);
        hi_arr[k] = (pos - idx) as u64;
        lo_arr[k] = lower_get(view.lower, idx, view.low_bit);
        valid[k] = true;
      }
    }
    let hi_v = u64x4::load_array_ref(simd, &hi_arr);
    let lo_v = u64x4::load_array_ref(simd, &lo_arr);
    let mut vals = [0u64; 4];
    ((hi_v << shift) | lo_v).store_array(&mut vals);
    for k in 0..4 {
      dst[k] = if valid[k] { Some(vals[k]) } else { None };
    }
  }
}

/// Reconstructs 4-element query chunks using a single `fearless_simd` level detection and dispatch.
#[inline]
pub(crate) fn get_batch_chunks(
  view: &EliasFanoRef<'_>,
  idx_chunks: &[[usize; 4]],
  out_chunks: &mut [[Option<u64>; 4]],
) {
  let level = simd_level();
  dispatch!(level, simd => get_batch_impl(simd, view, idx_chunks, out_chunks));
}

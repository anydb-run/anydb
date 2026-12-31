//! Safe portable SIMD helpers and software prefetching for batch hash mixing.

#[cfg(target_arch = "aarch64")]
use core::arch::asm;
#[cfg(all(target_arch = "x86", target_feature = "sse"))]
use core::arch::x86::{_MM_HINT_T0, _mm_prefetch};
#[cfg(all(target_arch = "x86_64", target_feature = "sse"))]
use core::arch::x86_64::{_MM_HINT_T0, _mm_prefetch};
#[cfg(any(
  all(
    any(target_arch = "x86", target_arch = "x86_64"),
    target_feature = "sse"
  ),
  target_arch = "aarch64"
))]
use core::ptr::from_ref;

use fearless_simd::{Level, Simd, SimdBase, dispatch, u64x4};

use crate::{
  PtrMphRef,
  hash::{MIX_A, MIX_B, MIX_C, MIX_C2, mix64, reduce_slot, slot_mix},
};

/// Issues a non-faulting L1 data-cache prefetch hint for `pilot_li[idx]`.
#[inline(always)]
pub(crate) fn prefetch_pilot(pilot_li: &[u8], idx: usize) {
  #[cfg(all(
    any(target_arch = "x86", target_arch = "x86_64"),
    target_feature = "sse"
  ))]
  if let Some(byte_ref) = pilot_li.get(idx) {
    let ptr = from_ref(byte_ref).cast::<i8>();
    // SAFETY: `byte_ref` points to a valid element inside `pilot_li` and `_mm_prefetch` is a non-faulting hint.
    unsafe { _mm_prefetch(ptr, _MM_HINT_T0) };
  }
  #[cfg(target_arch = "aarch64")]
  if let Some(byte_ref) = pilot_li.get(idx) {
    let ptr = from_ref(byte_ref);
    // SAFETY: `byte_ref` points to a valid element inside `pilot_li` and `prfm pldl1keep` is a non-faulting hint.
    unsafe {
      asm!(
        "prfm pldl1keep, [{ptr}]",
        ptr = in(reg) ptr,
        options(nostack, readonly, preserves_flags),
      );
    }
  }
  #[cfg(not(any(
    all(
      any(target_arch = "x86", target_arch = "x86_64"),
      target_feature = "sse"
    ),
    target_arch = "aarch64"
  )))]
  let _ = (pilot_li, idx);
}

/// Returns the active `fearless_simd` dispatch level.
///
/// Uses runtime feature detection under `std` and the static target baseline
/// in `no_std` builds.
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
fn mix64_4_impl<S: Simd>(simd: S, raw: &[u64; 4], seed: u64) -> [u64; 4] {
  let mut x = u64x4::load_array_ref(simd, raw) ^ seed;
  x ^= x >> 30;
  x *= MIX_A;
  x ^= x >> 27;
  x *= MIX_B;
  x ^= x >> 31;
  let mut out = [0u64; 4];
  x.store_array(&mut out);
  out
}

#[inline(always)]
fn slot_mix_4_impl<S: Simd>(simd: S, hash: &[u64; 4], pilot: &[u64; 4]) -> [u64; 4] {
  let h = u64x4::load_array_ref(simd, hash);
  let hp = u64x4::load_array_ref(simd, pilot) * MIX_C;
  let mixed = (h ^ hp) * MIX_C2;
  let mut out = [0u64; 4];
  mixed.store_array(&mut out);
  out
}

#[inline(always)]
fn index_batch_window_impl<S: Simd, const W: usize>(
  simd: S,
  table: &PtrMphRef<'_>,
  hash_li: &[u64],
  out: &mut [usize],
) {
  let count = hash_li.len().min(out.len());
  if count == 0 || W == 0 {
    return;
  }

  // Scratch buffers live outside the window loop so each window reuses them without re-initialization.
  let mut h_buf = [0u64; W];
  let mut bucket_buf = [0usize; W];
  let mut pilot_buf = [0u64; W];

  let mut off = 0usize;
  while off < count {
    let win_len = (count - off).min(W);
    let win_hashes = &hash_li[off..off + win_len];
    let win_out = &mut out[off..off + win_len];

    // Stage 1: mix hashes, map buckets, and prefetch all pilot bytes for this window.
    let (raw_chunks, raw_rem) = win_hashes.as_chunks::<4>();
    let mut pos = 0usize;
    for raw_chunk in raw_chunks {
      let h4 = mix64_4_impl(simd, raw_chunk, table.seed);
      for k in 0..4 {
        let bucket = table.bucket_fn.bucket(h4[k]);
        prefetch_pilot(table.pilot_li, bucket);
        h_buf[pos + k] = h4[k];
        bucket_buf[pos + k] = bucket;
      }
      pos += 4;
    }
    for &raw in raw_rem {
      let h = mix64(raw ^ table.seed);
      let bucket = table.bucket_fn.bucket(h);
      prefetch_pilot(table.pilot_li, bucket);
      h_buf[pos] = h;
      bucket_buf[pos] = bucket;
      pos += 1;
    }

    // Stage 2: gather prefetched pilots, derive slots with SIMD, and remap overflows.
    for k in 0..win_len {
      pilot_buf[k] = table.pilot_li[bucket_buf[k]] as u64;
    }

    let (h_chunks, _) = h_buf[..win_len].as_chunks::<4>();
    let (p_chunks, _) = pilot_buf[..win_len].as_chunks::<4>();
    let (out_chunks, out_rem) = win_out.as_chunks_mut::<4>();
    for ((h4, p4), dst4) in h_chunks
      .iter()
      .zip(p_chunks.iter())
      .zip(out_chunks.iter_mut())
    {
      let mixed4 = slot_mix_4_impl(simd, h4, p4);
      for k in 0..4 {
        let slot = reduce_slot(mixed4[k], table.slot_count);
        dst4[k] = table.remap_slot(slot);
      }
    }

    let base = out_chunks.len() * 4;
    for (k, dst) in out_rem.iter_mut().enumerate() {
      let idx = base + k;
      let mixed = slot_mix(h_buf[idx], pilot_buf[idx] as u8);
      let slot = reduce_slot(mixed, table.slot_count);
      *dst = table.remap_slot(slot);
    }

    off += win_len;
  }
}

/// Processes `hash_li` into `out` using a `W`-entry software prefetch window and single SIMD dispatch.
#[inline]
pub(crate) fn index_batch_window<const W: usize>(
  table: &PtrMphRef<'_>,
  hash_li: &[u64],
  out: &mut [usize],
) {
  let level = simd_level();
  dispatch!(level, simd => index_batch_window_impl::<_, W>(simd, table, hash_li, out));
}

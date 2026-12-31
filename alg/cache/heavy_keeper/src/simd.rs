//! Portable safe SIMD kernels powered by `fearless_simd`.

use fearless_simd::{Select, Simd, SimdBase, dispatch, u32x8};

#[inline(always)]
pub(crate) fn simd_level() -> fearless_simd::Level {
  #[cfg(feature = "std")]
  {
    fearless_simd::Level::new()
  }
  #[cfg(not(feature = "std"))]
  {
    fearless_simd::Level::baseline()
  }
}

/// Mixes a 64-bit hash into a base offset, odd row stride, and 32-bit fingerprint.
#[inline(always)]
pub(crate) const fn mix_hash(hash: u64) -> (u64, u64, u32) {
  let h1 = hash;
  let h2 = hash.wrapping_mul(0x9E37_79B9_7F4A_7C15).rotate_left(31) | 1;
  let fp = ((h1 ^ (h1 >> 32)).wrapping_mul(0x85EB_CA6B_C2B2_AE35) >> 32) as u32;
  (h1, h2, fp)
}

/// Read-only view of the structure-of-arrays bucket table.
#[derive(Clone, Copy)]
pub(crate) struct Table<'a> {
  pub(crate) fp_li: &'a [u32],
  pub(crate) count_li: &'a [u32],
  pub(crate) width: usize,
  pub(crate) depth: usize,
  pub(crate) width_mask: usize,
}

#[inline(always)]
pub(crate) fn estimate_one(table: Table<'_>, hash: u64) -> u32 {
  let (mut cur_h, step, fp) = mix_hash(hash);
  let mut best = 0u32;
  for row in 0..table.depth {
    let idx = row * table.width + (cur_h as usize & table.width_mask);
    cur_h = cur_h.wrapping_add(step);
    let cnt = table.count_li[idx];
    if cnt != 0 && table.fp_li[idx] == fp && cnt > best {
      best = cnt;
    }
  }
  best
}

#[inline(always)]
fn decay_half_impl<S: Simd>(simd: S, count_li: &mut [u32]) {
  let (chunk_li, tail_li) = count_li.as_chunks_mut::<8>();
  for chunk in chunk_li {
    let v = u32x8::load_array_ref(simd, chunk);
    (v >> 1).store_array(chunk);
  }
  for c in tail_li {
    *c >>= 1;
  }
}

pub(crate) fn decay_half_simd(count_li: &mut [u32]) {
  if count_li.len() < 8 {
    decay_half_scalar(count_li);
    return;
  }
  let level = simd_level();
  dispatch!(level, simd => decay_half_impl(simd, count_li));
}

pub(crate) fn decay_half_scalar(count_li: &mut [u32]) {
  for c in count_li {
    *c >>= 1;
  }
}

#[inline(always)]
fn estimate_batch_impl<S: Simd>(simd: S, table: Table<'_>, hash_li: &[u64], out_li: &mut [u32]) {
  let zero = u32x8::splat(simd, 0);
  let (hash_chunk_li, hash_tail_li) = hash_li.as_chunks::<8>();
  let (out_chunk_li, out_tail_li) = out_li.as_chunks_mut::<8>();

  for (src, dst) in hash_chunk_li.iter().zip(out_chunk_li.iter_mut()) {
    let mut cur_h = [0u64; 8];
    let mut step = [0u64; 8];
    let mut fp_arr = [0u32; 8];

    for i in 0..8 {
      let (h1, h2, fp) = mix_hash(src[i]);
      cur_h[i] = h1;
      step[i] = h2;
      fp_arr[i] = fp;
    }

    let target_fp = u32x8::load_array(simd, fp_arr);
    let mut best = zero;

    for row in 0..table.depth {
      let base = row * table.width;
      let mut row_fp = [0u32; 8];
      let mut row_cnt = [0u32; 8];
      for i in 0..8 {
        let idx = base + (cur_h[i] as usize & table.width_mask);
        cur_h[i] = cur_h[i].wrapping_add(step[i]);
        row_fp[i] = table.fp_li[idx];
        row_cnt[i] = table.count_li[idx];
      }
      let fp_v = u32x8::load_array(simd, row_fp);
      let cnt_v = u32x8::load_array(simd, row_cnt);
      let matched = fp_v.simd_eq(target_fp).select(cnt_v, zero);
      best = best.max(matched);
    }

    best.store_array(dst);
  }

  for (dst, &hash) in out_tail_li.iter_mut().zip(hash_tail_li) {
    *dst = estimate_one(table, hash);
  }
}

pub(crate) fn estimate_batch_simd(table: Table<'_>, hash_li: &[u64], out_li: &mut [u32]) {
  let len = hash_li.len().min(out_li.len());
  let hash_li = &hash_li[..len];
  let out_li = &mut out_li[..len];

  if len < 8 {
    for (dst, &hash) in out_li.iter_mut().zip(hash_li) {
      *dst = estimate_one(table, hash);
    }
    return;
  }

  let level = simd_level();
  dispatch!(level, simd => estimate_batch_impl(simd, table, hash_li, out_li));
}

//! Window-level EC parity recomputation and CRC32C-assisted silent-corruption localization.

use core::mem::swap;

use anydb_obj_common::next_k_subset;
use anydb_spi_obj::{ObjErr, ObjStore, RangeSpec};
use crc32c_simd::Crc32cHasher;
use ec_stripe::{EcCodec, EcProfile};

use crate::{
  budget::{BudgetClock, HealBudget, IoPressureHook},
  error::{HealErr, HealResult},
  heal::{WindowHealReq, join_bounded_window, obj_err},
};

const MAX_SUBSET_TRIALS: usize = 256;

/// Outcome of parity/CRC verification over one scanned shard window.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum WindowCheck {
  /// All present shards agree on one consistent codeword.
  Consistent,
  /// Silent corruption was uniquely localized and newly flagged in `bad`.
  CorruptMarked(usize),
  /// Parity mismatch was detected, but this window alone cannot pinpoint the bad slot(s).
  Ambiguous,
}

/// Parameters controlling verification of a single scanned shard window.
#[derive(Debug, Clone, Copy)]
pub(super) struct WindowCheckOpt {
  pub(super) win_orig_len: usize,
  pub(super) expected_crc: Option<u32>,
  pub(super) is_single_window: bool,
}

/// Parameters controlling multi-window CRC32C subset resolution after an ambiguous scan.
#[derive(Debug, Clone, Copy)]
pub(super) struct AmbiguousResolveCtx<'a> {
  pub(super) expected_crc: u32,
  pub(super) total_shard_len: u64,
  pub(super) window_shard_step: u64,
  pub(super) max_inflight: usize,
  pub(super) offline_mask: &'a [bool],
}

/// Computes the logical payload byte length encoded by the shard window `[off, off + win_len)`.
pub(super) fn window_orig_len(
  profile: EcProfile,
  orig_len: u64,
  off: u64,
  win_len: u64,
) -> HealResult<usize> {
  let unit = profile.shard_stripe_byte() as u64;
  let stripe_byte = u64::from(profile.stripe_byte);
  let win_orig_max = orig_len.saturating_sub((off / unit).saturating_mul(stripe_byte));
  usize::try_from(win_orig_max.min(win_len.div_ceil(unit).saturating_mul(stripe_byte)))
    .map_err(|_| HealErr::Ec("window length overflow".into()))
}

fn reconstruct_from_subset(
  codec: &EcCodec,
  shards: &mut [Option<Vec<u8>>],
  work: &mut [Option<Vec<u8>>],
  subset: &[usize],
  win_orig_len: usize,
) -> HealResult<()> {
  for slot in work.iter_mut() {
    *slot = None;
  }
  for &idx in subset {
    work[idx] = shards[idx].take();
  }
  let res = codec
    .reconstruct_shards(work, win_orig_len)
    .map_err(|e| HealErr::Ec(e.to_string().into()));
  for &idx in subset {
    shards[idx] = work[idx].take();
  }
  res
}

fn agree_mask_and_count(
  shards: &[Option<Vec<u8>>],
  work: &[Option<Vec<u8>>],
  subset: &[usize],
  mask: &mut [bool],
) -> usize {
  mask.fill(false);
  let mut agree = 0_usize;
  for &idx in subset {
    mask[idx] = true;
    agree += 1;
  }
  for (idx, (actual, expected)) in shards.iter().zip(work.iter()).enumerate() {
    if mask[idx] {
      continue;
    }
    if let (Some(a), Some(e)) = (actual, expected)
      && a == e
    {
      mask[idx] = true;
      agree += 1;
    }
  }
  agree
}

fn same_codeword(a: &[bool], b: &[bool], data_cnt: usize) -> bool {
  a.iter().zip(b).filter(|&(&x, &y)| x && y).count() >= data_cnt
}

fn mark_disagreeing(
  shards: &[Option<Vec<u8>>],
  work: &[Option<Vec<u8>>],
  subset: &[usize],
  present: &[usize],
  bad: &mut [bool],
) -> usize {
  let mut marked = 0_usize;
  for &idx in present {
    if subset.contains(&idx) {
      continue;
    }
    if let (Some(a), Some(e)) = (&shards[idx], &work[idx])
      && a != e
      && !bad[idx]
    {
      bad[idx] = true;
      marked += 1;
    }
  }
  marked
}

fn shard_buf<'a>(
  shards: &'a [Option<Vec<u8>>],
  work: &'a [Option<Vec<u8>>],
  subset: &[usize],
  idx: usize,
) -> Option<&'a [u8]> {
  if subset.contains(&idx) {
    shards.get(idx).and_then(Option::as_deref)
  } else {
    work.get(idx).and_then(Option::as_deref)
  }
}

fn tail_padding_is_zero(
  profile: EcProfile,
  shards: &[Option<Vec<u8>>],
  work: &[Option<Vec<u8>>],
  subset: &[usize],
  win_orig_len: usize,
) -> bool {
  if win_orig_len == 0 {
    return true;
  }
  let k = usize::from(profile.data_cnt);
  let unit = profile.shard_stripe_byte();
  let stripe_len = profile.stripe_byte as usize;
  let last_s = win_orig_len.div_ceil(stripe_len) - 1;
  let tail_unit = profile.tail_shard_stripe_byte(win_orig_len as u64);
  let src_base = last_s * stripe_len;
  let dst_off = last_s * unit;
  for d in 0..k {
    let start = src_base + d * tail_unit;
    let filled = if start >= win_orig_len {
      0
    } else {
      (win_orig_len - start).min(tail_unit)
    };
    if filled >= tail_unit {
      continue;
    }
    let Some(buf) = shard_buf(shards, work, subset, d) else {
      return false;
    };
    let Some(pad) = buf.get(dst_off + filled..dst_off + tail_unit) else {
      return false;
    };
    if pad.iter().any(|&b| b != 0) {
      return false;
    }
  }
  true
}

fn hash_window_data(
  profile: EcProfile,
  shards: &[Option<Vec<u8>>],
  work: &[Option<Vec<u8>>],
  subset: &[usize],
  win_orig_len: usize,
  hasher: &mut Crc32cHasher,
) {
  if win_orig_len == 0 {
    return;
  }
  let k = usize::from(profile.data_cnt);
  let unit = profile.shard_stripe_byte();
  let stripe_len = profile.stripe_byte as usize;
  let tail_unit = profile.tail_shard_stripe_byte(win_orig_len as u64);
  let stripe_cnt = win_orig_len.div_ceil(stripe_len);
  for s in 0..stripe_cnt {
    let step = if s + 1 == stripe_cnt { tail_unit } else { unit };
    let src_off = s * unit;
    let base = s * stripe_len;
    for d in 0..k {
      let pos = base + d * step;
      if pos >= win_orig_len {
        return;
      }
      let copy_len = (win_orig_len - pos).min(step);
      if let Some(bytes) =
        shard_buf(shards, work, subset, d).and_then(|b| b.get(src_off..src_off + copy_len))
      {
        hasher.update(bytes);
      }
    }
  }
}

fn subset_has_all_data(subset: &[usize], data_cnt: usize) -> bool {
  (0..data_cnt).all(|d| subset.contains(&d))
}

fn search_majority_subset(
  codec: &EcCodec,
  shards: &mut [Option<Vec<u8>>],
  work: &mut [Option<Vec<u8>>],
  present: &[usize],
  win_orig_len: usize,
) -> HealResult<Option<Vec<usize>>> {
  let data_cnt = usize::from(codec.profile().data_cnt);
  let base_sub = &present[..data_cnt];
  let mut best_mask = vec![false; shards.len()];
  let mut best_agree = agree_mask_and_count(shards, work, base_sub, &mut best_mask);
  if 2 * best_agree >= present.len() + data_cnt {
    return Ok(Some(base_sub.to_vec()));
  }

  let mut best_sub = base_sub.to_vec();
  let mut second_best = 0_usize;
  let mut combo: Vec<usize> = (0..data_cnt).collect();
  let mut subset = vec![0_usize; data_cnt];
  let mut cand_mask = vec![false; shards.len()];
  let mut trial = 1_usize;

  while trial < MAX_SUBSET_TRIALS && next_k_subset(&mut combo, present.len()) {
    trial += 1;
    for (dst, &pos) in subset.iter_mut().zip(&combo) {
      *dst = present[pos];
    }
    reconstruct_from_subset(codec, shards, work, &subset, win_orig_len)?;
    let cand_agree = agree_mask_and_count(shards, work, &subset, &mut cand_mask);
    if same_codeword(&best_mask, &cand_mask, data_cnt) {
      continue;
    }
    if cand_agree > best_agree {
      second_best = best_agree;
      best_agree = cand_agree;
      best_sub.copy_from_slice(&subset);
      swap(&mut best_mask, &mut cand_mask);
      if 2 * best_agree >= present.len() + data_cnt {
        break;
      }
    } else if cand_agree > second_best {
      second_best = cand_agree;
    }
  }

  if best_agree > data_cnt && best_agree > second_best {
    reconstruct_from_subset(codec, shards, work, &best_sub, win_orig_len)?;
    Ok(Some(best_sub))
  } else {
    Ok(None)
  }
}

fn probe_single_window_crc(
  codec: &EcCodec,
  shards: &mut [Option<Vec<u8>>],
  work: &mut [Option<Vec<u8>>],
  opt: WindowCheckOpt,
  bad: &mut [bool],
  out_hasher: Option<&mut Crc32cHasher>,
) -> HealResult<usize> {
  let profile = codec.profile();
  let data_cnt = usize::from(profile.data_cnt);
  let Some(expected) = opt.expected_crc else {
    return Err(HealErr::Unrecoverable);
  };
  let present: Vec<usize> = shards
    .iter()
    .enumerate()
    .filter_map(|(i, s)| s.is_some().then_some(i))
    .collect();
  if present.len() < data_cnt {
    return Err(HealErr::Unrecoverable);
  }
  let mut combo: Vec<usize> = (0..data_cnt).collect();
  let mut subset = vec![0_usize; data_cnt];
  for _ in 0..MAX_SUBSET_TRIALS {
    for (dst, &pos) in subset.iter_mut().zip(&combo) {
      *dst = present[pos];
    }
    reconstruct_from_subset(codec, shards, work, &subset, opt.win_orig_len)?;
    if tail_padding_is_zero(profile, shards, work, &subset, opt.win_orig_len) {
      let mut hasher = Crc32cHasher::new();
      hash_window_data(
        profile,
        shards,
        work,
        &subset,
        opt.win_orig_len,
        &mut hasher,
      );
      if hasher.finalize() == expected {
        if let Some(dst) = out_hasher {
          *dst = hasher;
        }
        return Ok(mark_disagreeing(shards, work, &subset, &present, bad));
      }
    }
    if !next_k_subset(&mut combo, present.len()) {
      break;
    }
  }
  Err(HealErr::Unrecoverable)
}

/// Checks parity consistency across all present buffers in one window, localizing silent bad slots
/// via majority subset agreement (`>= K + 1`) or single-window CRC32C probing when available.
pub(super) fn verify_window_shards(
  codec: &EcCodec,
  shards: &mut [Option<Vec<u8>>],
  opt: WindowCheckOpt,
  bad: &mut [bool],
  hasher: Option<&mut Crc32cHasher>,
) -> HealResult<WindowCheck> {
  let profile = codec.profile();
  let data_cnt = usize::from(profile.data_cnt);
  let total = profile.total_cnt();
  let present: Vec<usize> = shards
    .iter()
    .enumerate()
    .filter_map(|(i, s)| s.is_some().then_some(i))
    .collect();
  if present.len() < data_cnt {
    return Ok(WindowCheck::Consistent);
  }

  let mut work = vec![None; total];
  let base_sub = &present[..data_cnt];
  if present.len() == data_cnt {
    if let Some(h) = hasher {
      if !subset_has_all_data(base_sub, data_cnt) {
        reconstruct_from_subset(codec, shards, &mut work, base_sub, opt.win_orig_len)?;
      }
      hash_window_data(profile, shards, &work, base_sub, opt.win_orig_len, h);
    }
    return Ok(WindowCheck::Consistent);
  }

  reconstruct_from_subset(codec, shards, &mut work, base_sub, opt.win_orig_len)?;
  let mut mask = vec![false; total];
  let agree = agree_mask_and_count(shards, &work, base_sub, &mut mask);
  if agree == present.len() {
    if let Some(h) = hasher {
      hash_window_data(profile, shards, &work, base_sub, opt.win_orig_len, h);
    }
    return Ok(WindowCheck::Consistent);
  }

  if present.len() >= data_cnt + 2
    && let Some(best_sub) =
      search_majority_subset(codec, shards, &mut work, &present, opt.win_orig_len)?
  {
    let marked = mark_disagreeing(shards, &work, &best_sub, &present, bad);
    if let Some(h) = hasher {
      hash_window_data(profile, shards, &work, &best_sub, opt.win_orig_len, h);
    }
    return Ok(WindowCheck::CorruptMarked(marked));
  }

  if opt.is_single_window && opt.expected_crc.is_some() {
    let marked = probe_single_window_crc(codec, shards, &mut work, opt, bad, hasher)?;
    return Ok(WindowCheck::CorruptMarked(marked));
  }

  Ok(WindowCheck::Ambiguous)
}

async fn read_subset_window<S: ObjStore>(
  req: &WindowHealReq<'_, S>,
  indices: &[usize],
  spec: RangeSpec,
  max_inflight: usize,
  total: usize,
) -> HealResult<(Vec<Option<Vec<u8>>>, Vec<usize>)> {
  let read_res = join_bounded_window(
    indices
      .iter()
      .map(|&idx| req.drive_li[idx].range_read(&req.shard_key_li[idx], spec)),
    max_inflight,
  )
  .await;
  let mut shards = vec![None; total];
  let mut failed = Vec::new();
  for (&idx, res) in indices.iter().zip(read_res) {
    match res {
      Ok(bytes) if bytes.len() == spec.len as usize => shards[idx] = Some(bytes),
      Ok(_) | Err(ObjErr::Corrupt { .. } | ObjErr::NotFound | ObjErr::InvalidRange) => {
        failed.push(idx);
      }
      Err(err) => return Err(obj_err(err)),
    }
  }
  Ok((shards, failed))
}

async fn confirm_excluded_against_subset<S: ObjStore>(
  codec: &EcCodec,
  req: &WindowHealReq<'_, S>,
  ctx: AmbiguousResolveCtx<'_>,
  good_sub: &[usize],
  bad: &mut [bool],
) -> HealResult<usize> {
  let profile = codec.profile();
  let total = profile.total_cnt();
  let candidates: Vec<usize> = (0..total)
    .filter(|&idx| !ctx.offline_mask[idx] && !bad[idx])
    .collect();
  let mut work = vec![None; total];
  let mut marked = 0_usize;
  let mut off = 0_u64;
  while off < ctx.total_shard_len {
    let win_len = (ctx.total_shard_len - off).min(ctx.window_shard_step);
    let len_u32 = u32::try_from(win_len).map_err(|_| HealErr::BudgetExceeded {
      limit: u64::from(u32::MAX),
      actual: win_len,
    })?;
    let win_orig = window_orig_len(profile, req.orig_len, off, win_len)?;
    let spec = RangeSpec { off, len: len_u32 };
    let (mut shards, failed) =
      read_subset_window(req, &candidates, spec, ctx.max_inflight, total).await?;
    if good_sub.iter().any(|idx| failed.contains(idx)) {
      return Err(HealErr::Unrecoverable);
    }
    for idx in failed {
      if !bad[idx] {
        bad[idx] = true;
        marked += 1;
      }
    }
    reconstruct_from_subset(codec, &mut shards, &mut work, good_sub, win_orig)?;
    let present: Vec<usize> = candidates
      .iter()
      .copied()
      .filter(|&idx| shards[idx].is_some())
      .collect();
    marked += mark_disagreeing(&shards, &work, good_sub, &present, bad);
    off = off.saturating_add(win_len);
  }
  Ok(marked)
}

/// Resolves an ambiguous multi-window silent corruption by streaming CRC32C across candidate
/// `K`-subsets (up to 256 trials) and then marking only excluded slots that actually disagree.
pub(super) async fn resolve_ambiguous_with_crc<S: ObjStore, P: IoPressureHook, C: BudgetClock>(
  codec: &EcCodec,
  req: &WindowHealReq<'_, S>,
  ctx: AmbiguousResolveCtx<'_>,
  bad: &mut [bool],
  budget: &mut HealBudget<P, C>,
) -> HealResult<usize> {
  let profile = codec.profile();
  let data_cnt = usize::from(profile.data_cnt);
  let total = profile.total_cnt();
  let candidates: Vec<usize> = (0..total)
    .filter(|&idx| !ctx.offline_mask[idx] && !bad[idx])
    .collect();
  if candidates.len() < data_cnt {
    return Err(HealErr::Unrecoverable);
  }

  let mut combo: Vec<usize> = (0..data_cnt).collect();
  let mut subset = vec![0_usize; data_cnt];
  let mut work = vec![None; total];
  let mut winning_sub: Option<Vec<usize>> = None;

  for _ in 0..MAX_SUBSET_TRIALS {
    for (dst, &pos) in subset.iter_mut().zip(&combo) {
      *dst = candidates[pos];
    }
    let all_data = subset_has_all_data(&subset, data_cnt);
    let mut hasher = Crc32cHasher::new();
    let mut ok = true;
    let mut off = 0_u64;
    while off < ctx.total_shard_len {
      let win_len = (ctx.total_shard_len - off).min(ctx.window_shard_step);
      let len_u32 = u32::try_from(win_len).map_err(|_| HealErr::BudgetExceeded {
        limit: u64::from(u32::MAX),
        actual: win_len,
      })?;
      let win_orig = window_orig_len(profile, req.orig_len, off, win_len)?;
      let spec = RangeSpec { off, len: len_u32 };
      let (mut shards, failed) =
        read_subset_window(req, &subset, spec, ctx.max_inflight, total).await?;
      if !failed.is_empty() {
        ok = false;
        break;
      }
      if !all_data {
        reconstruct_from_subset(codec, &mut shards, &mut work, &subset, win_orig)?;
      }
      if off + win_len == ctx.total_shard_len
        && !tail_padding_is_zero(profile, &shards, &work, &subset, win_orig)
      {
        ok = false;
        break;
      }
      hash_window_data(profile, &shards, &work, &subset, win_orig, &mut hasher);
      off = off.saturating_add(win_len);
      let _ = budget
        .pace_io_chunked(
          (subset.len() as u64).saturating_mul(win_len),
          ctx.window_shard_step,
        )
        .await;
    }
    if ok && hasher.finalize() == ctx.expected_crc {
      winning_sub = Some(subset.clone());
      break;
    }
    if !next_k_subset(&mut combo, candidates.len()) {
      break;
    }
  }

  let Some(good_sub) = winning_sub else {
    return Err(HealErr::Unrecoverable);
  };
  confirm_excluded_against_subset(codec, req, ctx, &good_sub, bad).await
}

//! Bounded-window scan, isolated staging, budgeted pacing, and streaming EC shard reconstruction.

mod stream;
mod verify;

use core::cell::RefCell;
use std::rc::Rc;

use anydb_spi_obj::{
  ChecksumAlg, ChecksumHasher, MAX_SMALL_OBJ_BYTE, ObjErr, ObjStore, ObjStreamStore, RangeSpec,
};
use crc32c_simd::Crc32cHasher;
use stream::{
  PauseResume, StageAbortCtx, abort_or_save_stage, combine_stage_err, finish_unrecoverable_stage,
  reconstruct_shard_window, save_resume_on_pause, save_resume_or_combine,
};
use verify::{
  AmbiguousResolveCtx, WindowCheck, WindowCheckOpt, resolve_ambiguous_with_crc,
  verify_window_shards, window_orig_len,
};

use super::{
  BitrotHealer, HealCheckpoint, HealDeduplicator, HealStats, WindowHealCfg, WindowHealReport,
  WindowHealReq, join_bounded_window, merge_bad, obj_err,
  state::{
    StagedPart, clear_resume_state, delete_key_pairs, delete_staged_parts, list_drive_stage,
    load_resume_state, partition_staged_parts, purge_obj_stage, put_isolated_stage_chunk,
    stage_key,
  },
};
use crate::{
  budget::{BudgetClock, BudgetExhausted, HealBudget, HealBudgetCfg, IoPressureHook},
  error::{HealErr, HealResult},
};

struct RebuildSpec<'a> {
  target_idx: usize,
  bad_set: Rc<RefCell<Vec<bool>>>,
  offline_mask: &'a [bool],
  total_shard_len: u64,
  window_shard_step: u64,
  window_cfg: WindowHealCfg,
  checksum_alg: ChecksumAlg,
  staged: &'a [StagedPart],
}

struct StreamRebuildState {
  off: u64,
  stage_cursor: usize,
  hasher: ChecksumHasher,
  err: Option<HealErr>,
}

#[derive(Clone, Copy)]
pub(super) struct WindowPassOpt<'a> {
  pub(super) enforce_entry_budget: bool,
  pub(super) count_obj_on_complete: bool,
  pub(super) drive_online: &'a [bool],
}

fn check_solvable(bad_mask: &[bool], offline_mask: &[bool], data_cnt: usize) -> HealResult<()> {
  let confirmed_bad = bad_mask
    .iter()
    .zip(offline_mask)
    .filter(|&(&bad, &off)| bad && !off)
    .count();
  if bad_mask.len().saturating_sub(confirmed_bad) < data_cnt {
    return Err(HealErr::Unrecoverable);
  }
  let online_healthy = bad_mask
    .iter()
    .zip(offline_mask)
    .filter(|&(&bad, &off)| !bad && !off)
    .count();
  if online_healthy < data_cnt {
    return Err(HealErr::Obj("insufficient online healthy drives".into()));
  }
  Ok(())
}

fn combine_masks(a: &[bool], b: &[bool]) -> Vec<bool> {
  a.iter().zip(b).map(|(&x, &y)| x || y).collect()
}

pub(super) fn build_report<P: IoPressureHook, C: BudgetClock>(
  stats: HealStats,
  checkpoint: HealCheckpoint,
  budget: &mut HealBudget<P, C>,
) -> WindowHealReport {
  let exhausted_reason = budget.check_exhausted();
  WindowHealReport {
    stats,
    checkpoint,
    budget_remaining_byte: budget.remaining_rebuild_byte(),
    budget_exhausted: exhausted_reason.is_some(),
    exhausted_reason,
  }
}

fn done_checkpoint(total_shard_len: u64, total: usize) -> HealCheckpoint {
  HealCheckpoint {
    scan_shard_off: total_shard_len,
    rebuild_shard_off: total_shard_len,
    total_shard_len,
    next_target_idx: total,
    remaining_bad_shard: 0,
    scan_completed: true,
    completed: true,
    paused_reason: None,
  }
}

impl BitrotHealer {
  /// Verifies and reconstructs a large EC object in bounded stripe windows with
  /// concurrency capping (`max_inflight`), generation deduplication, and batch resumption.
  ///
  /// Intermediate staging chunks and resume progress are isolated onto healthy non-target
  /// drives and cleaned independently per confirmed healthy drive.
  pub async fn heal_object_windowed<S: ObjStore + ObjStreamStore>(
    &self,
    req: &mut WindowHealReq<'_, S>,
    window_cfg: WindowHealCfg,
    dedup: &mut HealDeduplicator,
  ) -> HealResult<HealStats> {
    let mut budget = HealBudget::new(HealBudgetCfg {
      max_byte_per_pass: window_cfg.max_byte_per_pass,
      yield_on_pressure: false,
      ..HealBudgetCfg::default()
    });
    let report = self
      .heal_windowed_inner(
        req,
        window_cfg,
        dedup,
        &mut budget,
        WindowPassOpt {
          enforce_entry_budget: false,
          count_obj_on_complete: false,
          drive_online: &[],
        },
      )
      .await?;
    Ok(report.stats)
  }

  /// Verifies and reconstructs an EC object/chunk using a shared cross-object/cross-chunk [`HealBudget`].
  ///
  /// Returns both repair stats and an explicit [`HealCheckpoint`] plus remaining budget status so
  /// interrupted large-object repairs resume from the exact checkpoint across passes.
  pub async fn heal_object_windowed_with_budget<
    S: ObjStore + ObjStreamStore,
    P: IoPressureHook,
    C: BudgetClock,
  >(
    &self,
    req: &mut WindowHealReq<'_, S>,
    window_cfg: WindowHealCfg,
    dedup: &mut HealDeduplicator,
    budget: &mut HealBudget<P, C>,
  ) -> HealResult<WindowHealReport> {
    self
      .heal_windowed_inner(
        req,
        window_cfg,
        dedup,
        budget,
        WindowPassOpt {
          enforce_entry_budget: true,
          count_obj_on_complete: true,
          drive_online: &[],
        },
      )
      .await
  }

  pub(super) async fn heal_windowed_inner<
    S: ObjStore + ObjStreamStore,
    P: IoPressureHook,
    C: BudgetClock,
  >(
    &self,
    req: &mut WindowHealReq<'_, S>,
    window_cfg: WindowHealCfg,
    dedup: &mut HealDeduplicator,
    budget: &mut HealBudget<P, C>,
    opt: WindowPassOpt<'_>,
  ) -> HealResult<WindowHealReport> {
    let profile = self.codec.profile();
    let total = profile.total_cnt();
    if req.drive_li.len() != total
      || req.shard_key_li.len() != total
      || (!opt.drive_online.is_empty() && opt.drive_online.len() != total)
    {
      return Err(HealErr::Ec(Box::from("drive/shard count mismatch")));
    }
    let offline_mask: Vec<bool> = (0..total)
      .map(|idx| !opt.drive_online.get(idx).copied().unwrap_or(true))
      .collect();
    let has_offline = offline_mask.iter().any(|&o| o);

    let total_shard_len = profile.shard_len(req.orig_len);
    let dedup_key = req.shard_key_li[0].as_str();
    if dedup.contains(dedup_key, req.generation) {
      let stats = HealStats {
        deduplicated: true,
        ..HealStats::default()
      };
      return Ok(build_report(
        stats,
        done_checkpoint(total_shard_len, total),
        budget,
      ));
    }

    if opt.enforce_entry_budget
      && let Some(reason) = if req.resume_shard_off > 0 && req.resume_shard_off >= total_shard_len {
        budget.check_rebuild_exhausted()
      } else {
        budget.check_exhausted()
      }
    {
      let stats = HealStats {
        paused_for_budget: true,
        ..HealStats::default()
      };
      let ckpt = HealCheckpoint {
        scan_shard_off: req.resume_shard_off.min(total_shard_len),
        rebuild_shard_off: 0,
        total_shard_len,
        next_target_idx: 0,
        remaining_bad_shard: 0,
        scan_completed: req.resume_shard_off >= total_shard_len,
        completed: false,
        paused_reason: Some(reason),
      };
      return Ok(build_report(stats, ckpt, budget));
    }

    let unit = profile.shard_stripe_byte() as u64;
    let stripe_byte = u64::from(profile.stripe_byte);
    let max_window_stripes = ((MAX_SMALL_OBJ_BYTE as u64) / unit).max(1);
    let window_stripes = (window_cfg.stripe_window_byte as u64 / stripe_byte)
      .max(1)
      .min(max_window_stripes);
    let window_shard_step = window_stripes.saturating_mul(unit).max(1);
    let data_cnt = usize::from(profile.data_cnt);

    let mut stats = HealStats::default();
    let bad_set = Rc::new(RefCell::new(vec![false; total]));
    let mut src_checksum_alg: Option<ChecksumAlg> = None;

    let (drive_li, key_li, generation) = (req.drive_li, req.shard_key_li, req.generation);
    let online_probe: Vec<usize> = (0..total).filter(|&idx| !offline_mask[idx]).collect();
    let probe_res = join_bounded_window(
      online_probe.iter().map(|&idx| async move {
        let head = drive_li[idx].head(&key_li[idx]).await;
        let head_bad = !matches!(head, Ok(ref m) if m.size_byte == total_shard_len);
        let probe = list_drive_stage(&drive_li[idx], idx, generation, key_li, head_bad).await?;
        Ok::<_, HealErr>((idx, head, probe))
      }),
      window_cfg.max_inflight,
    )
    .await;
    let (mut raw_parts, mut orphan_keys, mut state_keys) = (Vec::new(), Vec::new(), Vec::new());
    for res in probe_res {
      let (idx, head, probe) = res?;
      match head {
        Ok(meta) if meta.size_byte == total_shard_len => {
          src_checksum_alg.get_or_insert(meta.checksum.alg);
        }
        Ok(_) | Err(ObjErr::Corrupt { .. } | ObjErr::NotFound) => bad_set.borrow_mut()[idx] = true,
        Err(err) => return Err(obj_err(err)),
      }
      raw_parts.extend(probe.raw_parts);
      orphan_keys.extend(probe.orphan_keys);
      state_keys.extend(probe.state_keys);
    }

    let stage_ctx = StageAbortCtx {
      drive_li,
      offline_mask: &offline_mask,
      generation,
      key0: &key_li[0],
      has_stage: !raw_parts.is_empty() || !orphan_keys.is_empty() || !state_keys.is_empty(),
    };
    let mut bad_snapshot = bad_set.borrow().clone();
    let (persisted_off, resume_seq, persisted_crc_state) =
      load_resume_state(drive_li, &state_keys, &mut bad_snapshot).await?;
    let next_seq = resume_seq.saturating_add(1);
    let (sol_init, mut confirmed_bad) = {
      let mut guard = bad_set.borrow_mut();
      merge_bad(&mut guard, &bad_snapshot);
      for (b, &off_drive) in guard.iter_mut().zip(&offline_mask) {
        if off_drive {
          *b = false;
        }
      }
      (
        check_solvable(&guard, &offline_mask, data_cnt),
        guard.clone(),
      )
    };
    if let Err(err) = sol_init {
      return Err(finish_unrecoverable_stage(&stage_ctx, err).await);
    }
    let mut off = req.resume_shard_off.max(persisted_off).min(total_shard_len);
    let (mut scan_hasher, scan_crc_incomplete) = match req.stored_crc32c {
      Some(_) if off == 0 => (Some(Crc32cHasher::new()), false),
      Some(_) if persisted_off == off => match persisted_crc_state {
        Some(crc) => (Some(Crc32cHasher::from_crc(crc)), false),
        None => (None, true),
      },
      Some(_) => (None, true),
      None => (None, false),
    };
    let mut resolved_by_crc_probe = false;
    let mut had_ambiguous = false;
    let mut ambiguous_off: Option<u64> = None;

    while off < total_shard_len {
      if budget.is_scan_exhausted() {
        let cur_bad = bad_set.borrow().clone();
        let bad_cnt = cur_bad.iter().filter(|&&b| b).count();
        stats.corrupt_or_missing = bad_cnt;
        stats.paused_for_budget = true;
        let pause_off = ambiguous_off.unwrap_or(off);
        let save_crc = (!had_ambiguous && ambiguous_off.is_none())
          .then(|| scan_hasher.as_ref().map(Crc32cHasher::finalize))
          .flatten();
        save_resume_on_pause(
          req,
          PauseResume {
            seq: next_seq,
            scan_off: pause_off,
            cur_bad: &cur_bad,
            prev_bad: &bad_snapshot,
            offline_mask: &offline_mask,
            scan_crc_state: save_crc,
          },
        )
        .await?;
        let reason = budget
          .exhausted_reason()
          .unwrap_or(BudgetExhausted::ScanByteLimit);
        let ckpt = HealCheckpoint {
          scan_shard_off: pause_off,
          rebuild_shard_off: 0,
          total_shard_len,
          next_target_idx: cur_bad.iter().position(|&b| b).unwrap_or(total),
          remaining_bad_shard: bad_cnt,
          scan_completed: false,
          completed: false,
          paused_reason: Some(reason),
        };
        return Ok(build_report(stats, ckpt, budget));
      }

      let win_len = (total_shard_len - off).min(window_shard_step);
      let win_len_u32 = u32::try_from(win_len).map_err(|_| HealErr::BudgetExceeded {
        limit: u64::from(u32::MAX),
        actual: win_len,
      })?;
      let win_orig = window_orig_len(profile, req.orig_len, off, win_len)?;
      let is_single_window = off == 0 && win_len == total_shard_len;
      let scan_indices: Vec<usize> = {
        let guard = bad_set.borrow();
        (0..total)
          .filter(|&idx| !offline_mask[idx] && !guard[idx])
          .collect()
      };
      let scan_spec = RangeSpec {
        off,
        len: win_len_u32,
      };
      let read_res = join_bounded_window(
        scan_indices
          .iter()
          .map(|&idx| req.drive_li[idx].range_read(&req.shard_key_li[idx], scan_spec)),
        window_cfg.max_inflight,
      )
      .await;
      let scan_cnt = scan_indices.len() as u64;
      let mut window_shards: Vec<Option<Vec<u8>>> = vec![None; total];
      let scan_sol: HealResult<()> = (|| {
        let mut guard = bad_set.borrow_mut();
        for (idx, res) in scan_indices.into_iter().zip(read_res) {
          stats.scanned += 1;
          match res {
            Ok(bytes) if bytes.len() == win_len as usize => window_shards[idx] = Some(bytes),
            Ok(_) | Err(ObjErr::Corrupt { .. } | ObjErr::NotFound | ObjErr::InvalidRange) => {
              guard[idx] = true;
              confirmed_bad[idx] = true;
            }
            Err(err) => return Err(obj_err(err)),
          }
        }
        check_solvable(&guard, &offline_mask, data_cnt)?;
        match verify_window_shards(
          &self.codec,
          &mut window_shards,
          WindowCheckOpt {
            win_orig_len: win_orig,
            expected_crc: req.stored_crc32c,
            is_single_window,
          },
          &mut guard,
          scan_hasher.as_mut(),
        )? {
          WindowCheck::Consistent => {}
          WindowCheck::CorruptMarked(marked) => {
            stats.silent_corrupt_detected = stats.silent_corrupt_detected.saturating_add(marked);
          }
          WindowCheck::Ambiguous => {
            had_ambiguous = true;
            ambiguous_off.get_or_insert(off);
            scan_hasher = None;
            stats.silent_corrupt_detected = stats.silent_corrupt_detected.saturating_add(1);
          }
        }
        check_solvable(&guard, &offline_mask, data_cnt)
      })();
      if let Err(err) = scan_sol {
        return Err(finish_unrecoverable_stage(&stage_ctx, err).await);
      }
      stats.windows_processed += 1;
      off = off.saturating_add(win_len);
      let scan_byte = scan_cnt.saturating_mul(win_len);
      budget.consume_scan(scan_byte);
      let _ = budget.pace_io_chunked(scan_byte, window_shard_step).await;
    }

    let crc_mismatch = !had_ambiguous
      && req.stored_crc32c.is_some()
      && scan_hasher
        .as_ref()
        .is_some_and(|h| Some(h.finalize()) != req.stored_crc32c);
    if crc_mismatch {
      stats.silent_corrupt_detected = stats.silent_corrupt_detected.saturating_add(1);
    }
    if had_ambiguous || crc_mismatch {
      let Some(expected_crc) = req.stored_crc32c else {
        return Err(finish_unrecoverable_stage(&stage_ctx, HealErr::Unrecoverable).await);
      };
      // Start from confirmed metadata/I/O failures so a fake majority codeword cannot hide a
      // healthy shard from CRC32C subset probing or leave it falsely flagged for rebuild.
      let mut bad_cur = if crc_mismatch {
        confirmed_bad.clone()
      } else {
        bad_set.borrow().clone()
      };
      let _ = resolve_ambiguous_with_crc(
        &self.codec,
        req,
        AmbiguousResolveCtx {
          expected_crc,
          total_shard_len,
          window_shard_step,
          max_inflight: window_cfg.max_inflight,
          offline_mask: &offline_mask,
        },
        &mut bad_cur,
        budget,
      )
      .await?;
      let amb_sol = {
        let mut guard = bad_set.borrow_mut();
        if crc_mismatch {
          *guard = bad_cur;
        } else {
          merge_bad(&mut guard, &bad_cur);
        }
        check_solvable(&guard, &offline_mask, data_cnt)
      };
      if let Err(err) = amb_sol {
        return Err(finish_unrecoverable_stage(&stage_ctx, err).await);
      }
      resolved_by_crc_probe = true;
      scan_hasher = None;
    }
    let post_scan_crc_state = scan_hasher.as_ref().map(Crc32cHasher::finalize);

    let mut observed_bad = bad_set.borrow().clone();
    let (staged_li, orphan_keys) =
      partition_staged_parts(total, &observed_bad, &offline_mask, raw_parts, orphan_keys);
    let init_unusable = combine_masks(&observed_bad, &offline_mask);
    // Clean orphan staging on confirmed healthy drives immediately, even while other drives need repair.
    let mut stage_cleanup_err = delete_key_pairs(drive_li, &init_unusable, &orphan_keys)
      .await
      .err();

    let min_unit = unit.min(total_shard_len);
    if observed_bad.iter().any(|&b| b)
      && total_shard_len > 0
      && budget.max_byte_per_pass() > 0
      && budget.max_byte_per_pass() < min_unit
    {
      return Err(
        save_resume_or_combine(
          req,
          HealErr::BudgetExceeded {
            limit: budget.max_byte_per_pass(),
            actual: min_unit,
          },
          PauseResume {
            seq: next_seq,
            scan_off: off,
            cur_bad: &observed_bad,
            prev_bad: &bad_snapshot,
            offline_mask: &offline_mask,
            scan_crc_state: post_scan_crc_state,
          },
        )
        .await,
      );
    }

    let rebuild_alg = src_checksum_alg.unwrap_or_default();
    let mut last_target_idx = observed_bad.iter().position(|&b| b).unwrap_or(total);
    let mut last_rebuild_off = staged_li.get(last_target_idx).map_or(0, |(_, len)| *len);
    let mut pause_hint: Option<BudgetExhausted> = None;

    while let Some(target_idx) = {
      let guard = bad_set.borrow();
      (0..total).find(|&idx| guard[idx])
    } {
      last_target_idx = target_idx;
      let (staged_parts, staged_len) = &staged_li[target_idx];
      last_rebuild_off = *staged_len;
      let remaining = total_shard_len.saturating_sub(*staged_len);
      if budget.check_rebuild_exhausted().is_some() {
        break;
      }
      let budget_left = budget.remaining_rebuild_byte();
      if budget_left < min_unit.min(remaining) {
        pause_hint = Some(BudgetExhausted::ByteLimit);
        break;
      }

      let use_stream = remaining <= budget_left && !budget.would_exceed_time_for(remaining);
      if use_stream {
        let spec = RebuildSpec {
          target_idx,
          bad_set: Rc::clone(&bad_set),
          offline_mask: &offline_mask,
          total_shard_len,
          window_shard_step,
          window_cfg,
          checksum_alg: rebuild_alg,
          staged: staged_parts,
        };
        let res = self.stream_rebuild_shard(req, &spec).await;
        merge_bad(&mut observed_bad, &bad_set.borrow());
        if let Err(err) = res {
          let cur_bad = bad_set.borrow().clone();
          return Err(
            abort_or_save_stage(
              self,
              req,
              err,
              PauseResume {
                seq: next_seq,
                scan_off: off,
                cur_bad: &cur_bad,
                prev_bad: &bad_snapshot,
                offline_mask: &offline_mask,
                scan_crc_state: post_scan_crc_state,
              },
            )
            .await,
          );
        }
        let del_res = delete_staged_parts(drive_li, &offline_mask, staged_parts).await;
        stage_cleanup_err = stage_cleanup_err.or(del_res.err());
        bad_set.borrow_mut()[target_idx] = false;
        last_rebuild_off = total_shard_len;
        stats.rebuilt_shard += 1;
        stats.bytes_rebuilt = stats.bytes_rebuilt.saturating_add(remaining);
        stats.rebuilt_obj = 1;
        budget.consume_rebuild(remaining);
        let _ = budget.pace_io_chunked(remaining, window_shard_step).await;
      } else {
        let time_cap = budget.max_byte_fitting_time();
        let avail = time_cap.map_or(budget_left, |tc| {
          if budget.rebuilt_byte() == 0 && budget.elapsed().is_zero() {
            budget_left.min(tc.max(min_unit.min(remaining)))
          } else {
            budget_left.min(tc)
          }
        });
        if avail < min_unit.min(remaining) {
          pause_hint = Some(if time_cap.is_some_and(|tc| tc < budget_left) {
            BudgetExhausted::TimeLimit
          } else {
            BudgetExhausted::ByteLimit
          });
          break;
        }
        let cap = (avail / unit)
          .saturating_mul(unit)
          .max(min_unit.min(remaining))
          .min(remaining);
        let step = window_shard_step.min(MAX_SMALL_OBJ_BYTE as u64).max(1);
        let (mut cur_off, end_off) = (*staged_len, staged_len.saturating_add(cap));
        let mut preferred_spare = staged_parts.last().map(|p| p.host_idx);
        while cur_off < end_off {
          if budget.check_rebuild_exhausted().is_some() {
            break;
          }
          let win_len = (end_off - cur_off).min(step);
          let range = (cur_off, win_len, window_cfg.max_inflight);
          let res =
            reconstruct_shard_window(&self.codec, req, target_idx, &bad_set, &offline_mask, range)
              .await;
          merge_bad(&mut observed_bad, &bad_set.borrow());
          let chunk = match res {
            Ok(c) => c,
            Err(err) => {
              let cur_bad = bad_set.borrow().clone();
              return Err(
                abort_or_save_stage(
                  self,
                  req,
                  err,
                  PauseResume {
                    seq: next_seq,
                    scan_off: off,
                    cur_bad: &cur_bad,
                    prev_bad: &bad_snapshot,
                    offline_mask: &offline_mask,
                    scan_crc_state: post_scan_crc_state,
                  },
                )
                .await,
              );
            }
          };
          let cur_bad = bad_set.borrow().clone();
          match self.check_extent_live().await {
            Ok(true) => {}
            Ok(false) => {
              let live_err = HealErr::Obj("extent no longer live".into());
              return Err(
                match purge_obj_stage(drive_li, &offline_mask, generation, &key_li[0]).await {
                  Ok(()) => live_err,
                  Err(purge_err) => combine_stage_err(live_err, "stage purge failed", purge_err),
                },
              );
            }
            Err(err) => {
              return Err(
                save_resume_or_combine(
                  req,
                  err,
                  PauseResume {
                    seq: next_seq,
                    scan_off: off,
                    cur_bad: &cur_bad,
                    prev_bad: &bad_snapshot,
                    offline_mask: &offline_mask,
                    scan_crc_state: post_scan_crc_state,
                  },
                )
                .await,
              );
            }
          }
          let key = stage_key(req.generation, target_idx, &req.shard_key_li[0], cur_off)?;
          let unusable = combine_masks(&cur_bad, &offline_mask);
          match put_isolated_stage_chunk(
            req.drive_li,
            &unusable,
            target_idx,
            preferred_spare,
            &key,
            &chunk,
          )
          .await
          {
            Ok(used_spare) => preferred_spare = Some(used_spare),
            Err(err) => {
              return Err(
                abort_or_save_stage(
                  self,
                  req,
                  err,
                  PauseResume {
                    seq: next_seq,
                    scan_off: off,
                    cur_bad: &cur_bad,
                    prev_bad: &bad_snapshot,
                    offline_mask: &offline_mask,
                    scan_crc_state: post_scan_crc_state,
                  },
                )
                .await,
              );
            }
          }
          cur_off = cur_off.saturating_add(win_len);
          last_rebuild_off = cur_off;
          stats.bytes_rebuilt = stats.bytes_rebuilt.saturating_add(win_len);
          budget.consume_rebuild(win_len);
          let _ = budget.pace_io(win_len).await;
        }
        break;
      }
    }

    stats.corrupt_or_missing = observed_bad.iter().filter(|&&b| b).count();
    let remaining_bad = bad_set.borrow().clone();
    let rem_bad_cnt = remaining_bad.iter().filter(|&&b| b).count();
    if rem_bad_cnt > 0 {
      stats.paused_for_budget = true;
      let persist_err = save_resume_on_pause(
        req,
        PauseResume {
          seq: next_seq,
          scan_off: off,
          cur_bad: &remaining_bad,
          prev_bad: &bad_snapshot,
          offline_mask: &offline_mask,
          scan_crc_state: post_scan_crc_state,
        },
      )
      .await
      .err();
      if let Some(err) = stage_cleanup_err.or(persist_err) {
        return Err(err);
      }
      let next_target = remaining_bad.iter().position(|&b| b).unwrap_or(total);
      let rebuild_off = if next_target == last_target_idx {
        last_rebuild_off
      } else {
        staged_li.get(next_target).map_or(0, |(_, len)| *len)
      };
      let reason = budget
        .check_rebuild_exhausted()
        .or(pause_hint)
        .unwrap_or(BudgetExhausted::ByteLimit);
      let ckpt = HealCheckpoint {
        scan_shard_off: off,
        rebuild_shard_off: rebuild_off,
        total_shard_len,
        next_target_idx: next_target,
        remaining_bad_shard: rem_bad_cnt,
        scan_completed: off >= total_shard_len,
        completed: false,
        paused_reason: Some(reason),
      };
      Ok(build_report(stats, ckpt, budget))
    } else {
      req.resume_shard_off = off;
      let state_err =
        clear_resume_state(drive_li, &offline_mask, generation, &key_li[0], &state_keys)
          .await
          .err();
      if let Some(err) = stage_cleanup_err.or(state_err) {
        return Err(err);
      }
      let skip_dedup_incomplete_crc =
        req.stored_crc32c.is_some() && scan_crc_incomplete && !resolved_by_crc_probe;
      if !has_offline && !skip_dedup_incomplete_crc {
        dedup.mark_if_new(dedup_key, req.generation);
      }
      if opt.count_obj_on_complete {
        budget.record_obj_done();
      }
      Ok(build_report(
        stats,
        done_checkpoint(total_shard_len, total),
        budget,
      ))
    }
  }
}

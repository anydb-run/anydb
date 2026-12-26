//! Bounded-window scan, isolated staging, and streaming EC shard reconstruction.

use core::cell::RefCell;
use std::rc::Rc;

use anydb_obj_ec::EcCodec;
use anydb_spi_obj::{
  ChecksumAlg, ChecksumHasher, CodecKind, MAX_INFLIGHT_CHUNKS, MAX_SMALL_OBJ_BYTE, ObjErr,
  ObjStore, ObjStreamStore, PutCond, RangeSpec, StreamPutInit,
};

use super::{
  BitrotHealer, HealDeduplicator, HealStats, WindowHealCfg, WindowHealReq, join_bounded_window,
  merge_bad, obj_err,
  state::{
    ResumeWrite, StagedPart, clear_resume_state, delete_key_pairs, delete_staged_parts,
    list_drive_stage, load_resume_state, partition_staged_parts, persist_resume_state,
    put_isolated_stage_chunk, stage_key,
  },
};
use crate::{
  error::{HealErr, HealResult},
  switch::verify_dst_stream_matches,
};

struct RebuildSpec<'a> {
  target_idx: usize,
  bad_set: Rc<RefCell<Vec<bool>>>,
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

async fn reconstruct_shard_window<S: ObjStore>(
  codec: &EcCodec,
  req: &WindowHealReq<'_, S>,
  target_idx: usize,
  bad_set: &RefCell<Vec<bool>>,
  range: (u64, u64, usize),
) -> HealResult<Vec<u8>> {
  let (cur_off, win_len, max_inflight) = range;
  let profile = codec.profile();
  let (total, data_cnt) = (profile.total_cnt(), usize::from(profile.data_cnt));
  let (unit, stripe_byte) = (
    profile.shard_stripe_byte() as u64,
    u64::from(profile.stripe_byte),
  );
  let len_u32 = u32::try_from(win_len).map_err(|_| HealErr::BudgetExceeded {
    limit: u64::from(u32::MAX),
    actual: win_len,
  })?;
  let win_orig_max = req
    .orig_len
    .saturating_sub((cur_off / unit).saturating_mul(stripe_byte));
  let win_orig_len =
    usize::try_from(win_orig_max.min(win_len.div_ceil(unit).saturating_mul(stripe_byte)))
      .map_err(|_| HealErr::Ec("window length overflow".into()))?;
  let mut remaining_candidates: Vec<usize> = {
    let g = bad_set.borrow();
    (0..total).filter(|&i| i != target_idx && !g[i]).collect()
  };
  let spec = RangeSpec {
    off: cur_off,
    len: len_u32,
  };
  let (mut window_shards, mut healthy) = (vec![None; total], 0_usize);
  while healthy < data_cnt {
    let need = data_cnt - healthy;
    if remaining_candidates.len() < need {
      return Err(HealErr::Unrecoverable);
    }
    let batch: Vec<usize> = remaining_candidates.drain(..need).collect();
    let read_res = join_bounded_window(
      batch
        .iter()
        .map(|&i| req.drive_li[i].range_read(&req.shard_key_li[i], spec)),
      max_inflight,
    )
    .await;
    let mut g = bad_set.borrow_mut();
    for (idx, res) in batch.into_iter().zip(read_res) {
      match res {
        Ok(b) if b.len() == win_len as usize => {
          window_shards[idx] = Some(b);
          healthy += 1;
        }
        Ok(_) | Err(ObjErr::Corrupt { .. } | ObjErr::NotFound | ObjErr::InvalidRange) => {
          g[idx] = true;
        }
        Err(err) => return Err(obj_err(err)),
      }
    }
  }
  codec
    .reconstruct_shards(&mut window_shards, win_orig_len)
    .map_err(|e| HealErr::Ec(e.to_string().into()))?;
  window_shards[target_idx]
    .take()
    .ok_or_else(|| HealErr::Ec("reconstructed shard missing".into()))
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
    let profile = self.codec.profile();
    let total = profile.total_cnt();
    if req.drive_li.len() != total || req.shard_key_li.len() != total {
      return Err(HealErr::Ec(Box::from("drive/shard count mismatch")));
    }

    let dedup_key = req.shard_key_li[0].as_str();
    if dedup.contains(dedup_key, req.generation) {
      return Ok(HealStats {
        deduplicated: true,
        ..HealStats::default()
      });
    }

    let unit = profile.shard_stripe_byte() as u64;
    let stripe_byte = u64::from(profile.stripe_byte);
    let total_shard_len = profile.shard_len(req.orig_len);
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
    let probe_res = join_bounded_window(
      (0..total).map(|idx| async move {
        let head = drive_li[idx].head(&key_li[idx]).await;
        let head_bad = !matches!(head, Ok(ref m) if m.size_byte == total_shard_len);
        let probe = list_drive_stage(&drive_li[idx], idx, generation, key_li, head_bad).await?;
        Ok::<_, HealErr>((head, probe))
      }),
      window_cfg.max_inflight,
    )
    .await;
    let (mut raw_parts, mut orphan_keys, mut state_keys) = (Vec::new(), Vec::new(), Vec::new());
    for (idx, res) in probe_res.into_iter().enumerate() {
      let (head, probe) = res?;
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

    let mut bad_snapshot = bad_set.borrow().clone();
    let (persisted_off, resume_seq) =
      load_resume_state(drive_li, &state_keys, &mut bad_snapshot).await?;
    let next_seq = resume_seq.saturating_add(1);
    merge_bad(&mut bad_set.borrow_mut(), &bad_snapshot);
    let mut off = req.resume_shard_off.max(persisted_off).min(total_shard_len);
    if bad_set.borrow().iter().filter(|&&b| !b).count() < data_cnt {
      return Err(HealErr::Unrecoverable);
    }

    while off < total_shard_len {
      let win_len = (total_shard_len - off).min(window_shard_step);
      let win_len_u32 = u32::try_from(win_len).map_err(|_| HealErr::BudgetExceeded {
        limit: u64::from(u32::MAX),
        actual: win_len,
      })?;
      let scan_indices: Vec<usize> = {
        let guard = bad_set.borrow();
        (0..total).filter(|&idx| !guard[idx]).collect()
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
      {
        let mut guard = bad_set.borrow_mut();
        for (idx, res) in scan_indices.into_iter().zip(read_res) {
          stats.scanned += 1;
          match res {
            Ok(bytes) if bytes.len() == win_len as usize => {}
            Ok(_) | Err(ObjErr::Corrupt { .. } | ObjErr::NotFound | ObjErr::InvalidRange) => {
              guard[idx] = true;
            }
            Err(err) => return Err(obj_err(err)),
          }
        }
        if guard.iter().filter(|&&b| !b).count() < data_cnt {
          return Err(HealErr::Unrecoverable);
        }
      }
      stats.windows_processed += 1;
      off = off.saturating_add(win_len);
    }

    let mut observed_bad = bad_set.borrow().clone();
    let (staged_li, orphan_keys) =
      partition_staged_parts(total, &observed_bad, raw_parts, orphan_keys);
    // Clean orphan staging on confirmed healthy drives immediately, even while other drives need repair.
    let mut stage_cleanup_err = delete_key_pairs(drive_li, &observed_bad, &orphan_keys)
      .await
      .err();

    if !observed_bad.iter().any(|&b| b) {
      let state_err = clear_resume_state(drive_li, generation, &key_li[0], &state_keys)
        .await
        .err();
      if let Some(err) = stage_cleanup_err.or(state_err) {
        return Err(err);
      }
      req.resume_shard_off = total_shard_len;
      dedup.mark_if_new(dedup_key, req.generation);
      return Ok(stats);
    }

    let min_unit = unit.min(total_shard_len);
    if total_shard_len > 0 && window_cfg.max_byte_per_pass < min_unit {
      req.resume_shard_off = off;
      let _ = persist_resume_state(
        drive_li,
        ResumeWrite {
          generation,
          key0: &key_li[0],
          seq: next_seq,
          scan_off: off,
          bad_mask: &observed_bad,
        },
      )
      .await;
      return Err(HealErr::BudgetExceeded {
        limit: window_cfg.max_byte_per_pass,
        actual: min_unit,
      });
    }

    let mut budget_left = window_cfg.max_byte_per_pass;
    let rebuild_alg = src_checksum_alg.unwrap_or_default();
    while let Some(target_idx) = {
      let guard = bad_set.borrow();
      (0..total).find(|&idx| guard[idx])
    } {
      let (staged_parts, staged_len) = &staged_li[target_idx];
      let remaining = total_shard_len.saturating_sub(*staged_len);
      if remaining <= budget_left {
        let spec = RebuildSpec {
          target_idx,
          bad_set: Rc::clone(&bad_set),
          total_shard_len,
          window_shard_step,
          window_cfg,
          checksum_alg: rebuild_alg,
          staged: staged_parts,
        };
        let res = self.stream_rebuild_shard(req, &spec).await;
        merge_bad(&mut observed_bad, &bad_set.borrow());
        if let Err(err) = res {
          req.resume_shard_off = off;
          let cur_bad = bad_set.borrow().clone();
          let _ = persist_resume_state(
            drive_li,
            ResumeWrite {
              generation,
              key0: &key_li[0],
              seq: next_seq,
              scan_off: off,
              bad_mask: &cur_bad,
            },
          )
          .await;
          return Err(err);
        }
        let del_res = delete_staged_parts(drive_li, staged_parts).await;
        stage_cleanup_err = stage_cleanup_err.or(del_res.err());
        bad_set.borrow_mut()[target_idx] = false;
        budget_left = budget_left.saturating_sub(remaining);
        stats.rebuilt_shard += 1;
        stats.bytes_rebuilt = stats.bytes_rebuilt.saturating_add(remaining);
        stats.rebuilt_obj = 1;
      } else if budget_left < min_unit.min(remaining) {
        break;
      } else {
        let cap = (budget_left / unit)
          .saturating_mul(unit)
          .max(min_unit.min(remaining))
          .min(remaining);
        let step = window_shard_step.min(MAX_SMALL_OBJ_BYTE as u64).max(1);
        let (mut cur_off, end_off) = (*staged_len, staged_len.saturating_add(cap));
        let mut preferred_spare = staged_parts.last().map(|p| p.host_idx);
        while cur_off < end_off {
          let win_len = (end_off - cur_off).min(step);
          let range = (cur_off, win_len, window_cfg.max_inflight);
          let res = reconstruct_shard_window(&self.codec, req, target_idx, &bad_set, range).await;
          merge_bad(&mut observed_bad, &bad_set.borrow());
          let chunk = match res {
            Ok(c) => c,
            Err(err) => {
              req.resume_shard_off = off;
              let cur_bad = bad_set.borrow().clone();
              let _ = persist_resume_state(
                drive_li,
                ResumeWrite {
                  generation,
                  key0: &key_li[0],
                  seq: next_seq,
                  scan_off: off,
                  bad_mask: &cur_bad,
                },
              )
              .await;
              return Err(err);
            }
          };
          let key = stage_key(req.generation, target_idx, &req.shard_key_li[0], cur_off)?;
          let cur_bad = bad_set.borrow().clone();
          match put_isolated_stage_chunk(
            req.drive_li,
            &cur_bad,
            target_idx,
            preferred_spare,
            &key,
            &chunk,
          )
          .await
          {
            Ok(used_spare) => preferred_spare = Some(used_spare),
            Err(err) => {
              req.resume_shard_off = off;
              let _ = persist_resume_state(
                drive_li,
                ResumeWrite {
                  generation,
                  key0: &key_li[0],
                  seq: next_seq,
                  scan_off: off,
                  bad_mask: &cur_bad,
                },
              )
              .await;
              return Err(err);
            }
          }
          cur_off = cur_off.saturating_add(win_len);
          budget_left = budget_left.saturating_sub(win_len);
          stats.bytes_rebuilt = stats.bytes_rebuilt.saturating_add(win_len);
        }
        break;
      }
    }

    stats.corrupt_or_missing = observed_bad.iter().filter(|&&b| b).count();
    req.resume_shard_off = off;
    let remaining_bad = bad_set.borrow().clone();
    if remaining_bad.iter().any(|&b| b) {
      stats.paused_for_budget = true;
      let persist_err = persist_resume_state(
        drive_li,
        ResumeWrite {
          generation,
          key0: &key_li[0],
          seq: next_seq,
          scan_off: off,
          bad_mask: &remaining_bad,
        },
      )
      .await
      .err();
      if let Some(err) = stage_cleanup_err.or(persist_err) {
        return Err(err);
      }
    } else {
      let state_err = clear_resume_state(drive_li, generation, &key_li[0], &state_keys)
        .await
        .err();
      if let Some(err) = stage_cleanup_err.or(state_err) {
        return Err(err);
      }
      dedup.mark_if_new(dedup_key, req.generation);
    }

    Ok(stats)
  }

  async fn stream_rebuild_shard<S: ObjStore + ObjStreamStore>(
    &self,
    req: &WindowHealReq<'_, S>,
    spec: &RebuildSpec<'_>,
  ) -> HealResult<()> {
    let chunk_byte = usize::try_from(spec.window_shard_step).unwrap_or(MAX_SMALL_OBJ_BYTE);
    let max_inflight = spec.window_cfg.max_inflight;
    let mut init = StreamPutInit::new(
      req.shard_key_li[spec.target_idx].clone(),
      PutCond::overwrite().with_codec(CodecKind::Raw),
    );
    init.chunk_byte = chunk_byte;
    init.max_inflight = max_inflight.clamp(1, MAX_INFLIGHT_CHUNKS);
    init.checksum_alg = spec.checksum_alg;
    let state = Rc::new(RefCell::new(StreamRebuildState {
      off: 0,
      stage_cursor: 0,
      hasher: ChecksumHasher::new(init.checksum_alg),
      err: None,
    }));
    let put_res = req.drive_li[spec.target_idx]
      .put_stream(init, || {
        let (st, bad_ref) = (Rc::clone(&state), Rc::clone(&spec.bad_set));
        async move {
          let (cur_off, mut stage_cursor) = {
            let guard = st.borrow();
            (guard.off, guard.stage_cursor)
          };
          if cur_off >= spec.total_shard_len {
            return Ok(None);
          }
          while stage_cursor < spec.staged.len()
            && spec.staged[stage_cursor]
              .off
              .saturating_add(spec.staged[stage_cursor].len)
              <= cur_off
          {
            stage_cursor += 1;
          }
          let mut staged_hit = None;
          let win_len = if let Some(part) = spec
            .staged
            .get(stage_cursor)
            .filter(|p| cur_off >= p.off && cur_off < p.off.saturating_add(p.len))
          {
            let take = part
              .off
              .saturating_add(part.len)
              .saturating_sub(cur_off)
              .min(spec.window_shard_step);
            let len_u32 = u32::try_from(take).map_err(|_| ObjErr::InvalidRange)?;
            match req.drive_li[part.host_idx]
              .range_read(
                &part.key,
                RangeSpec {
                  off: cur_off - part.off,
                  len: len_u32,
                },
              )
              .await
            {
              Ok(b) if b.len() == take as usize => staged_hit = Some(b),
              Ok(_) | Err(ObjErr::NotFound | ObjErr::Corrupt { .. } | ObjErr::InvalidRange) => {}
              Err(err) => {
                st.borrow_mut().err = Some(obj_err(&err));
                return Err(err);
              }
            }
            take
          } else {
            (spec.total_shard_len - cur_off).min(spec.window_shard_step)
          };
          let chunk = match staged_hit {
            Some(b) => b,
            None => reconstruct_shard_window(
              &self.codec,
              req,
              spec.target_idx,
              &bad_ref,
              (cur_off, win_len, max_inflight),
            )
            .await
            .map_err(|err| {
              st.borrow_mut().err = Some(err);
              ObjErr::NotFound
            })?,
          };
          let mut guard = st.borrow_mut();
          guard.off = cur_off.saturating_add(chunk.len() as u64);
          guard.stage_cursor = stage_cursor;
          guard.hasher.update(&chunk);
          Ok(Some(chunk))
        }
      })
      .await;
    let dst_meta =
      put_res.map_err(|e| state.borrow_mut().err.take().unwrap_or_else(|| obj_err(e)))?;
    let expected_digest = state.borrow().hasher.clone().finalize();
    if dst_meta.size_byte != spec.total_shard_len || dst_meta.checksum != expected_digest {
      return Err(HealErr::Obj(
        "rebuilt shard metadata or digest mismatch".into(),
      ));
    }
    verify_dst_stream_matches(
      &req.drive_li[spec.target_idx],
      &req.shard_key_li[spec.target_idx],
      spec.total_shard_len,
      expected_digest,
      chunk_byte,
    )
    .await?
    .ok_or_else(|| HealErr::Obj("rebuilt shard readback verification failed".into()))?;
    Ok(())
  }
}

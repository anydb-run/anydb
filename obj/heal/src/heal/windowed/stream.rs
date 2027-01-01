//! Streaming EC shard reconstruction split from the bounded-window core.

use core::cell::RefCell;
use std::rc::Rc;

use anydb_spi_obj::{
  ChecksumHasher, CodecKind, MAX_INFLIGHT_CHUNKS, MAX_SMALL_OBJ_BYTE, ObjErr, ObjKey, ObjStore,
  ObjStreamStore, PutCond, RangeSpec, StreamPutInit,
};
use ec_stripe::EcCodec;

use super::{RebuildSpec, StreamRebuildState, check_solvable, verify::window_orig_len};
use crate::{
  error::{HealErr, HealResult},
  heal::{
    BitrotHealer, WindowHealReq, join_bounded_window, obj_err,
    state::{ResumeWrite, persist_resume_state, purge_obj_stage},
  },
  switch::verify_dst_stream_matches,
};

pub(super) struct StageAbortCtx<'a, S> {
  pub(super) drive_li: &'a [S],
  pub(super) offline_mask: &'a [bool],
  pub(super) generation: u64,
  pub(super) key0: &'a ObjKey,
  pub(super) has_stage: bool,
}

fn persisted_bad_mask(bad_mask: &[bool], prev_bad: &[bool], offline_mask: &[bool]) -> Vec<bool> {
  bad_mask
    .iter()
    .zip(prev_bad.iter().zip(offline_mask))
    .map(|(&cur, (&prev, &off))| cur || (off && prev))
    .collect()
}

pub(super) struct PauseResume<'a> {
  pub(super) seq: u64,
  pub(super) scan_off: u64,
  pub(super) cur_bad: &'a [bool],
  pub(super) prev_bad: &'a [bool],
  pub(super) offline_mask: &'a [bool],
  pub(super) scan_crc_state: Option<u32>,
}

pub(super) async fn save_resume_on_pause<S: ObjStore>(
  req: &mut WindowHealReq<'_, S>,
  resume: PauseResume<'_>,
) -> HealResult<()> {
  let save_off = if resume.offline_mask.iter().any(|&o| o) {
    0
  } else {
    resume.scan_off
  };
  let scan_crc_state = if save_off == 0 {
    None
  } else {
    resume.scan_crc_state
  };
  let save_bad = persisted_bad_mask(resume.cur_bad, resume.prev_bad, resume.offline_mask);
  persist_resume_state(
    req.drive_li,
    ResumeWrite {
      generation: req.generation,
      key0: &req.shard_key_li[0],
      seq: resume.seq,
      scan_off: save_off,
      bad_mask: &save_bad,
      skip_mask: resume.offline_mask,
      scan_crc_state,
    },
  )
  .await?;
  req.resume_shard_off = save_off;
  Ok(())
}

pub(super) fn combine_stage_err(primary: HealErr, ctx: &str, secondary: HealErr) -> HealErr {
  if matches!(primary, HealErr::Unrecoverable) {
    primary
  } else {
    HealErr::Obj(format!("{primary}; {ctx}: {secondary}").into())
  }
}

pub(super) async fn save_resume_or_combine<S: ObjStore>(
  req: &mut WindowHealReq<'_, S>,
  err: HealErr,
  resume: PauseResume<'_>,
) -> HealErr {
  match save_resume_on_pause(req, resume).await {
    Ok(()) => err,
    Err(save_err) => combine_stage_err(err, "resume checkpoint save failed", save_err),
  }
}

pub(super) async fn finish_unrecoverable_stage<S: ObjStore>(
  ctx: &StageAbortCtx<'_, S>,
  err: HealErr,
) -> HealErr {
  if ctx.has_stage && matches!(err, HealErr::Unrecoverable) {
    let _ = purge_obj_stage(ctx.drive_li, ctx.offline_mask, ctx.generation, ctx.key0).await;
  }
  err
}

pub(super) async fn abort_or_save_stage<S: ObjStore>(
  healer: &BitrotHealer,
  req: &mut WindowHealReq<'_, S>,
  err: HealErr,
  resume: PauseResume<'_>,
) -> HealErr {
  if matches!(err, HealErr::Unrecoverable) || matches!(healer.check_extent_live().await, Ok(false))
  {
    match purge_obj_stage(
      req.drive_li,
      resume.offline_mask,
      req.generation,
      &req.shard_key_li[0],
    )
    .await
    {
      Ok(()) => err,
      Err(purge_err) => combine_stage_err(err, "stage purge failed", purge_err),
    }
  } else {
    save_resume_or_combine(req, err, resume).await
  }
}

pub(super) async fn reconstruct_shard_window<S: ObjStore>(
  codec: &EcCodec,
  req: &WindowHealReq<'_, S>,
  target_idx: usize,
  bad_set: &RefCell<Vec<bool>>,
  offline_mask: &[bool],
  range: (u64, u64, usize),
) -> HealResult<Vec<u8>> {
  let (cur_off, win_len, max_inflight) = range;
  let profile = codec.profile();
  let (total, data_cnt) = (profile.total_cnt(), usize::from(profile.data_cnt));
  let len_u32 = u32::try_from(win_len).map_err(|_| HealErr::BudgetExceeded {
    limit: u64::from(u32::MAX),
    actual: win_len,
  })?;
  let win_orig_len = window_orig_len(profile, req.orig_len, cur_off, win_len)?;
  let mut remaining_candidates: Vec<usize> = {
    let g = bad_set.borrow();
    (0..total)
      .filter(|&i| i != target_idx && !offline_mask[i] && !g[i])
      .collect()
  };
  let spec = RangeSpec {
    off: cur_off,
    len: len_u32,
  };
  let (mut window_shards, mut healthy) = (vec![None; total], 0_usize);
  while healthy < data_cnt {
    let need = data_cnt - healthy;
    if remaining_candidates.len() < need {
      check_solvable(&bad_set.borrow(), offline_mask, data_cnt)?;
      return Err(HealErr::Obj("insufficient online healthy drives".into()));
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
  pub(super) async fn stream_rebuild_shard<S: ObjStore + ObjStreamStore>(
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
    if !self.check_extent_live().await? {
      return Err(HealErr::Obj("extent no longer live".into()));
    }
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
              spec.offline_mask,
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

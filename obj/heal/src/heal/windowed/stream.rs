//! Streaming EC shard reconstruction split from the bounded-window core.

use core::cell::RefCell;
use std::rc::Rc;

use anydb_spi_obj::{
  ChecksumHasher, CodecKind, MAX_INFLIGHT_CHUNKS, MAX_SMALL_OBJ_BYTE, ObjErr, ObjStore,
  ObjStreamStore, PutCond, RangeSpec, StreamPutInit,
};

use super::{RebuildSpec, StreamRebuildState, reconstruct_shard_window};
use crate::{
  error::{HealErr, HealResult},
  heal::{BitrotHealer, WindowHealReq, obj_err},
  switch::verify_dst_stream_matches,
};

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

//! Streaming cold-object rebalance passes (`O08`).

use std::{cell::RefCell, rc::Rc};

use anydb_spi_obj::{
  ChecksumHasher, ListCursor, ListPageReq, ObjErr, ObjStore, ObjStreamStore, PutCond, RangeSpec,
  StreamClass, StreamPutInit,
};
use hio_exec::yield_now;

use super::{
  DstCopy, DstTarget, PoolRebalancer, RebalanceTarget, SwitchRecovery, commit_and_delete_pinned,
  finish_batch, recover_committed_switch,
};
use crate::{
  balance_types::{RebalanceCheckpoint, RebalanceStats},
  budget::{BudgetClock, HealBudget, HioClock, IoPressureHook, NoopIoPressure},
  error::{HealErr, HealResult},
  switch::{LocatorSwitch, meta_matches, verify_dst_meta_matches},
};

impl PoolRebalancer {
  /// Streams large objects chunk-by-chunk across pools without whole-object buffering (`O08`),
  /// yielding foreground bandwidth between chunks and persisting checkpoint cursors across batches.
  pub async fn rebalance_stream_resumable<S, D, C>(
    &self,
    src: &S,
    dst: &D,
    switch: &C,
    prefix: &str,
    ckpt: &mut RebalanceCheckpoint,
  ) -> HealResult<RebalanceStats>
  where
    S: ObjStore + ObjStreamStore,
    D: ObjStore + ObjStreamStore,
    C: LocatorSwitch,
  {
    self
      .rebalance_stream_inner::<S, D, C, NoopIoPressure, HioClock>(
        RebalanceTarget::new(src, dst, switch, prefix),
        ckpt,
        None,
      )
      .await
  }

  /// Rate-limited, pressure-aware streaming rebalance governed by a shared [`HealBudget`].
  pub async fn rebalance_stream_budgeted<S, D, C, P, K>(
    &self,
    target: RebalanceTarget<'_, S, D, C>,
    ckpt: &mut RebalanceCheckpoint,
    budget: &mut HealBudget<P, K>,
  ) -> HealResult<RebalanceStats>
  where
    S: ObjStore + ObjStreamStore,
    D: ObjStore + ObjStreamStore,
    C: LocatorSwitch,
    P: IoPressureHook,
    K: BudgetClock,
  {
    self
      .rebalance_stream_inner(target, ckpt, Some(budget))
      .await
  }

  pub(super) async fn rebalance_stream_inner<S, D, C, P, K>(
    &self,
    target: RebalanceTarget<'_, S, D, C>,
    ckpt: &mut RebalanceCheckpoint,
    mut budget: Option<&mut HealBudget<P, K>>,
  ) -> HealResult<RebalanceStats>
  where
    S: ObjStore + ObjStreamStore,
    D: ObjStore + ObjStreamStore,
    C: LocatorSwitch,
    P: IoPressureHook,
    K: BudgetClock,
  {
    let RebalanceTarget {
      src,
      dst,
      switch,
      prefix,
    } = target;
    if self.cfg.max_obj_per_pass == 0 {
      return Err(HealErr::BudgetExceeded {
        limit: 0,
        actual: 1,
      });
    }
    let raw_step_chunk = if ckpt.stream_chunk_byte == 0 {
      (self.cfg.max_byte_per_pass as usize).clamp(4096, 1024 * 1024)
    } else {
      ckpt.stream_chunk_byte.max(4096)
    };
    let step_chunk = if self.allow_oversized_single_stream {
      raw_step_chunk.min(1024 * 1024)
    } else {
      raw_step_chunk
    };
    if !self.allow_oversized_single_stream && (step_chunk as u64) > self.cfg.max_byte_per_pass {
      return Err(HealErr::BudgetExceeded {
        limit: self.cfg.max_byte_per_pass,
        actual: step_chunk as u64,
      });
    }

    let page = src
      .list_page(&ListPageReq {
        prefix: prefix.into(),
        start_after: ckpt.next_cursor.clone(),
        limit: self.cfg.max_obj_per_pass,
      })
      .await
      .map_err(|e| HealErr::Obj(e.to_string().into()))?;

    let mut stats = RebalanceStats::default();
    let mut last_cursor: Option<ListCursor> = None;
    let mut stopped_early = false;

    for listed in page.item_li {
      if stats.migrated >= self.cfg.max_obj_per_pass
        || (stats.migrated > 0
          && stats.bytes_moved.saturating_add(listed.size_byte) > self.cfg.max_byte_per_pass)
      {
        stopped_early = true;
        break;
      }
      // A pass budget already spent by earlier work ends the batch before reading another
      // payload, because the pinned byte check below would only stop early anyway.
      if let Some(b) = budget.as_deref_mut()
        && b.is_exhausted()
        && (stats.migrated > 0 || b.rebuilt_byte() > 0)
      {
        stopped_early = true;
        break;
      }
      if stats.migrated > 0
        && let Some(b) = budget.as_deref_mut()
        && (listed.size_byte > b.remaining_rebuild_byte()
          || b.would_exceed_time_for(listed.size_byte))
      {
        stopped_early = true;
        break;
      }
      let gen_key: (Box<str>, u64) = (listed.key.as_str().into(), listed.version);
      if ckpt.seen_generations.contains(&gen_key) {
        last_cursor = Some(ListCursor::new(listed.key.as_str()));
        continue;
      }
      let pinned = match src.head(&listed.key).await {
        Ok(m) => m,
        Err(ObjErr::NotFound) => {
          last_cursor = Some(ListCursor::new(listed.key.as_str()));
          continue;
        }
        Err(err) => return Err(HealErr::Obj(err.to_string().into())),
      };

      if let Some(committed) = switch.lookup_commit(&pinned.key, pinned.version).await? {
        let dst_ok = verify_dst_meta_matches(dst, &pinned.key, pinned.size_byte, pinned.checksum)
          .await?
          .is_some();
        recover_committed_switch(
          src,
          switch,
          SwitchRecovery {
            pinned: &pinned,
            committed: &committed,
            dst_matched: dst_ok,
          },
          ckpt,
          &mut stats,
        )
        .await?;
        last_cursor = Some(ListCursor::new(pinned.key.as_str()));
        continue;
      }

      // The pinned generation carries the authoritative length, so the per-pass byte limit is
      // enforced here regardless of whether a shared budget is attached.
      let budget_fresh = budget.as_deref().is_none_or(|b| b.rebuilt_byte() == 0);
      let oversized_allowed =
        self.allow_oversized_single_stream && stats.migrated == 0 && budget_fresh;
      if !oversized_allowed
        && stats.bytes_moved.saturating_add(pinned.size_byte) > self.cfg.max_byte_per_pass
      {
        if self.allow_oversized_single_stream && (!budget_fresh || stats.migrated > 0) {
          stopped_early = true;
          break;
        }
        if stats.migrated == 0 {
          return Err(HealErr::BudgetExceeded {
            limit: self.cfg.max_byte_per_pass,
            actual: pinned.size_byte,
          });
        }
        stopped_early = true;
        break;
      }

      if let Some(b) = budget.as_deref_mut() {
        // Re-check against the pinned generation so stale listing metadata cannot bypass the cap.
        let over_byte = pinned.size_byte > b.remaining_rebuild_byte();
        let over_time = b.would_exceed_time_for(pinned.size_byte);
        if over_byte || over_time {
          if stats.migrated == 0
            && b.rebuilt_byte() == 0
            && pinned.size_byte > b.max_byte_per_pass()
          {
            if !oversized_allowed {
              return Err(HealErr::BudgetExceeded {
                limit: b.max_byte_per_pass(),
                actual: pinned.size_byte,
              });
            }
            if over_time {
              // Avoid entering `pace_io_chunked` and hitting `TimeLimit` before `last_cursor` advances.
              return Err(HealErr::BudgetExceeded {
                limit: b
                  .max_byte_fitting_time()
                  .unwrap_or_else(|| b.max_byte_per_pass()),
                actual: pinned.size_byte,
              });
            }
          } else {
            stopped_early = true;
            break;
          }
        }
        if b.is_exhausted() {
          stopped_early = true;
          break;
        }
        let _ = b.pace_io_chunked(pinned.size_byte, step_chunk as u64).await;
        if b.is_exhausted() {
          stopped_early = true;
          break;
        }
      }

      // Stream object from src -> dst in bounded `step_chunk` pieces (`range_read` window).
      let put_cond = PutCond::if_absent()
        .with_codec(pinned.codec)
        .with_high_entropy_hint(pinned.high_entropy_hint)
        .with_stream_class(StreamClass::ColdRepack);
      let mut init = StreamPutInit::new(pinned.key.clone(), put_cond);
      init.chunk_byte = step_chunk;
      init.checksum_alg = pinned.checksum.alg;

      let state = Rc::new(RefCell::new((
        0_u64,
        ChecksumHasher::new(pinned.checksum.alg),
        false,
      )));
      let key_ref = pinned.key.clone();
      let pinned_ref = pinned.clone();
      let total = pinned.size_byte;
      let put_res = dst
        .put_stream(init, || {
          let st = Rc::clone(&state);
          let key_c = key_ref.clone();
          let exp_meta = pinned_ref.clone();
          async move {
            let cur_off = st.borrow().0;
            if cur_off >= total {
              let digest_ok =
                cur_off == total && st.borrow().1.clone().finalize() == exp_meta.checksum;
              match src.head(&key_c).await {
                Ok(cur) if digest_ok && meta_matches(&exp_meta, &cur) => return Ok(None),
                Ok(cur) => {
                  st.borrow_mut().2 = true;
                  return Err(ObjErr::VersionConflict {
                    expected: exp_meta.version,
                    actual: cur.version,
                  });
                }
                Err(ObjErr::NotFound) => {
                  st.borrow_mut().2 = true;
                  return Err(ObjErr::NotFound);
                }
                Err(err) => return Err(err),
              }
            }
            let take = (total - cur_off).min(step_chunk as u64) as u32;
            let piece = match src
              .range_read(
                &key_c,
                RangeSpec {
                  off: cur_off,
                  len: take,
                },
              )
              .await
            {
              Ok(p) if p.len() == take as usize => p,
              Ok(_) | Err(ObjErr::InvalidRange) => {
                st.borrow_mut().2 = true;
                return Err(ObjErr::VersionConflict {
                  expected: exp_meta.version,
                  actual: exp_meta.version.saturating_add(1),
                });
              }
              Err(ObjErr::NotFound) => {
                st.borrow_mut().2 = true;
                return Err(ObjErr::NotFound);
              }
              Err(err) => return Err(err),
            };
            {
              let mut guard = st.borrow_mut();
              guard.0 = cur_off.saturating_add(piece.len() as u64);
              guard.1.update(&piece);
            }
            yield_now().await;
            Ok(Some(piece))
          }
        })
        .await;
      let (final_digest, source_conflict) = {
        let guard = state.borrow();
        (guard.1.clone().finalize(), guard.2)
      };

      let (verified_dst, dst_created) = match put_res {
        Ok(dst_meta) => {
          if final_digest != pinned.checksum
            || dst_meta.size_byte != pinned.size_byte
            || dst_meta.checksum != pinned.checksum
          {
            return Err(HealErr::Obj(Box::from(
              "streamed object digest or size mismatch",
            )));
          }
          (dst_meta, true)
        }
        Err(_) if source_conflict => {
          // `put_stream` aborts without committing on `Err`, so no destination copy exists
          // to roll back and any concurrent foreground write must remain untouched.
          stats.skipped += 1;
          stats.version_conflicts += 1;
          last_cursor = Some(ListCursor::new(pinned.key.as_str()));
          continue;
        }
        Err(ObjErr::AlreadyExists) => {
          match verify_dst_meta_matches(dst, &pinned.key, pinned.size_byte, pinned.checksum).await?
          {
            Some(meta) => (meta, false),
            None => {
              stats.conflicts += 1;
              stats.skipped += 1;
              last_cursor = Some(ListCursor::new(pinned.key.as_str()));
              continue;
            }
          }
        }
        Err(err) => return Err(HealErr::Obj(err.to_string().into())),
      };

      if let Some(b) = budget.as_deref_mut() {
        b.consume_rebuild(pinned.size_byte);
        b.record_obj_done();
      }
      commit_and_delete_pinned(
        src,
        &DstTarget {
          store: dst,
          copy: DstCopy {
            version: verified_dst.version,
            created: dst_created,
          },
        },
        switch,
        &pinned,
        ckpt,
        &mut stats,
      )
      .await?;
      last_cursor = Some(ListCursor::new(pinned.key.as_str()));
    }

    finish_batch(
      ckpt,
      stats,
      stopped_early,
      last_cursor,
      page.next_cursor,
      page.truncated,
    );
    Ok(stats)
  }
}

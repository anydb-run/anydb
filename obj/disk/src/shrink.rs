//! Tail-segment evacuation shrink and catalog checkpoint/cursor ops.

use std::mem::take;

use anydb_spi_obj::{ListPage, ListPageReq, ObjErr, ObjKey, ObjResult, VolStore};
use hio::sync::MutexGuard;

use crate::{
  catalog::{
    CATALOG_DIR, CatalogCheckpointStats, CatalogCursor, CatalogEntry, CatalogScanStats, CommitOp,
    CommitRecord, FlushReq, list_page_with_cursor,
  },
  catalog_sync::{apply_wal_record, collect_active_seg_entries},
  cfg::{LockFileGuard, acquire_cached_lock_file},
  format::pack_meta_flags,
  seal::estimate_seal_reserve,
  seg_io::{
    AppendTailCtx, FRAME_HEADER_LEN, FrameSpan, FrameWriteLoc, FrameWriteParts, SEGMENT_HEADER_LEN,
    TailPageBuf, append_frame_at, map_vol_err, open_fresh_segment, read_frame_into_buf,
    usable_seg_count,
  },
  seg_proto::{
    SHRINK_STATE_DISCARDING, SHRINK_STATE_EVACUATING, SHRINK_STATE_NONE, SUPERBLOCK_GUARD_SIZE,
  },
  store::{DiskObjStore, map_io, restore_scratch},
};

struct ShrinkBufGuard<'a, V: VolStore> {
  store: &'a DiskObjStore<V>,
  tail: Option<TailPageBuf>,
  read_buf: Vec<u8>,
  write_buf: Vec<u8>,
  invalidate_tail_on_drop: bool,
}

impl<'a, V: VolStore> ShrinkBufGuard<'a, V> {
  fn take(store: &'a DiskObjStore<V>) -> Self {
    Self {
      store,
      tail: store.tail_page.borrow_mut().take(),
      read_buf: take(&mut *store.read_scratch.borrow_mut()),
      write_buf: take(&mut *store.write_scratch.borrow_mut()),
      invalidate_tail_on_drop: true,
    }
  }

  fn finish_active(&mut self, active_id: u64, active_off: u64) {
    if let Some(tp) = self.tail.as_mut()
      && (tp.seg_id != active_id || tp.valid_end != active_off)
    {
      tp.invalidate();
    }
    self.invalidate_tail_on_drop = false;
  }
}

impl<V: VolStore> Drop for ShrinkBufGuard<'_, V> {
  fn drop(&mut self) {
    if self.invalidate_tail_on_drop
      && let Some(tp) = self.tail.as_mut()
    {
      tp.invalidate();
    }
    *self.store.tail_page.borrow_mut() = self.tail.take();
    restore_scratch(&self.store.read_scratch, take(&mut self.read_buf));
    restore_scratch(&self.store.write_scratch, take(&mut self.write_buf));
  }
}

struct ShrinkEvacPlan {
  tail_entries: Vec<(String, CatalogEntry)>,
  head_live_cnt: Vec<usize>,
  dest_seg: Option<(u64, u64)>,
  free_head_segs: Vec<u64>,
}

fn plan_shrink_evacuation(plan: &ShrinkEvacPlan, seg_bytes: u64) -> ObjResult<()> {
  if plan.tail_entries.is_empty() {
    return Ok(());
  }
  let mut sim_live = plan.head_live_cnt.clone();
  let mut sim_free = plan.free_head_segs.clone();
  let mut sim_dest = match plan.dest_seg {
    Some(pos) => pos,
    None => {
      let Some(sid) = sim_free.pop() else {
        return Err(ObjErr::Backend(
          "no head segments available to evacuate tail objects during shrink_to".into(),
        ));
      };
      (sid, SEGMENT_HEADER_LEN)
    }
  };

  for (_, entry) in &plan.tail_entries {
    let needed = FRAME_HEADER_LEN + u64::from(entry.key_len) + u64::from(entry.stored_len);
    let (mut cur_seg, mut cur_off) = sim_dest;
    let reserve = estimate_seal_reserve(sim_live[cur_seg as usize] + 1) as u64;
    if cur_off.saturating_add(needed).saturating_add(reserve) > seg_bytes {
      let Some(next_head) = sim_free.pop() else {
        return Err(ObjErr::Backend(
          "insufficient space in head segments during shrink_to evacuation".into(),
        ));
      };
      cur_seg = next_head;
      cur_off = SEGMENT_HEADER_LEN;
      let fresh_reserve = estimate_seal_reserve(sim_live[cur_seg as usize] + 1) as u64;
      if cur_off.saturating_add(needed).saturating_add(fresh_reserve) > seg_bytes {
        return Err(ObjErr::Backend(
          "tail object exceeds single head segment capacity during shrink_to".into(),
        ));
      }
    }
    sim_live[cur_seg as usize] += 1;
    sim_dest = (cur_seg, cur_off + needed);
  }
  Ok(())
}

pub(crate) struct CatalogLockGuard<'a> {
  // Drop order matters: release cross-handle file lock before the intra-instance gate.
  _file: Option<LockFileGuard<'a>>,
  _gate: MutexGuard<'a, ()>,
}

impl<V: VolStore> DiskObjStore<V> {
  /// Explicitly marks whether this store handle must probe disk state on every read for cross-process sharing.
  #[must_use]
  pub fn with_shared_catalog(self, shared: bool) -> Self {
    self.handle_lease.set_explicit_shared(shared);
    self
  }

  /// Returns cumulative `(file_flock_count, catalog_stat_probe_count)` on this handle.
  #[must_use]
  pub fn lock_and_probe_stats(&self) -> (u64, u64) {
    (self.lock_acquire_cnt.get(), self.probe_cnt.get())
  }

  async fn acquire_cached_lock(&self) -> ObjResult<LockFileGuard<'_>> {
    self
      .lock_acquire_cnt
      .set(self.lock_acquire_cnt.get().saturating_add(1));
    acquire_cached_lock_file(&self.lock_file, map_io).await
  }

  pub(crate) async fn acquire_write_lock_and_refresh(&self) -> ObjResult<CatalogLockGuard<'_>> {
    let gate = self.catalog_gate.lock().await;
    let file = self.acquire_cached_lock().await?;
    if self.handle_lease.is_shared() {
      self.refresh_catalog_locked().await?;
    }
    Ok(CatalogLockGuard {
      _file: Some(file),
      _gate: gate,
    })
  }

  pub(crate) async fn rollback_evacuating_superblock_locked(&self) -> ObjResult<()> {
    let mut vm = *self.vol_meta.borrow();
    vm.sb.shrink_state.set(SHRINK_STATE_NONE);
    vm.sb.shrink_target_seg.set(u64::MAX);
    self.persist_superblock_state(&mut vm).await?;
    *self.vol_meta.borrow_mut() = vm;
    Ok(())
  }

  pub(crate) async fn rollback_evacuating_state(&self) -> ObjResult<()> {
    let _guard = self.acquire_write_lock_and_refresh().await?;
    self.rollback_evacuating_superblock_locked().await
  }

  pub(crate) async fn resume_pending_shrink_on_open(
    &self,
    shrink_state: u32,
    target_seg: u64,
    seg_bytes: u64,
  ) -> ObjResult<()> {
    match shrink_state {
      SHRINK_STATE_NONE => Ok(()),
      SHRINK_STATE_EVACUATING => {
        if target_seg == u64::MAX {
          return self.rollback_evacuating_state().await;
        }
        let Some(target_bytes) = target_seg
          .checked_mul(seg_bytes)
          .and_then(|b| (SUPERBLOCK_GUARD_SIZE as u64).checked_add(b))
        else {
          return self.rollback_evacuating_state().await;
        };
        match self.shrink_to_generic(target_bytes).await {
          Ok(()) => Ok(()),
          Err(ObjErr::Backend(_) | ObjErr::InvalidArg(_)) => self.rollback_evacuating_state().await,
          Err(err) => Err(err),
        }
      }
      _ => {
        if let Some(target_bytes) = (target_seg != u64::MAX)
          .then(|| {
            target_seg
              .checked_mul(seg_bytes)
              .and_then(|b| (SUPERBLOCK_GUARD_SIZE as u64).checked_add(b))
          })
          .flatten()
        {
          self.shrink_to_generic(target_bytes).await?;
        }
        Ok(())
      }
    }
  }

  async fn evacuate_tail_entries_locked(
    &self,
    plan: ShrinkEvacPlan,
    seg_bytes: u64,
  ) -> ObjResult<(u64, u64)> {
    let ShrinkEvacPlan {
      tail_entries,
      mut head_live_cnt,
      mut dest_seg,
      mut free_head_segs,
    } = plan;
    let mut bufs = ShrinkBufGuard::take(self);
    if !tail_entries.is_empty() && dest_seg.is_none() {
      let Some(sid) = free_head_segs.pop() else {
        return Err(ObjErr::Backend(
          "no head segments available to evacuate tail objects during shrink_to".into(),
        ));
      };
      let lsn = self.catalog.borrow().next_lsn;
      open_fresh_segment(&self.vol, sid, seg_bytes, lsn, &mut bufs.tail).await?;
      dest_seg = Some((sid, SEGMENT_HEADER_LEN));
    }

    for (k_str, entry) in tail_entries {
      let old_seg = entry.vol_id - 1;
      let (hdr, key_start, payload_start) = read_frame_into_buf(
        &self.vol,
        FrameSpan {
          seg_id: old_seg,
          seg_bytes,
          frame_off: entry.offset,
          key_len: entry.key_len,
          stored_len: entry.stored_len,
        },
        &mut bufs.read_buf,
      )
      .await?;
      let key_slice = &bufs.read_buf[key_start..payload_start];
      let stored_slice = &bufs.read_buf[payload_start..payload_start + entry.stored_len as usize];
      let needed = FRAME_HEADER_LEN + key_slice.len() as u64 + stored_slice.len() as u64;

      let (mut cur_seg, mut cur_off) = dest_seg
        .ok_or_else(|| ObjErr::Backend("shrink_to destination segment unavailable".into()))?;
      let reserve = estimate_seal_reserve(head_live_cnt[cur_seg as usize] + 1) as u64;
      if cur_off + needed + reserve > seg_bytes {
        let Some(next_head) = free_head_segs.pop() else {
          return Err(ObjErr::Backend(
            "insufficient space in head segments during shrink_to evacuation".into(),
          ));
        };
        let lsn = self.catalog.borrow().next_lsn;
        open_fresh_segment(&self.vol, next_head, seg_bytes, lsn, &mut bufs.tail).await?;
        cur_seg = next_head;
        cur_off = SEGMENT_HEADER_LEN;
      }

      let new_end = append_frame_at(
        &self.vol,
        FrameWriteLoc {
          seg_id: cur_seg,
          seg_bytes,
          frame_off: cur_off,
        },
        FrameWriteParts {
          hdr: &hdr,
          key_bytes: key_slice,
          stored_payload: stored_slice,
          trailer: &[],
        },
        AppendTailCtx {
          tail: &mut bufs.tail,
          write_scratch: &mut bufs.write_buf,
        },
      )
      .await?;
      self.vol.flush().await.map_err(map_vol_err)?;
      head_live_cnt[cur_seg as usize] += 1;
      dest_seg = Some((cur_seg, new_end));

      let (next_lsn, cur_wal_len) = {
        let s = self.catalog.borrow();
        (s.next_lsn.saturating_add(1), s.synced_wal_len)
      };
      let rec = CommitRecord {
        lsn: next_lsn,
        fence: None,
        op: CommitOp::Publish {
          key: k_str,
          vol_id: cur_seg + 1,
          offset: cur_off,
          size_byte: entry.size_byte,
          stored_len: entry.stored_len,
          obj_gen: entry.obj_gen,
          etag: entry.etag,
          checksum_val: entry.checksum.value,
          epoch: entry.epoch.0,
          meta_flags: pack_meta_flags(
            entry.checksum.alg,
            entry.codec,
            entry.stream_class,
            entry.high_entropy_hint,
          ),
        },
      };
      let new_wal_len = self
        .wal_writer
        .lock()
        .await
        .append_record(cur_wal_len, &rec, self.cfg.sync_policy)
        .await?;
      let mut state = self.catalog.borrow_mut();
      apply_wal_record(&mut state, rec, None)?;
      state.synced_wal_len = new_wal_len;
      drop(state);
      let mut vm = self.vol_meta.borrow_mut();
      if cur_seg == vm.active_seg_id {
        vm.active_seg_off = new_end;
      }
    }

    let (new_active_id, new_active_off) = if let Some((sid, off)) = dest_seg {
      (sid, off)
    } else if let Some(sid) = free_head_segs.pop() {
      let lsn = self.catalog.borrow().next_lsn;
      open_fresh_segment(&self.vol, sid, seg_bytes, lsn, &mut bufs.tail).await?;
      (sid, SEGMENT_HEADER_LEN)
    } else {
      (0, self.vol_meta.borrow().active_seg_off)
    };
    bufs.finish_active(new_active_id, new_active_off);
    Ok((new_active_id, new_active_off))
  }

  /// Generic shrink entrypoint on any `VolStore` (evacuating tail segments + calling `vol.discard`).
  pub async fn shrink_to_generic(&self, target_bytes: u64) -> ObjResult<()> {
    let _guard = self.acquire_write_lock_and_refresh().await?;

    let seg_bytes = self.vol_meta.borrow().seg_bytes;
    let min_bytes = SUPERBLOCK_GUARD_SIZE as u64 + seg_bytes;
    if target_bytes < min_bytes
      || !(target_bytes - SUPERBLOCK_GUARD_SIZE as u64).is_multiple_of(seg_bytes)
    {
      return Err(ObjErr::InvalidArg(
        format!(
          "shrink_to target {target_bytes} must equal {SUPERBLOCK_GUARD_SIZE} + N * {seg_bytes} (N >= 1)"
        )
        .into(),
      ));
    }
    let old_cap = self.vol.capacity_byte();
    if target_bytes >= old_cap {
      if self.vol_meta.borrow().sb.shrink_state.get() != SHRINK_STATE_NONE {
        self.rollback_evacuating_superblock_locked().await?;
      }
      return Ok(());
    }
    let target_seg_count = usable_seg_count(target_bytes, seg_bytes);

    let mut head_live_cnt = vec![0usize; target_seg_count as usize];
    let mut tail_entries: Vec<(String, CatalogEntry)> = Vec::new();
    {
      let mut cursor = {
        let state = self.catalog.borrow();
        CatalogCursor::new(state.lsm.indexes_newest_first(), state.overlay.clone())
      };
      cursor.seek_prefix("").await?;
      while let Some((k, entry)) = cursor.next_entry().await? {
        if entry.vol_id == 0 {
          continue;
        }
        let seg_id = entry.vol_id - 1;
        if seg_id < target_seg_count {
          head_live_cnt[seg_id as usize] += 1;
        } else {
          tail_entries.push((k.as_str().to_owned(), entry));
        }
      }
    }

    let dest_seg: Option<(u64, u64)> = {
      let vm = self.vol_meta.borrow();
      if vm.active_seg_id < target_seg_count {
        Some((vm.active_seg_id, vm.active_seg_off))
      } else {
        None
      }
    };
    let free_head_segs: Vec<u64> = (0..target_seg_count)
      .filter(|&sid| head_live_cnt[sid as usize] == 0 && dest_seg.is_none_or(|(d, _)| d != sid))
      .collect();

    let plan = ShrinkEvacPlan {
      tail_entries,
      head_live_cnt,
      dest_seg,
      free_head_segs,
    };

    // Preflight total head capacity before persisting SHRINK_STATE_EVACUATING so an infeasible
    // shrink request never bricks future opens.
    plan_shrink_evacuation(&plan, seg_bytes)?;

    {
      let mut vm = *self.vol_meta.borrow();
      vm.sb.shrink_target_seg.set(target_seg_count);
      vm.sb.shrink_state.set(SHRINK_STATE_EVACUATING);
      self.persist_superblock_state(&mut vm).await?;
      *self.vol_meta.borrow_mut() = vm;
    }

    let (new_active_id, new_active_off) =
      match self.evacuate_tail_entries_locked(plan, seg_bytes).await {
        Ok(pos) => pos,
        Err(err) => {
          if let Err(rb_err) = self.rollback_evacuating_superblock_locked().await {
            return Err(ObjErr::Backend(
              format!("shrink_to evacuation failed ({err}); superblock rollback failed ({rb_err})")
                .into(),
            ));
          }
          return Err(err);
        }
      };

    {
      let mut vm = *self.vol_meta.borrow();
      vm.active_seg_id = new_active_id;
      vm.active_seg_off = new_active_off;
      vm.next_seg_id = target_seg_count.max(new_active_id + 1);
      vm.sb.shrink_state.set(SHRINK_STATE_DISCARDING);
      self.persist_superblock_state(&mut vm).await?;
      *self.vol_meta.borrow_mut() = vm;
    }
    if self.catalog.borrow().active_seg_id != Some(new_active_id) {
      let (lsm, overlay) = {
        let state = self.catalog.borrow();
        (state.lsm.clone(), state.overlay.clone())
      };
      let (active_entries, _) = collect_active_seg_entries(&lsm, &overlay, new_active_id).await?;
      let mut state = self.catalog.borrow_mut();
      state.active_seg_id = Some(new_active_id);
      state.active_seg_entries = active_entries;
    }

    let discard_len = old_cap.saturating_sub(target_bytes);
    if discard_len > 0 {
      self
        .vol
        .discard(target_bytes, discard_len)
        .await
        .map_err(map_vol_err)?;
      self.vol.flush().await.map_err(map_vol_err)?;
    }

    let mut vm = *self.vol_meta.borrow();
    vm.sb.vol_bytes.set(target_bytes);
    vm.sb.shrink_state.set(SHRINK_STATE_NONE);
    vm.sb.shrink_target_seg.set(u64::MAX);
    self.persist_superblock_state(&mut vm).await?;
    *self.vol_meta.borrow_mut() = vm;
    Ok(())
  }

  /// Flushes the overlay to an L0 immutable LSM segment and runs 10x leveled compaction.
  pub async fn checkpoint_catalog(&self) -> ObjResult<CatalogCheckpointStats> {
    let gate = self.catalog_gate.lock().await;
    let file = self.acquire_cached_lock().await?;
    let _guard = CatalogLockGuard {
      _file: Some(file),
      _gate: gate,
    };
    self.checkpoint_catalog_locked().await
  }

  pub(crate) async fn checkpoint_catalog_locked(&self) -> ObjResult<CatalogCheckpointStats> {
    let catalog_dir = self.cfg.root.join(CATALOG_DIR);
    if self.handle_lease.is_shared() {
      self.reload_catalog_state_only().await?;
    }

    let (lsm, overlay, next_lsn, max_version) = {
      let state = self.catalog.borrow();
      (
        state.lsm.clone(),
        state.overlay.clone(),
        state.next_lsn,
        state.max_version,
      )
    };
    let mut fences: Vec<(String, u64)> = self
      .fence_cache
      .borrow()
      .iter()
      .map(|(scope, epoch)| (scope.clone(), epoch.0))
      .collect();
    fences.sort_unstable_by(|a, b| a.0.cmp(&b.0));

    let (new_lsm, stats) = lsm
      .flush_and_compact(FlushReq {
        catalog_dir: &catalog_dir,
        overlay: &overlay,
        fences: &fences,
        checkpoint_lsn: next_lsn,
        max_version,
        sync_policy: self.cfg.sync_policy,
      })
      .await?;
    self
      .wal_writer
      .lock()
      .await
      .truncate(0, self.cfg.sync_policy)
      .await?;

    let mut state = self.catalog.borrow_mut();
    state.synced_gen = new_lsm.manifest_gen();
    state.lsm = new_lsm;
    state.overlay.clear();
    state.synced_wal_len = 0;
    Ok(stats)
  }

  /// Looks up the latest catalog entry for `key` without reading object payload bytes.
  pub async fn catalog_entry(&self, key: &ObjKey) -> ObjResult<Option<CatalogEntry>> {
    let _guard = self.refresh_catalog_only().await?;
    self.lookup_live_entry_locked(key).await
  }

  /// Opens an ordered bidirectional cursor over the merged catalog LSM segments and WAL overlay.
  pub async fn catalog_cursor(&self) -> ObjResult<CatalogCursor> {
    let _guard = self.refresh_catalog_only().await?;
    let state = self.catalog.borrow();
    Ok(CatalogCursor::new(
      state.lsm.indexes_newest_first(),
      state.overlay.clone(),
    ))
  }

  /// Lists one lexicographically ordered page together with `prefix_block` scan counters.
  pub async fn list_page_with_stats(
    &self,
    req: &ListPageReq,
  ) -> ObjResult<(ListPage, CatalogScanStats)> {
    let _guard = self.refresh_catalog_only().await?;
    let cursor = {
      let state = self.catalog.borrow();
      CatalogCursor::new(state.lsm.indexes_newest_first(), state.overlay.clone())
    };
    list_page_with_cursor(cursor, req).await
  }

  async fn refresh_catalog_only(&self) -> ObjResult<CatalogLockGuard<'_>> {
    let gate = self.catalog_gate.lock().await;
    if self.handle_lease.is_shared() {
      let file = self.acquire_cached_lock().await?;
      self.reload_catalog_state_only().await?;
      Ok(CatalogLockGuard {
        _file: Some(file),
        _gate: gate,
      })
    } else {
      Ok(CatalogLockGuard {
        _file: None,
        _gate: gate,
      })
    }
  }
}

//! Background catalog reload and refresh helpers for `DiskObjStore`.

use std::{
  cell::RefCell,
  io::{Error as StdIoError, ErrorKind as StdErrorKind},
  mem::take,
};

use anydb_spi_obj::{ObjErr, ObjResult, VolStore};
use hio_fs::metadata as hio_metadata;

use super::{
  ReloadSyncCtx, apply_wal_record_with_prev, load_catalog_state_readonly, merge_seg_end,
  record_max_publish, refresh_active_segment_on_reload,
};
use crate::{
  catalog::{
    CATALOG_DIR, CATALOG_WAL_FILE, CatalogLsm, CatalogScanStats, CommitOp, WalTailReader, WalWriter,
  },
  catalog_sync::CatalogState,
  cfg::SyncPolicy,
  seg_io::{map_vol_err, usable_seg_count},
  store::DiskObjStore,
};

struct CatalogRestoreGuard<'a> {
  slot: &'a RefCell<CatalogState>,
  cat: Option<CatalogState>,
}

impl Drop for CatalogRestoreGuard<'_> {
  fn drop(&mut self) {
    if let Some(cat) = self.cat.take() {
      *self.slot.borrow_mut() = cat;
    }
  }
}

struct WalReplayInvalidateGuard<'a, V: VolStore> {
  store: &'a DiskObjStore<V>,
  saw_apply: bool,
  saw_reclaim: bool,
}

impl<V: VolStore> Drop for WalReplayInvalidateGuard<'_, V> {
  fn drop(&mut self) {
    if self.saw_reclaim {
      self.store.bump_reclaim_epoch();
    } else if self.saw_apply {
      self.store.invalidate_catalog_page_cache();
    }
  }
}

impl<V: VolStore> DiskObjStore<V> {
  pub(crate) async fn reload_catalog_state_only(
    &self,
  ) -> ObjResult<(bool, Option<u64>, Option<u64>)> {
    self.probe_cnt.set(self.probe_cnt.get().saturating_add(1));
    let catalog_dir = self.cfg.root.join(CATALOG_DIR);
    let wal_path = catalog_dir.join(CATALOG_WAL_FILE);
    let witness = WalWriter::load_witness_tuple(&catalog_dir).await?;
    let (synced_gen, synced_wal_len, checkpoint_lsn, state_wal_gen) = {
      let state = self.catalog.borrow();
      (
        state.synced_gen,
        state.synced_wal_len,
        state.lsm.checkpoint_lsn(),
        state.wal_gen,
      )
    };
    let active_seg_id = self.vol_meta.borrow().active_seg_id;

    let disk_gen = CatalogLsm::peek_gen(&catalog_dir).await?;
    let mut wal_len = match hio_metadata(&*crate::current_driver_obj()?, &wal_path).await {
      Ok(meta) => meta.size,
      Err(err) => {
        let io: StdIoError = err.into();
        if io.kind() == StdErrorKind::NotFound {
          return Err(ObjErr::Backend(
            "catalog WAL missing on initialized volume".into(),
          ));
        }
        return Err(ObjErr::Io(Box::new(io)));
      }
    };
    let Some(w) = witness else {
      return Err(ObjErr::Backend(
        "catalog witness missing on initialized volume".into(),
      ));
    };
    let [
      w_seq,
      w_commit_lsn,
      w_checkpoint_lsn,
      w_manifest_gen,
      w_wal_gen,
      w_wal_len,
    ] = w;
    if wal_len < w_wal_len {
      return Err(ObjErr::Corrupt {
        expected: w_wal_len.min(u64::from(u32::MAX)) as u32,
        actual: wal_len.min(u64::from(u32::MAX)) as u32,
      });
    }

    // A cancelled append can leave valid frames past the witness boundary on disk.
    let policy = self.cfg.sync_policy;
    // An invalidated handle never writes again, so it only refreshes read-only state.
    let writable = !self.sync_group.handle_invalid.get();
    let stale_tail = policy != SyncPolicy::Buffered
      && writable
      && disk_gen == synced_gen
      && w_wal_gen == state_wal_gen
      && wal_len > w_wal_len;
    if stale_tail {
      // Advance strictly past both the on-disk and local witness sequences so a shared
      // handle never regresses or overwrites an authoritative peer slot.
      let local_witness_seq = self.catalog.borrow().witness_seq;
      let next_seq = w_seq.max(local_witness_seq).saturating_add(1);
      let rollback_meta = [
        next_seq,
        w_commit_lsn,
        w_checkpoint_lsn,
        w_manifest_gen,
        w_wal_gen,
        w_wal_len,
      ];
      self.truncate_stale_wal_tail_locked(rollback_meta).await?;
      wal_len = w_wal_len;
      self.sync_group.wal_tail_dirty.set(false);
    } else if self.sync_group.wal_tail_dirty.get()
      || (writable && self.wal_writer.lock().await.witness_uncertain())
    {
      if writable
        && disk_gen == synced_gen
        && wal_len > synced_wal_len
        && w_wal_len <= synced_wal_len
      {
        self.repair_wal_tail_locked().await?;
        wal_len = synced_wal_len;
      } else {
        self.sync_group.wal_tail_dirty.set(false);
      }
    }

    if disk_gen != synced_gen || wal_len < synced_wal_len {
      // Runtime refresh never truncates the WAL: rollback goes through the reconcile entry.
      let (mut next_state, next_fences, max_seg, max_end) =
        load_catalog_state_readonly(&catalog_dir, &wal_path, active_seg_id, policy).await?;
      next_state.pending_vol_reload = true;
      next_state.pending_max_seg = max_seg;
      next_state.pending_max_end = max_end;
      self
        .bg_compact
        .sync_next_seg_gen(next_state.lsm.next_seg_gen());
      *self.catalog.borrow_mut() = next_state;
      *self.fence_cache.borrow_mut() = next_fences;
      self.bump_reclaim_epoch();
      self.wal_writer.lock().await.reset();
      self.sync_group.wal_tail_dirty.set(false);
      self.manifest_stale.set(false);
      return Ok((true, max_seg, max_end));
    }

    if wal_len > synced_wal_len {
      let mut max_pending_lsn = 0_u64;
      let mut max_seg: Option<u64> = None;
      let mut max_off: Option<u64> = None;
      let mut saw_seg_opened = false;
      let mut lsm_stats = CatalogScanStats::default();
      let mut invalidate_guard = WalReplayInvalidateGuard {
        store: self,
        saw_apply: false,
        saw_reclaim: false,
      };
      let mut reader = WalTailReader::open(&wal_path, synced_wal_len, false).await?;
      while let Some(rec) = reader.next_record().await? {
        max_pending_lsn = max_pending_lsn.max(rec.lsn);
        let witnessed = policy == SyncPolicy::Buffered || rec.lsn <= w_commit_lsn;
        let should_apply = {
          let state = self.catalog.borrow();
          witnessed && rec.lsn > checkpoint_lsn && rec.lsn > state.next_lsn
        };
        if !should_apply {
          continue;
        }
        if matches!(rec.op, CommitOp::SegOpened { .. }) {
          saw_seg_opened = true;
        }
        record_max_publish(&mut max_seg, &mut max_off, &rec.op);
        let prev_lsm_entry = match &rec.op {
          CommitOp::Publish { key, .. } | CommitOp::Tombstone { key, .. } => {
            let lsm_opt = {
              let state = self.catalog.borrow();
              (!state.lsm.is_empty()
                && !state.seg_lsm.seg_table.is_empty()
                && !state.overlay.contains_key(key))
              .then(|| state.lsm.clone())
            };
            match lsm_opt {
              Some(lsm) => lsm.get(key.as_bytes(), &mut lsm_stats).await?,
              None => None,
            }
          }
          _ => None,
        };
        let reclaimed = matches!(rec.op, CommitOp::SegReclaimed { .. });
        let mut state = self.catalog.borrow_mut();
        let mut fence_cache = self.fence_cache.borrow_mut();
        apply_wal_record_with_prev(&mut state, rec, Some(&mut fence_cache), prev_lsm_entry)?;
        drop(fence_cache);
        drop(state);
        invalidate_guard.saw_apply = true;
        invalidate_guard.saw_reclaim |= reclaimed;
      }
      drop(invalidate_guard);
      let valid_len = reader.finish().await?;
      if valid_len < w_wal_len {
        return Err(ObjErr::Corrupt {
          expected: w_wal_len.min(u64::from(u32::MAX)) as u32,
          actual: valid_len.min(u64::from(u32::MAX)) as u32,
        });
      }
      let mut state = self.catalog.borrow_mut();
      if state.next_lsn.max(max_pending_lsn) < w_commit_lsn {
        return Err(ObjErr::Corrupt {
          expected: w_commit_lsn.min(u64::from(u32::MAX)) as u32,
          actual: state.next_lsn.min(u64::from(u32::MAX)) as u32,
        });
      }
      state.synced_wal_len = valid_len;
      if w_seq > state.witness_seq {
        state.witness_seq = w_seq;
        state.wal_gen = w_wal_gen;
      }
      if let (Some(seg), Some(end)) = (max_seg, max_off) {
        let state_ref = &mut *state;
        if saw_seg_opened {
          state_ref.pending_max_seg = Some(seg);
          state_ref.pending_max_end = Some(end);
        } else {
          merge_seg_end(
            &mut state_ref.pending_max_seg,
            &mut state_ref.pending_max_end,
            seg,
            end,
          );
        }
      }
      self.manifest_stale.set(false);
      return Ok((false, max_seg, max_off));
    }

    let mut state = self.catalog.borrow_mut();
    if w_seq > state.witness_seq {
      state.witness_seq = w_seq;
      state.wal_gen = w_wal_gen;
    }
    self.manifest_stale.set(false);
    Ok((false, None, None))
  }

  pub(crate) async fn refresh_catalog_locked(&self) -> ObjResult<()> {
    let _ = self.reload_catalog_state_only().await?;
    let (reloaded, max_seg, max_end, max_sb_seq, need_seed) = {
      let state = self.catalog.borrow();
      (
        state.pending_vol_reload,
        state.pending_max_seg,
        state.pending_max_end,
        state.max_sb_seq,
        state.active_seg_id,
      )
    };

    let mut vm = *self.vol_meta.borrow();
    if reloaded || max_sb_seq > vm.sb.seq.get() {
      Self::sync_superblock_from_disk(&self.vol, &mut vm).await?;
    }
    if reloaded {
      self.vol.refresh_capacity().await.map_err(map_vol_err)?;
    }

    let mut guard = CatalogRestoreGuard {
      slot: &self.catalog,
      cat: Some(take(&mut *self.catalog.borrow_mut())),
    };
    let Some(cat) = guard.cat.as_mut() else {
      return Err(ObjErr::Backend(
        "catalog state missing during reload".into(),
      ));
    };
    let refresh_res = refresh_active_segment_on_reload(
      &self.vol,
      cat,
      &mut vm,
      ReloadSyncCtx {
        wal_writer: &self.wal_writer,
        sync_policy: self.cfg.sync_policy,
        reloaded,
        need_seed,
        max_seg,
        max_end,
        handle_invalid: Some(&self.sync_group.handle_invalid),
        wal_tail_dirty: Some(&self.sync_group.wal_tail_dirty),
      },
    )
    .await;
    if refresh_res.is_ok() {
      cat
        .seg_lsm
        .set_usable_segs(usable_seg_count(self.vol.capacity_byte(), vm.seg_bytes));
      cat.pending_vol_reload = false;
      cat.pending_max_seg = None;
      cat.pending_max_end = None;
    }
    drop(guard);
    refresh_res?;

    if let Some(tp) = self.tail_page.borrow_mut().as_mut()
      && (tp.seg_id != vm.active_seg_id || tp.valid_end != vm.active_seg_off)
    {
      tp.invalidate();
    }
    *self.vol_meta.borrow_mut() = vm;
    Ok(())
  }
}

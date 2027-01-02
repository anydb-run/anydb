//! Catalog checkpoint, lock, staged publish, and cursor read ops.

use std::{
  cell::{Cell, RefCell},
  collections::BTreeMap,
  rc::Rc,
};

use anydb_spi_obj::{
  ListCursor, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, PageBudget,
  ReadPage, ReadPageReq, VolStore,
};
use anydb_spi_type::Epoch;
use hio_exec::try_now_ns;
use hio_fs::{AtomicWrite, sync_dir};
use hio_sync::MutexGuard;

use crate::{
  catalog::{
    CATALOG_DIR, CATALOG_WAL_FILE, CatalogCheckpointStats, CatalogCursor, CatalogEntry,
    CatalogScanStats, CommitOp, CommitRecord, DeltaOp, FlushReq, PageCacheKey, PageCacheKeyRef,
    SegMetaEntry, append_seg_log, insert_page_cache, list_page_with_cursor, lookup_page_cache,
    remove_obsolete_seg_files, remove_seg_gen_files, run_checkpoint_hook, should_roll_seg_log,
    write_seg_snapshot,
  },
  cfg::{LockFileGuard, SyncPolicy, acquire_cached_lock_file},
  format::pack_meta_flags,
  seg_pin::SegPinGuard,
  store::{DiskObjStore, PublishFrameReq, map_io},
};

const CATALOG_WAL_TMP_FILE: &str = "catalog.wal.tmp";

pub(crate) struct CatalogLockGuard<'a> {
  // Drop order matters: release cross-handle file lock before the intra-instance gates.
  _file: LockFileGuard<'a>,
  _reload: MutexGuard<'a, ()>,
  _gate: MutexGuard<'a, ()>,
}

/// Restores dirty segment entries on pre-cutover abort and invalidates the handle
/// if a checkpoint fails or is cancelled after entering manifest rename.
struct CheckpointGuard<'a, V: VolStore> {
  store: &'a DiskObjStore<V>,
  taken_dirty: RefCell<Vec<SegMetaEntry>>,
  manifest_entered: Cell<bool>,
  completed: Cell<bool>,
}

impl<V: VolStore> Drop for CheckpointGuard<'_, V> {
  fn drop(&mut self) {
    if self.completed.get() {
      return;
    }
    if self.manifest_entered.get() {
      self.store.sync_group.handle_invalid.set(true);
      return;
    }
    let taken = self.taken_dirty.borrow();
    if !taken.is_empty() {
      self
        .store
        .catalog
        .borrow_mut()
        .seg_lsm
        .restore_dirty(&taken);
    }
  }
}

impl<V: VolStore> DiskObjStore<V> {
  /// Explicitly marks whether this store handle must probe disk state on every read for cross-process sharing.
  #[must_use]
  pub fn with_shared_catalog(self, shared: bool) -> Self {
    self.handle_lease.set_explicit_shared(shared);
    self
  }

  /// Returns whether this handle shares its catalog directory with another live handle on this core.
  #[must_use]
  pub fn is_catalog_shared(&self) -> bool {
    self.handle_lease.is_shared()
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

  pub(crate) async fn acquire_catalog_lock(&self) -> ObjResult<CatalogLockGuard<'_>> {
    let gate = self.catalog_gate.lock().await;
    let reload = self.reload_gate.lock().await;
    let file = self.acquire_cached_lock().await?;
    Ok(CatalogLockGuard {
      _file: file,
      _reload: reload,
      _gate: gate,
    })
  }

  pub(crate) async fn acquire_write_lock_and_refresh(&self) -> ObjResult<CatalogLockGuard<'_>> {
    self.ensure_writable()?;
    let gate = self.catalog_gate.lock().await;
    let reload = self.reload_gate.lock().await;
    let file = self.acquire_cached_lock().await?;
    if self.needs_catalog_refresh() {
      self.refresh_catalog_locked().await?;
    }
    Ok(CatalogLockGuard {
      _file: file,
      _reload: reload,
      _gate: gate,
    })
  }

  pub(crate) fn stage_publish_frame_locked(&self, req: &PublishFrameReq<'_>) -> ObjResult<ObjMeta> {
    self.sync_group.staged.borrow_mut().has_vol_writes = true;
    let (next_lsn, next_gen) = {
      let staged = self.sync_group.staged.borrow();
      (
        staged.next_lsn.saturating_add(1),
        staged.max_version.saturating_add(1),
      )
    };
    let rec = CommitRecord {
      lsn: next_lsn,
      fence: None,
      op: CommitOp::Publish {
        key: req.key.as_str().to_owned(),
        vol_id: req.seg_id + 1,
        offset: req.frame_off,
        size_byte: req.size_byte,
        stored_len: req.stored_len,
        obj_gen: next_gen,
        etag: req.etag,
        content_digest: req.content_digest,
        checksum_val: req.payload_checksum.value,
        epoch: req.epoch.0,
        meta_flags: pack_meta_flags(
          req.payload_checksum.alg,
          req.stored_codec,
          req.stream_class,
          req.high_entropy,
        ),
      },
    };
    self.stage_record_locked(rec, false)?;
    self.sync_group.staged.borrow_mut().active_seg_off = req.new_end;
    Ok(ObjMeta {
      key: req.key.clone(),
      size_byte: req.size_byte,
      etag: req.etag,
      checksum: req.payload_checksum,
      epoch: req.epoch,
      version: next_gen,
      codec: req.stored_codec,
      high_entropy_hint: req.high_entropy,
      stream_class: req.stream_class,
    })
  }

  /// Flushes the overlay to an L0 immutable LSM segment and runs 10x leveled compaction.
  pub async fn checkpoint_catalog(&self) -> ObjResult<CatalogCheckpointStats> {
    let gate = self.catalog_gate.lock().await;
    let reload = self.reload_gate.lock().await;
    let file = self.acquire_cached_lock().await?;
    let _guard = CatalogLockGuard {
      _file: file,
      _reload: reload,
      _gate: gate,
    };
    self.checkpoint_catalog_locked().await
  }

  pub(crate) async fn checkpoint_catalog_locked(&self) -> ObjResult<CatalogCheckpointStats> {
    let catalog_dir = self.cfg.root.join(CATALOG_DIR);
    if self.needs_catalog_refresh() {
      self.reload_catalog_state_only().await?;
    }
    self.repair_wal_tail_locked().await?;

    let (lsm, overlay, next_lsn, max_version, prev_wal_gen, active_boundary, dirty_cnt) = {
      let state = self.catalog.borrow();
      (
        state.lsm.clone(),
        Rc::clone(&state.overlay),
        state.next_lsn,
        state.max_version,
        state.wal_gen,
        state.seg_lsm.active_boundary,
        state.seg_lsm.dirty_count(),
      )
    };
    let mut fences: Vec<(String, u64)> = self
      .fence_cache
      .borrow()
      .iter()
      .map(|(scope, epoch)| (scope.clone(), epoch.0))
      .collect();
    fences.sort_unstable_by(|a, b| a.0.cmp(&b.0));

    let cur_seg_ref = lsm.seg_table_ref();
    let sync_policy = self.cfg.sync_policy;
    let ckpt_guard = CheckpointGuard {
      store: self,
      taken_dirty: RefCell::new(Vec::new()),
      manifest_entered: Cell::new(false),
      completed: Cell::new(false),
    };
    run_checkpoint_hook("before_seg_log").await?;
    let (next_seg_ref, created_snap_gen) = if should_roll_seg_log(cur_seg_ref, dirty_cnt) {
      let all_entries = self.catalog.borrow().seg_lsm.all_entries();
      let next_ref = write_seg_snapshot(
        &catalog_dir,
        cur_seg_ref.snap_gen,
        &all_entries,
        sync_policy,
      )
      .await?;
      (next_ref, Some(next_ref.snap_gen))
    } else if dirty_cnt > 0 {
      let taken = self.catalog.borrow_mut().seg_lsm.take_dirty_entries();
      let for_append = taken.clone();
      *ckpt_guard.taken_dirty.borrow_mut() = taken;
      let next_ref = append_seg_log(&catalog_dir, cur_seg_ref, &for_append, sync_policy).await?;
      (next_ref, None)
    } else {
      (cur_seg_ref, None)
    };

    let (new_lsm, stats) = match lsm
      .flush_l0_with_seg(
        FlushReq {
          catalog_dir: &catalog_dir,
          overlay: &overlay,
          fences: &fences,
          checkpoint_lsn: next_lsn,
          max_version,
          sync_policy,
        }
        .with_active_boundary(active_boundary)
        .with_seg_ref(next_seg_ref)
        .with_committed(&ckpt_guard.manifest_entered),
        self.bg_compact.next_seg_gen(),
      )
      .await
    {
      Ok(res) => res,
      Err(err) => {
        if !ckpt_guard.manifest_entered.get()
          && let Some(snap_gen) = created_snap_gen
        {
          remove_seg_gen_files(&catalog_dir, snap_gen).await;
        }
        return Err(err);
      }
    };
    drop(overlay);
    let sync_start_ns = try_now_ns().ok();
    let wal_dst = catalog_dir.join(CATALOG_WAL_FILE);
    let driver = crate::current_driver_obj()?;
    let (wal_atomic, wal_file) = AtomicWrite::create(&driver, &wal_dst, Some(CATALOG_WAL_TMP_FILE))
      .await
      .map_err(map_io)?;
    let new_wal_gen = prev_wal_gen.saturating_add(1);
    let new_seq = self.catalog.borrow().witness_seq.saturating_add(1);
    let witness_tup = [
      new_seq,
      next_lsn,
      next_lsn,
      new_lsm.manifest_gen(),
      new_wal_gen,
      0,
    ];
    if let Err(err) = self
      .wal_writer
      .lock()
      .await
      .publish_witness(witness_tup, sync_policy)
      .await
    {
      let _ = wal_file.close().await;
      wal_atomic.abort().await;
      return Err(err);
    }
    if let Err(err) = run_checkpoint_hook("before_wal_commit").await {
      let _ = wal_file.close().await;
      wal_atomic.abort().await;
      return Err(err);
    }
    self.wal_writer.lock().await.reset();
    wal_atomic
      .commit(wal_file, sync_policy.atomic_sync_mode())
      .await
      .map_err(map_io)?;

    // Update in-memory witness state only after both witness publish and WAL cutover succeed.
    self.record_witness_publish(new_seq, new_wal_gen, sync_start_ns);
    self.bg_compact.sync_next_seg_gen(new_lsm.next_seg_gen());
    let old_snap_gen = lsm.seg_snap_gen();
    {
      let mut state = self.catalog.borrow_mut();
      state.synced_gen = new_lsm.manifest_gen();
      state.lsm = new_lsm;
      if let Some(map) = Rc::get_mut(&mut state.overlay) {
        map.clear();
      } else {
        state.overlay = Rc::new(BTreeMap::new());
      }
      state.seg_lsm.sealed_committed_end.clear();
      if created_snap_gen.is_some() {
        state.seg_lsm.clear_dirty();
      }
      state.synced_wal_len = 0;
    }
    self.sync_group.wal_tail_dirty.set(false);
    self.invalidate_catalog_page_cache();
    run_checkpoint_hook("after_wal_commit").await?;
    ckpt_guard.completed.set(true);
    // Defer obsolete segment cleanup until manifest, witness, and WAL cutover all succeed.
    if let Ok(true) =
      remove_obsolete_seg_files(&catalog_dir, old_snap_gen, next_seg_ref.snap_gen).await
      && sync_policy != SyncPolicy::Buffered
    {
      let _ = sync_dir(&*driver, &catalog_dir).await;
    }
    self.maybe_notify_bg_compact();
    Ok(stats)
  }

  /// Looks up the latest committed entry for `key` and pins its segment generation atomically.
  ///
  /// Bypasses `sync_group.staged` and `catalog_gate` so readers never wait on writer flushes or
  /// observe uncommitted staged writes. If `reclaim_epoch` advances across `lsm.get().await`,
  /// retries against the latest committed snapshot before pinning.
  async fn lookup_committed_entry_pinned(
    &self,
    key: &ObjKey,
  ) -> ObjResult<Option<(CatalogEntry, SegPinGuard)>> {
    let mut stats = CatalogScanStats::default();
    loop {
      let epoch_before = self.reclaim_epoch.get();
      let (overlay_hit, lsm) = {
        let state = self.catalog.borrow();
        if let Some(op) = state.overlay.get(key.as_str()) {
          (Some(*op), None)
        } else if state.lsm.is_empty() {
          return Ok(None);
        } else {
          (None, Some(state.lsm.clone()))
        }
      };
      if let Some(op) = overlay_hit {
        return match op {
          DeltaOp::Put(entry) => {
            let pin = self.pin_seg_for_vol_id(entry.vol_id)?;
            Ok(Some((entry, pin)))
          }
          DeltaOp::Tombstone { .. } => Ok(None),
        };
      }
      let Some(lsm) = lsm else {
        return Ok(None);
      };
      let entry_opt = lsm.get(key.as_str().as_bytes(), &mut stats).await?;
      if self.reclaim_epoch.get() != epoch_before || self.manifest_stale.get() {
        if self.manifest_stale.get() {
          self.refresh_shared_catalog_if_needed().await?;
        }
        continue;
      }
      return match entry_opt {
        Some(entry) => {
          let pin = self.pin_seg_for_vol_id(entry.vol_id)?;
          Ok(Some((entry, pin)))
        }
        None => Ok(None),
      };
    }
  }

  /// Refreshes shared-catalog state if needed, then resolves and pins `key` lock-free.
  pub(crate) async fn catalog_entry_pinned(
    &self,
    key: &ObjKey,
  ) -> ObjResult<Option<(CatalogEntry, SegPinGuard)>> {
    self.refresh_shared_catalog_if_needed().await?;
    self.lookup_committed_entry_pinned(key).await
  }

  /// Looks up the latest catalog entry for `key` without reading object payload bytes.
  pub async fn catalog_entry(&self, key: &ObjKey) -> ObjResult<Option<CatalogEntry>> {
    Ok(
      self
        .catalog_entry_pinned(key)
        .await?
        .map(|(entry, _pin)| entry),
    )
  }

  /// Opens an ordered bidirectional cursor over the merged catalog LSM segments and WAL overlay.
  pub async fn catalog_cursor(&self) -> ObjResult<CatalogCursor> {
    self.refresh_shared_catalog_if_needed().await?;
    let state = self.catalog.borrow();
    Ok(CatalogCursor::new(
      state.lsm.segments_newest_first(),
      Rc::clone(&state.overlay),
    ))
  }

  /// Lists one lexicographically ordered page together with `prefix_block` scan counters.
  pub async fn list_page_with_stats(
    &self,
    req: &ListPageReq,
  ) -> ObjResult<(ListPage, CatalogScanStats)> {
    self.refresh_shared_catalog_if_needed().await?;
    let cursor = {
      let state = self.catalog.borrow();
      CatalogCursor::new(state.lsm.segments_newest_first(), Rc::clone(&state.overlay))
    };
    list_page_with_cursor(cursor, req).await
  }

  // Read one committed catalog snapshot without blocking on `catalog_gate`; re-resolve entries
  // if `reclaim_epoch` advances while scanning so every frame read holds a valid generation pin.
  pub(crate) async fn read_catalog_page(&self, req: ReadPageReq<'_>) -> ObjResult<ReadPage> {
    let limit = req.limit()?;
    let mut out = ReadPage::default();
    if limit == 0 {
      return Ok(out);
    }
    self.refresh_shared_catalog_if_needed().await?;
    let mut budget = PageBudget::default();
    match req {
      ReadPageReq::Scan(scan) => {
        let cache_epoch_before = self.catalog_cache_epoch.get();
        let start_after = scan.start_after.as_ref().map(ListCursor::as_str);
        let cache_key_ref = PageCacheKeyRef {
          store_id: self.store_cache_id,
          epoch: cache_epoch_before,
          prefix: scan.prefix.as_ref(),
          start_after,
          limit,
        };
        if let Some(hit) = lookup_page_cache(cache_key_ref) {
          return Ok(hit);
        }
        let epoch_before = self.reclaim_epoch.get();
        let mut cursor = {
          let state = self.catalog.borrow();
          CatalogCursor::new(state.lsm.segments_newest_first(), Rc::clone(&state.overlay))
        };
        cursor.seek_after(&scan.prefix, start_after).await?;
        while let Some((key, mut entry)) = cursor.next_entry().await? {
          if out.item_li.len() == limit {
            out.next_cursor = out
              .item_li
              .last()
              .map(|row| ListCursor::new(row.meta.key.as_str()));
            break;
          }
          // `epoch_before` stays pinned to the cursor's original snapshot; once reclamation
          // advances the epoch (or a cancelled compaction stales the manifest), every remaining
          // cursor yield is re-resolved before pinning.
          let pin = if self.reclaim_epoch.get() != epoch_before || self.manifest_stale.get() {
            if self.manifest_stale.get() {
              self.refresh_shared_catalog_if_needed().await?;
            }
            let Some((fresh, pin)) = self.lookup_committed_entry_pinned(&key).await? else {
              continue;
            };
            entry = fresh;
            pin
          } else {
            self.pin_seg_for_vol_id(entry.vol_id)?
          };
          if !budget.reserve(&key, entry.size_byte)? {
            out.next_cursor = out
              .item_li
              .last()
              .map(|row| ListCursor::new(row.meta.key.as_str()));
            break;
          }
          let data = self.read_entry_slice(&key, &entry, None, &pin).await?;
          out.item_li.push(ObjData {
            meta: entry.into_meta(key),
            data,
          });
        }
        if self.catalog_cache_epoch.get() == cache_epoch_before
          && self.reclaim_epoch.get() == epoch_before
          && !self.manifest_stale.get()
        {
          let cache_key = PageCacheKey {
            store_id: self.store_cache_id,
            epoch: cache_epoch_before,
            prefix: Box::from(scan.prefix.as_ref()),
            start_after: start_after.map(Box::from),
            limit,
          };
          insert_page_cache(cache_key, &out);
        }
      }
      ReadPageReq::KeyList(keys) => {
        for key in keys {
          let Some((entry, pin)) = self.lookup_committed_entry_pinned(key).await? else {
            continue;
          };
          if !budget.reserve(key, entry.size_byte)? {
            return Err(ObjErr::InvalidArg(
              "object batch byte limit exceeded".into(),
            ));
          }
          let data = self.read_entry_slice(key, &entry, None, &pin).await?;
          out.item_li.push(ObjData {
            meta: entry.into_meta(key.clone()),
            data,
          });
        }
      }
    }
    Ok(out)
  }

  async fn refresh_shared_catalog_if_needed(&self) -> ObjResult<()> {
    if !self.needs_catalog_refresh() {
      return Ok(());
    }
    let _reload = self.reload_gate.lock().await;
    let _file = self.acquire_cached_lock().await?;
    let _ = self.reload_catalog_state_only().await?;
    Ok(())
  }

  pub(crate) fn seed_staged_locked(&self) {
    let mut staged = self.sync_group.staged.borrow_mut();
    staged.clear();
    let state = self.catalog.borrow();
    let vm = self.vol_meta.borrow();
    staged.active = true;
    staged.base_wal_len = state.synced_wal_len;
    staged.wal_len = state.synced_wal_len;
    staged.next_lsn = state.next_lsn;
    staged.max_version = state.max_version;
    staged.active_seg_id = vm.active_seg_id;
    staged.active_seg_off = vm.active_seg_off;
  }

  pub(crate) fn reset_staged_locked(&self) {
    self.sync_group.staged.borrow_mut().clear();
  }

  pub(crate) fn current_fence_locked(&self, scope: &str) -> Epoch {
    let staged = self.sync_group.staged.borrow();
    if staged.active
      && let Some(&epoch) = staged.fences.get(scope)
    {
      return epoch;
    }
    drop(staged);
    self
      .fence_cache
      .borrow()
      .get(scope)
      .copied()
      .unwrap_or(Epoch(0))
  }
}

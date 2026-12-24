//! Tail-segment evacuation shrink, catalog checkpoint/cursor ops, and fence file helpers.

use std::{
  io::{Error as StdIoError, ErrorKind as StdErrorKind},
  mem::take,
  path::{Path, PathBuf},
  rc::Rc,
};

use anydb_spi_obj::{ListPage, ListPageReq, ObjErr, ObjKey, ObjResult, VolStore};
use anydb_spi_type::Epoch;
use hio::fs::{open_opt, read, remove_file, rename, sync_dir};

use crate::{
  catalog::{
    CATALOG_DIR, CATALOG_LOCK_FILE, CATALOG_WAL_FILE, CatalogCheckpointStats, CatalogCursor, CatalogEntry, CatalogIndex, CatalogScanStats, CheckpointMeta, CommitOp,
    CommitRecord, append_wal_record, list_page_with_cursor, truncate_wal,
  },
  catalog_sync::{
    CatalogState, apply_wal_record, collect_live_snapshot, resolve_entry_in_state,
  },
  cfg::{ScopeLockGuard, SyncPolicy, acquire_lock_file},
  format::{decode_fence, pack_meta_flags},
  gate::CatalogGateGuard,
  seal::estimate_seal_reserve,
  seg_io::{
    AppendTailCtx, FRAME_HEADER_LEN, FrameSpan, FrameWriteLoc, SEGMENT_HEADER_LEN,
    append_frame_at, map_vol_err, open_fresh_segment, read_frame_into_buf, usable_seg_count,
  },
  seg_proto::{
    SHRINK_STATE_DISCARDING, SHRINK_STATE_EVACUATING, SHRINK_STATE_NONE, SUPERBLOCK_GUARD_SIZE,
  },
  store::{DiskObjStore, FENCE_DIR, TMP_DIR, hex_name, map_io},
};

struct CatalogReadGuard<'a> {
  // Drop order matters: release cross-handle file lock before the intra-instance gate.
  _file: ScopeLockGuard,
  _gate: CatalogGateGuard<'a>,
}

impl<V: VolStore> DiskObjStore<V> {
  /// Generic shrink entrypoint on any `VolStore` (evacuating tail segments + calling `vol.discard`).
  pub async fn shrink_to_generic(&self, target_bytes: u64) -> ObjResult<()> {
    let _cat_gate = self.catalog_gate.acquire().await;
    let lock_path = self.cfg.root.join(CATALOG_DIR).join(CATALOG_LOCK_FILE);
    let _guard = acquire_lock_file(&lock_path, map_io).await?;
    self.refresh_catalog_locked().await?;

    let seg_bytes = self.vol_meta.borrow().seg_bytes;
    let min_bytes = SUPERBLOCK_GUARD_SIZE as u64 + seg_bytes;
    if target_bytes < min_bytes
      || !(target_bytes - SUPERBLOCK_GUARD_SIZE as u64).is_multiple_of(seg_bytes)
    {
      return Err(ObjErr::InvalidArg(
        format!("shrink_to target {target_bytes} must equal 256KiB + N * {seg_bytes} (N >= 1)")
          .into(),
      ));
    }
    let old_cap = self.vol.capacity_byte();
    if target_bytes >= old_cap {
      return Ok(());
    }
    let target_seg_count = usable_seg_count(target_bytes, seg_bytes);

    {
      let mut vm = *self.vol_meta.borrow();
      vm.sb.shrink_target_seg.set(target_seg_count);
      vm.sb.shrink_state.set(SHRINK_STATE_EVACUATING);
      self.persist_superblock_state(&mut vm).await?;
      *self.vol_meta.borrow_mut() = vm;
    }

    let all_live = self.collect_all_live().await?;
    let mut head_live_cnt = vec![0usize; target_seg_count as usize];
    let mut tail_entries: Vec<(String, CatalogEntry)> = Vec::new();
    for (k, entry) in &all_live {
      if entry.vol_id == 0 {
        continue;
      }
      let seg_id = entry.vol_id - 1;
      if seg_id < target_seg_count {
        head_live_cnt[seg_id as usize] += 1;
      } else {
        tail_entries.push((k.clone(), *entry));
      }
    }

    let mut dest_seg: Option<(u64, u64)> = {
      let vm = self.vol_meta.borrow();
      if vm.active_seg_id < target_seg_count {
        Some((vm.active_seg_id, vm.active_seg_off))
      } else {
        None
      }
    };
    let mut free_head_segs: Vec<u64> = (0..target_seg_count)
      .filter(|&sid| head_live_cnt[sid as usize] == 0 && dest_seg.is_none_or(|(d, _)| d != sid))
      .collect();

    let mut tail = self.tail_page.borrow_mut().take();
    if !tail_entries.is_empty() && dest_seg.is_none() {
      if let Some(sid) = free_head_segs.pop() {
        let lsn = self.catalog.borrow().next_lsn;
        open_fresh_segment(&self.vol, sid, seg_bytes, lsn, &mut tail).await?;
        dest_seg = Some((sid, SEGMENT_HEADER_LEN));
      } else {
        *self.tail_page.borrow_mut() = tail;
        let mut vm = *self.vol_meta.borrow();
        vm.sb.shrink_state.set(SHRINK_STATE_NONE);
        vm.sb.shrink_target_seg.set(u64::MAX);
        self.persist_superblock_state(&mut vm).await?;
        *self.vol_meta.borrow_mut() = vm;
        return Err(ObjErr::Backend(
          "no head segments available to evacuate tail objects during shrink_to".into(),
        ));
      }
    }

    let wal_path = self.cfg.root.join(CATALOG_DIR).join(CATALOG_WAL_FILE);
    let mut read_buf = take(&mut *self.read_scratch.borrow_mut());
    let mut write_buf = take(&mut *self.write_scratch.borrow_mut());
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
        &mut read_buf,
      )
      .await?;
      let key_slice = &read_buf[key_start..payload_start];
      let stored_slice = &read_buf[payload_start..payload_start + entry.stored_len as usize];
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
        open_fresh_segment(&self.vol, next_head, seg_bytes, lsn, &mut tail).await?;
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
        &hdr,
        key_slice,
        stored_slice,
        AppendTailCtx {
          tail: &mut tail,
          write_scratch: &mut write_buf,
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
        fence_scope: None,
        fence_epoch: 0,
        op: CommitOp::Publish {
          key: k_str,
          vol_id: cur_seg + 1,
          offset: cur_off,
          size_byte: entry.size_byte,
          stored_len: entry.stored_len,
          key_len: entry.key_len,
          obj_gen: entry.obj_gen,
          etag: entry.etag,
          checksum_alg: entry.checksum.alg.tag(),
          checksum_val: entry.checksum.value,
          epoch: entry.epoch.0,
          meta_flags: pack_meta_flags(entry.codec, entry.stream_class, entry.high_entropy_hint),
        },
      };
      let new_wal_len =
        append_wal_record(&wal_path, cur_wal_len, &rec, self.cfg.sync_policy).await?;
      let mut state = self.catalog.borrow_mut();
      apply_wal_record(&mut state, rec, None);
      state.synced_wal_len = new_wal_len;
    }

    let (new_active_id, new_active_off) = if let Some((sid, off)) = dest_seg {
      (sid, off)
    } else if let Some(sid) = free_head_segs.pop() {
      let lsn = self.catalog.borrow().next_lsn;
      open_fresh_segment(&self.vol, sid, seg_bytes, lsn, &mut tail).await?;
      (sid, SEGMENT_HEADER_LEN)
    } else {
      (0, self.vol_meta.borrow().active_seg_off)
    };
    if let Some(tp) = tail.as_mut()
      && (tp.seg_id != new_active_id || tp.valid_end != new_active_off)
    {
      tp.invalidate();
    }
    *self.tail_page.borrow_mut() = tail;
    if read_buf.capacity() <= 1024 * 1024 {
      *self.read_scratch.borrow_mut() = read_buf;
    }
    if write_buf.capacity() <= 1024 * 1024 {
      *self.write_scratch.borrow_mut() = write_buf;
    }

    {
      let mut vm = *self.vol_meta.borrow();
      vm.active_seg_id = new_active_id;
      vm.active_seg_off = new_active_off;
      vm.next_seg_id = target_seg_count.max(new_active_id + 1);
      vm.sb.shrink_state.set(SHRINK_STATE_DISCARDING);
      self.persist_superblock_state(&mut vm).await?;
      *self.vol_meta.borrow_mut() = vm;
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

  /// Compacts the unified catalog WAL into a fresh `prefix_block` + `eliasfano` `catalog.idx` checkpoint.
  pub async fn checkpoint_catalog(&self) -> ObjResult<CatalogCheckpointStats> {
    let _cat_gate = self.catalog_gate.acquire().await;
    let lock_path = self.cfg.root.join(CATALOG_DIR).join(CATALOG_LOCK_FILE);
    let _guard = acquire_lock_file(&lock_path, map_io).await?;

    let catalog_dir = self.cfg.root.join(CATALOG_DIR);
    let wal_path = catalog_dir.join(CATALOG_WAL_FILE);
    self.reload_catalog_state_only().await?;

    let (snap_state, next_lsn, max_version, next_gen) = {
      let state = self.catalog.borrow();
      let snap = CatalogState {
        index: state.index.clone(),
        overlay: state.overlay.clone(),
        ..Default::default()
      };
      let next_gen = state.index.as_ref().map_or(1, |idx| idx.meta().idx_gen + 1);
      (snap, state.next_lsn, state.max_version, next_gen)
    };
    let merged = collect_live_snapshot(&snap_state).await?;
    let meta = CheckpointMeta {
      checkpoint_lsn: next_lsn,
      max_version,
      idx_gen: next_gen,
    };

    let idx =
      CatalogIndex::write_sorted_checkpoint(&catalog_dir, merged, meta, self.cfg.sync_policy)
        .await?;
    let stats = idx.checkpoint_stats();
    truncate_wal(&wal_path, 0, self.cfg.sync_policy)?;

    let mut state = self.catalog.borrow_mut();
    state.synced_idx_gen = idx.meta().idx_gen;
    state.index = Some(Rc::new(idx));
    state.overlay.clear();
    state.synced_wal_len = 0;
    Ok(stats)
  }

  /// Looks up the latest catalog entry for `key` without reading object payload bytes.
  pub async fn catalog_entry(&self, key: &ObjKey) -> ObjResult<Option<CatalogEntry>> {
    let _guard = self.refresh_catalog_only().await?;
    let (idx, overlay) = {
      let state = self.catalog.borrow();
      (state.index.clone(), state.overlay.clone())
    };
    let tmp_state = CatalogState {
      index: idx,
      overlay,
      ..Default::default()
    };
    resolve_entry_in_state(&tmp_state, key.as_str()).await
  }

  /// Opens an ordered bidirectional cursor over the merged catalog checkpoint and WAL overlay.
  pub async fn catalog_cursor(&self) -> ObjResult<CatalogCursor> {
    let _guard = self.refresh_catalog_only().await?;
    let state = self.catalog.borrow();
    Ok(CatalogCursor::new(
      state.index.clone(),
      state.overlay.clone(),
    ))
  }

  /// Lists one lexicographically ordered page together with `prefix_block` scan counters.
  pub async fn list_page_with_stats(&self, req: &ListPageReq) -> ObjResult<(ListPage, CatalogScanStats)> {
    let _guard = self.refresh_catalog_only().await?;
    let cursor = {
      let state = self.catalog.borrow();
      CatalogCursor::new(state.index.clone(), state.overlay.clone())
    };
    list_page_with_cursor(cursor, req).await
  }

  async fn refresh_catalog_only(&self) -> ObjResult<CatalogReadGuard<'_>> {
    let gate = self.catalog_gate.acquire().await;
    let lock_path = self.cfg.root.join(CATALOG_DIR).join(CATALOG_LOCK_FILE);
    let file = acquire_lock_file(&lock_path, map_io).await?;
    self.reload_catalog_state_only().await?;
    Ok(CatalogReadGuard {
      _file: file,
      _gate: gate,
    })
  }

  pub(crate) async fn collect_all_live(&self) -> ObjResult<Vec<(String, CatalogEntry)>> {
    let (idx, overlay) = {
      let state = self.catalog.borrow();
      (state.index.clone(), state.overlay.clone())
    };
    let tmp = CatalogState {
      index: idx,
      overlay,
      ..Default::default()
    };
    collect_live_snapshot(&tmp).await
  }

  pub(crate) async fn collect_seg_live_entries(&self, seg_id: u64) -> ObjResult<Vec<(String, u64)>> {
    let target_vol_id = seg_id + 1;
    let live = self.collect_all_live().await?;
    Ok(
      live
        .into_iter()
        .filter(|(_, e)| e.vol_id == target_vol_id)
        .map(|(k, e)| (k, e.offset))
        .collect(),
    )
  }

  pub(crate) fn fence_path(&self, scope: &str) -> PathBuf {
    self.cfg.root.join(FENCE_DIR).join(hex_name(scope, "fence"))
  }

  pub(crate) async fn read_stored_fence(&self, scope: &str) -> ObjResult<Epoch> {
    let path = self.fence_path(scope);
    let raw = match read(&path).await {
      Ok(bytes) => bytes,
      Err(err) => {
        let io: StdIoError = err.into();
        if io.kind() == StdErrorKind::NotFound {
          return Ok(Epoch(0));
        }
        return Err(ObjErr::Io(Box::new(io)));
      }
    };
    let disk_epoch = decode_fence(&raw)?;
    let mut cache = self.fence_cache.borrow_mut();
    let entry = cache.entry(scope.to_owned()).or_insert(Epoch(0));
    if disk_epoch > *entry {
      *entry = disk_epoch;
    }
    Ok(*entry)
  }

  pub(crate) async fn write_atomic_fence(&self, path: &Path, bytes: &[u8]) -> ObjResult<()> {
    let seq = self.tmp_seq.get();
    self.tmp_seq.set(seq.wrapping_add(1));
    let tmp = self
      .cfg
      .root
      .join(TMP_DIR)
      .join(format!("fence-{}-{seq}.tmp", self.instance_id));

    let res = async {
      let file = open_opt()
        .write(true)
        .create_new(true)
        .open(&tmp)
        .await
        .map_err(map_io)?;
      let (w_res, _) = file.write_all_at(bytes.to_vec(), 0).await;
      w_res.map_err(map_io)?;
      match self.cfg.sync_policy {
        SyncPolicy::Buffered => {}
        SyncPolicy::SyncData => file.sync_data().await.map_err(map_io)?,
        SyncPolicy::SyncAll => file.sync_all().await.map_err(map_io)?,
      }
      file.close().await.map_err(map_io)?;
      rename(&tmp, path).await.map_err(map_io)?;
      if self.cfg.sync_policy == SyncPolicy::SyncAll
        && let Some(parent) = path.parent()
      {
        sync_dir(parent).await.map_err(map_io)?;
      }
      Ok(())
    }
    .await;

    if res.is_err() {
      let _ = remove_file(&tmp).await;
    }
    res
  }
}

//! Incremental catalog checkpoint + WAL synchronization helpers for `DiskObjStore`.

use std::{
  collections::BTreeMap,
  io::{Error as StdIoError, ErrorKind as StdErrorKind},
  mem::take,
  path::Path,
  rc::Rc,
};

use anydb_spi_obj::{Checksum, ChecksumAlg, ObjErr, ObjResult, VolStore};
use anydb_spi_type::Epoch;
use hio::fs::metadata as hio_metadata;
use ihash::HashMap;

use crate::{
  catalog::{
    CATALOG_DIR, CATALOG_IDX_FILE, CATALOG_WAL_FILE, CatalogCursor, CatalogEntry, CatalogIndex,
    CatalogScanStats, CommitOp, CommitRecord, DeltaOp, append_wal_record, read_wal_tail,
  },
  cfg::SyncPolicy,
  format::unpack_meta_flags,
  seg_io::{
    FRAME_HEADER_LEN, SEGMENT_HEADER_LEN, read_superblocks, write_superblock_slot,
  },
  seg_proto::{SUPERBLOCK_SLOT_A_OFFSET, SUPERBLOCK_SLOT_B_OFFSET},
  store::{DiskObjStore, VolRuntimeMeta},
};

#[derive(Default)]
pub(crate) struct CatalogState {
  pub(crate) index: Option<Rc<CatalogIndex>>,
  pub(crate) overlay: BTreeMap<String, DeltaOp>,
  pub(crate) next_lsn: u64,
  pub(crate) max_version: u64,
  pub(crate) max_sb_seq: u64,
  pub(crate) synced_idx_gen: u64,
  pub(crate) synced_wal_len: u64,
}

fn record_max_publish(max_seg: &mut Option<u64>, max_end: &mut Option<u64>, op: &CommitOp) {
  if let CommitOp::Publish {
    vol_id,
    offset,
    key_len,
    stored_len,
    ..
  } = op
    && *vol_id > 0
  {
    let seg_id = vol_id - 1;
    let frame_end = offset
      .saturating_add(FRAME_HEADER_LEN)
      .saturating_add(u64::from(*key_len))
      .saturating_add(u64::from(*stored_len));
    match *max_seg {
      None => {
        *max_seg = Some(seg_id);
        *max_end = Some(frame_end);
      }
      Some(cur_seg) if seg_id > cur_seg => {
        *max_seg = Some(seg_id);
        *max_end = Some(frame_end);
      }
      Some(cur_seg) if seg_id == cur_seg => {
        *max_end = Some(max_end.unwrap_or(0).max(frame_end));
      }
      _ => {}
    }
  }
}

pub(crate) async fn load_catalog_state(
  idx_path: &Path,
  wal_path: &Path,
  state: &mut CatalogState,
  mut fence_cache: Option<&mut HashMap<String, Epoch>>,
) -> ObjResult<(Option<u64>, Option<u64>)> {
  state.overlay.clear();
  state.max_sb_seq = 0;
  let idx_exists = match hio_metadata(idx_path).await {
    Ok(_) => true,
    Err(err) => {
      let io: StdIoError = err.into();
      if io.kind() == StdErrorKind::NotFound {
        false
      } else {
        return Err(ObjErr::Io(Box::new(io)));
      }
    }
  };
  if idx_exists {
    let idx = CatalogIndex::open(idx_path.to_path_buf()).await?;
    let meta = idx.meta();
    state.next_lsn = meta.checkpoint_lsn;
    state.max_version = meta.max_version;
    state.synced_idx_gen = meta.idx_gen;
    state.index = Some(Rc::new(idx));
  } else {
    state.next_lsn = 0;
    state.max_version = 0;
    state.synced_idx_gen = 0;
    state.index = None;
  }

  let (records, valid_len) = read_wal_tail(wal_path, 0, true).await?;
  state.synced_wal_len = valid_len;
  let mut max_seg: Option<u64> = None;
  let mut max_off: Option<u64> = None;
  for rec in records {
    record_max_publish(&mut max_seg, &mut max_off, &rec.op);
    apply_wal_record(state, rec, fence_cache.as_deref_mut());
  }
  Ok((max_seg, max_off))
}

pub(crate) async fn reload_catalog_if_needed(
  idx_path: &Path,
  wal_path: &Path,
  state: &mut CatalogState,
  mut fence_cache: Option<&mut HashMap<String, Epoch>>,
) -> ObjResult<(bool, Option<u64>, Option<u64>)> {
  let disk_gen = CatalogIndex::peek_footer(idx_path)
    .await?
    .map_or(0, |m| m.idx_gen);
  let wal_len = match hio_metadata(wal_path).await {
    Ok(meta) => meta.size,
    Err(err) => {
      let io: StdIoError = err.into();
      if io.kind() == StdErrorKind::NotFound {
        0
      } else {
        return Err(ObjErr::Io(Box::new(io)));
      }
    }
  };
  if disk_gen != state.synced_idx_gen || wal_len < state.synced_wal_len {
    let (s, o) = load_catalog_state(idx_path, wal_path, state, fence_cache).await?;
    return Ok((true, s, o));
  }
  if wal_len > state.synced_wal_len {
    let (records, valid_len) = read_wal_tail(wal_path, state.synced_wal_len, false).await?;
    let checkpoint_lsn = state.index.as_ref().map_or(0, |idx| idx.meta().checkpoint_lsn);
    let mut max_seg: Option<u64> = None;
    let mut max_off: Option<u64> = None;
    for rec in records {
      if rec.lsn > checkpoint_lsn && rec.lsn > state.next_lsn {
        record_max_publish(&mut max_seg, &mut max_off, &rec.op);
        apply_wal_record(state, rec, fence_cache.as_deref_mut());
      }
    }
    state.synced_wal_len = valid_len;
    return Ok((false, max_seg, max_off));
  }
  Ok((false, None, None))
}

pub(crate) fn apply_wal_record(
  state: &mut CatalogState,
  rec: CommitRecord,
  mut fence_cache: Option<&mut HashMap<String, Epoch>>,
) {
  state.next_lsn = state.next_lsn.max(rec.lsn);
  if let (Some(scope), Some(cache)) = (&rec.fence_scope, fence_cache.as_deref_mut()) {
    let entry = cache.entry(scope.clone()).or_insert(Epoch(0));
    if rec.fence_epoch > entry.0 {
      *entry = Epoch(rec.fence_epoch);
    }
  }
  match rec.op {
    CommitOp::Publish {
      key,
      vol_id,
      offset,
      size_byte,
      stored_len,
      key_len,
      obj_gen,
      etag,
      checksum_alg,
      checksum_val,
      epoch,
      meta_flags,
    } => {
      if let (Ok(alg), Ok((codec, stream_class, high_entropy_hint))) = (
        ChecksumAlg::from_tag(checksum_alg),
        unpack_meta_flags(meta_flags),
      ) {
        state.max_version = state.max_version.max(obj_gen);
        state.overlay.insert(
          key,
          DeltaOp::Put(CatalogEntry {
            vol_id,
            offset,
            size_byte,
            stored_len,
            key_len,
            obj_gen,
            etag,
            checksum: Checksum::new(alg, checksum_val),
            epoch: Epoch(epoch),
            lsn: rec.lsn,
            codec,
            high_entropy_hint,
            stream_class,
          }),
        );
      }
    }
    CommitOp::Tombstone { key, epoch } => {
      state.overlay.insert(
        key,
        DeltaOp::Tombstone {
          lsn: rec.lsn,
          epoch: Epoch(epoch),
        },
      );
    }
    CommitOp::EpochFence { scope, epoch } => {
      if let Some(cache) = fence_cache {
        let entry = cache.entry(scope).or_insert(Epoch(0));
        if epoch > entry.0 {
          *entry = Epoch(epoch);
        }
      }
    }
    CommitOp::SuperblockSync { seq } => {
      state.max_sb_seq = state.max_sb_seq.max(seq);
    }
  }
}

pub(crate) async fn resolve_entry_in_state(
  state: &CatalogState,
  key: &str,
) -> ObjResult<Option<CatalogEntry>> {
  if let Some(op) = state.overlay.get(key) {
    return match op {
      DeltaOp::Put(entry) => Ok(Some(*entry)),
      DeltaOp::Tombstone { .. } => Ok(None),
    };
  }
  if let Some(idx) = &state.index {
    let mut stats = CatalogScanStats::default();
    return idx.get(key.as_bytes(), &mut stats).await;
  }
  Ok(None)
}

pub(crate) async fn collect_live_snapshot(
  state: &CatalogState,
) -> ObjResult<Vec<(String, CatalogEntry)>> {
  let mut cursor = CatalogCursor::new(state.index.clone(), state.overlay.clone());
  cursor.seek_prefix("").await?;
  let mut out = Vec::new();
  while let Some((key, entry)) = cursor.next_entry().await? {
    out.push((key.as_str().to_owned(), entry));
  }
  Ok(out)
}

async fn write_superblock_and_build_sync<V: VolStore>(
  vol: &V,
  vm: &mut VolRuntimeMeta,
  catalog_epoch: u64,
  next_lsn: u64,
) -> ObjResult<CommitRecord> {
  vm.sb.seq.set(vm.sb.seq.get().saturating_add(1));
  vm.sb.active_seg_id.set(vm.active_seg_id);
  vm.sb.active_seg_off.set(vm.active_seg_off);
  vm.sb.next_seg_id.set(vm.next_seg_id);
  vm.sb.catalog_epoch.set(catalog_epoch);
  let slot = vm.next_sb_slot;
  write_superblock_slot(vol, &mut vm.sb, slot).await?;
  vm.next_sb_slot = if slot == SUPERBLOCK_SLOT_A_OFFSET {
    SUPERBLOCK_SLOT_B_OFFSET
  } else {
    SUPERBLOCK_SLOT_A_OFFSET
  };
  Ok(CommitRecord {
    lsn: next_lsn,
    fence_scope: None,
    fence_epoch: 0,
    op: CommitOp::SuperblockSync {
      seq: vm.sb.seq.get(),
    },
  })
}

impl<V: VolStore> DiskObjStore<V> {
  pub(crate) async fn sync_superblock_from_disk(vol: &V, vm: &mut VolRuntimeMeta) -> ObjResult<()> {
    if let Some((disk_sb, next_slot)) = read_superblocks(vol).await?
      && disk_sb.seq.get() > vm.sb.seq.get()
    {
      vm.sb = disk_sb;
      vm.next_sb_slot = next_slot;
      vm.active_seg_id = disk_sb.active_seg_id.get();
      vm.active_seg_off = disk_sb.active_seg_off.get().max(SEGMENT_HEADER_LEN);
      vm.next_seg_id = disk_sb.next_seg_id.get();
      vm.seg_bytes = disk_sb.seg_bytes.get();
    }
    Ok(())
  }

  pub(crate) async fn persist_superblock_with_cat(
    vol: &V,
    wal_path: &Path,
    sync_policy: SyncPolicy,
    cat: &mut CatalogState,
    vm: &mut VolRuntimeMeta,
  ) -> ObjResult<()> {
    let rec = write_superblock_and_build_sync(
      vol,
      vm,
      cat.next_lsn,
      cat.next_lsn.saturating_add(1),
    )
    .await?;
    let new_wal_len = append_wal_record(wal_path, cat.synced_wal_len, &rec, sync_policy).await?;
    apply_wal_record(cat, rec, None);
    cat.synced_wal_len = new_wal_len;
    Ok(())
  }

  pub(crate) async fn persist_superblock_state(&self, vm: &mut VolRuntimeMeta) -> ObjResult<()> {
    let wal_path = self.cfg.root.join(CATALOG_DIR).join(CATALOG_WAL_FILE);
    let (catalog_epoch, next_lsn) = {
      let state = self.catalog.borrow();
      (state.next_lsn, state.next_lsn.saturating_add(1))
    };
    let rec = write_superblock_and_build_sync(&self.vol, vm, catalog_epoch, next_lsn).await?;
    let cur_wal_len = self.catalog.borrow().synced_wal_len;
    let new_wal_len =
      append_wal_record(&wal_path, cur_wal_len, &rec, self.cfg.sync_policy).await?;
    let mut state = self.catalog.borrow_mut();
    apply_wal_record(&mut state, rec, None);
    state.synced_wal_len = new_wal_len;
    Ok(())
  }

  pub(crate) async fn reload_catalog_state_only(&self) -> ObjResult<(bool, Option<u64>, Option<u64>)> {
    let idx_path = self.cfg.root.join(CATALOG_DIR).join(CATALOG_IDX_FILE);
    let wal_path = self.cfg.root.join(CATALOG_DIR).join(CATALOG_WAL_FILE);
    let mut state = take(&mut *self.catalog.borrow_mut());
    let mut fc = take(&mut *self.fence_cache.borrow_mut());
    let res = reload_catalog_if_needed(&idx_path, &wal_path, &mut state, Some(&mut fc)).await;
    *self.catalog.borrow_mut() = state;
    *self.fence_cache.borrow_mut() = fc;
    res
  }

  pub(crate) async fn refresh_catalog_locked(&self) -> ObjResult<()> {
    let (reloaded, max_seg, max_end) = self.reload_catalog_state_only().await?;
    let max_sb_seq = self.catalog.borrow().max_sb_seq;

    let mut vm = *self.vol_meta.borrow();
    if reloaded || max_sb_seq > vm.sb.seq.get() {
      Self::sync_superblock_from_disk(&self.vol, &mut vm).await?;
    }
    if reloaded {
      let _ = self.vol.refresh_capacity().await;
    }
    if let (Some(seg), Some(frame_end)) = (max_seg, max_end)
      && seg == vm.active_seg_id
    {
      vm.active_seg_off = vm.active_seg_off.max(frame_end);
    } else if reloaded && max_seg.is_none() && self.catalog.borrow().index.is_some() {
      let target_vol_id = vm.active_seg_id + 1;
      for (_, entry) in self.collect_all_live().await? {
        if entry.vol_id == target_vol_id {
          let end = entry
            .offset
            .saturating_add(FRAME_HEADER_LEN)
            .saturating_add(u64::from(entry.key_len))
            .saturating_add(u64::from(entry.stored_len));
          vm.active_seg_off = vm.active_seg_off.max(end);
        }
      }
    }
    if let Some(tp) = self.tail_page.borrow_mut().as_mut()
      && (tp.seg_id != vm.active_seg_id || tp.valid_end != vm.active_seg_off)
    {
      tp.invalidate();
    }
    *self.vol_meta.borrow_mut() = vm;
    Ok(())
  }
}

//! Incremental catalog LSM + streaming WAL synchronization helpers for `DiskObjStore`.

use std::{
  collections::BTreeMap,
  io::{Error as StdIoError, ErrorKind as StdErrorKind},
  path::Path,
};

use anydb_spi_obj::{Checksum, ObjErr, ObjResult, VolStore};
use anydb_spi_type::Epoch;
use hio::fs::metadata as hio_metadata;
use ihash::HashMap;

use crate::{
  catalog::{
    CATALOG_DIR, CATALOG_WAL_FILE, CatalogCursor, CatalogEntry, CatalogLsm, CommitOp, CommitRecord,
    DeltaOp, WalWriter, read_wal_tail_streaming,
  },
  cfg::SyncPolicy,
  format::unpack_meta_flags,
  seg_io::{FRAME_HEADER_LEN, SEGMENT_HEADER_LEN, read_superblocks, write_superblock_quorum},
  store::{DiskObjStore, VolRuntimeMeta},
};

#[derive(Default)]
pub(crate) struct CatalogState {
  pub(crate) lsm: CatalogLsm,
  pub(crate) overlay: BTreeMap<String, DeltaOp>,
  pub(crate) active_seg_id: Option<u64>,
  pub(crate) active_seg_entries: HashMap<String, u64>,
  pub(crate) next_lsn: u64,
  pub(crate) max_version: u64,
  pub(crate) max_sb_seq: u64,
  pub(crate) synced_gen: u64,
  pub(crate) synced_wal_len: u64,
  pub(crate) pending_vol_reload: bool,
  pub(crate) pending_max_seg: Option<u64>,
  pub(crate) pending_max_end: Option<u64>,
}

impl CatalogState {
  pub(crate) fn rotate_active_seg(&mut self, new_seg_id: u64) {
    self.active_seg_id = Some(new_seg_id);
    self.active_seg_entries.clear();
  }
}

fn merge_seg_end(
  max_seg: &mut Option<u64>,
  max_end: &mut Option<u64>,
  seg_id: u64,
  frame_end: u64,
) {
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

fn record_max_publish(max_seg: &mut Option<u64>, max_end: &mut Option<u64>, op: &CommitOp) {
  if let CommitOp::Publish {
    key,
    vol_id,
    offset,
    stored_len,
    ..
  } = op
    && *vol_id > 0
  {
    let seg_id = vol_id - 1;
    let frame_end = offset
      .saturating_add(FRAME_HEADER_LEN)
      .saturating_add(key.len() as u64)
      .saturating_add(u64::from(*stored_len));
    merge_seg_end(max_seg, max_end, seg_id, frame_end);
  }
}

pub(crate) async fn load_catalog_state(
  catalog_dir: &Path,
  wal_path: &Path,
) -> ObjResult<(
  CatalogState,
  HashMap<String, Epoch>,
  Option<u64>,
  Option<u64>,
)> {
  let lsm = CatalogLsm::open(catalog_dir).await?;
  let mut next = CatalogState {
    next_lsn: lsm.checkpoint_lsn(),
    max_version: lsm.max_version(),
    synced_gen: lsm.manifest_gen(),
    ..Default::default()
  };
  let mut fence_cache = HashMap::default();
  for (scope, epoch) in lsm.fences() {
    fence_cache.insert(scope.clone(), Epoch(*epoch));
  }
  next.lsm = lsm;

  let mut max_seg: Option<u64> = None;
  let mut max_off: Option<u64> = None;
  let valid_len = read_wal_tail_streaming(wal_path, 0, true, |rec| {
    record_max_publish(&mut max_seg, &mut max_off, &rec.op);
    apply_wal_record(&mut next, rec, Some(&mut fence_cache))
  })
  .await?;
  next.synced_wal_len = valid_len;
  Ok((next, fence_cache, max_seg, max_off))
}

pub(crate) fn apply_wal_record(
  state: &mut CatalogState,
  rec: CommitRecord,
  mut fence_cache: Option<&mut HashMap<String, Epoch>>,
) -> ObjResult<()> {
  state.next_lsn = state.next_lsn.max(rec.lsn);
  if let (Some((scope, fence_epoch)), Some(cache)) = (&rec.fence, fence_cache.as_deref_mut()) {
    let entry = cache.entry(scope.clone()).or_insert(Epoch(0));
    if *fence_epoch > entry.0 {
      *entry = Epoch(*fence_epoch);
    }
  }
  match rec.op {
    CommitOp::Publish {
      key,
      vol_id,
      offset,
      size_byte,
      stored_len,
      obj_gen,
      etag,
      checksum_val,
      epoch,
      meta_flags,
    } => {
      let key_len = u16::try_from(key.len()).map_err(|_| ObjErr::Corrupt {
        expected: u32::from(u16::MAX),
        actual: key.len().min(u32::MAX as usize) as u32,
      })?;
      let (alg, codec, stream_class, high_entropy_hint) = unpack_meta_flags(meta_flags)?;
      state.max_version = state.max_version.max(obj_gen);
      if let Some(seg_id) = state.active_seg_id {
        if vol_id == seg_id + 1 {
          state.active_seg_entries.insert(key.clone(), offset);
        } else {
          state.active_seg_entries.remove(&key);
        }
      }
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
    CommitOp::Tombstone { key, epoch } => {
      if state.active_seg_id.is_some() {
        state.active_seg_entries.remove(&key);
      }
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
  Ok(())
}

pub(crate) async fn collect_active_seg_entries(
  lsm: &CatalogLsm,
  overlay: &BTreeMap<String, DeltaOp>,
  active_seg_id: u64,
) -> ObjResult<(HashMap<String, u64>, Option<u64>)> {
  let target_vol_id = active_seg_id + 1;
  let mut active_entries = HashMap::default();
  let mut max_end: Option<u64> = None;

  if !lsm.is_empty() {
    let mut cursor = CatalogCursor::new(lsm.indexes_newest_first(), overlay.clone());
    cursor.seek_prefix("").await?;
    while let Some((key, entry)) = cursor.next_entry().await? {
      if entry.vol_id == target_vol_id {
        let end = entry
          .offset
          .saturating_add(FRAME_HEADER_LEN)
          .saturating_add(u64::from(entry.key_len))
          .saturating_add(u64::from(entry.stored_len));
        max_end = Some(max_end.unwrap_or(0).max(end));
        active_entries.insert(key.as_str().to_owned(), entry.offset);
      }
    }
  } else {
    for (k, op) in overlay {
      if let DeltaOp::Put(entry) = op
        && entry.vol_id == target_vol_id
      {
        let end = entry
          .offset
          .saturating_add(FRAME_HEADER_LEN)
          .saturating_add(u64::from(entry.key_len))
          .saturating_add(u64::from(entry.stored_len));
        max_end = Some(max_end.unwrap_or(0).max(end));
        active_entries.insert(k.clone(), entry.offset);
      }
    }
  }

  Ok((active_entries, max_end))
}

async fn write_superblock_and_build_sync<V: VolStore>(
  vol: &V,
  vm: &mut VolRuntimeMeta,
  catalog_epoch: u64,
  next_lsn: u64,
) -> ObjResult<CommitRecord> {
  vm.sb.active_seg_id.set(vm.active_seg_id);
  vm.sb.next_seg_id.set(vm.next_seg_id);
  vm.sb.catalog_epoch.set(catalog_epoch);
  vm.sb.advance_chain();
  write_superblock_quorum(vol, &mut vm.sb).await?;
  Ok(CommitRecord {
    lsn: next_lsn,
    fence: None,
    op: CommitOp::SuperblockSync {
      seq: vm.sb.seq.get(),
    },
  })
}

impl<V: VolStore> DiskObjStore<V> {
  pub(crate) async fn sync_superblock_from_disk(vol: &V, vm: &mut VolRuntimeMeta) -> ObjResult<()> {
    if let Some(disk_sb) = read_superblocks(vol).await?
      && disk_sb.seq.get() > vm.sb.seq.get()
    {
      vm.sb = disk_sb;
      vm.active_seg_id = disk_sb.active_seg_id.get();
      vm.active_seg_off = vm.active_seg_off.max(SEGMENT_HEADER_LEN);
      vm.next_seg_id = disk_sb.next_seg_id.get();
      vm.seg_bytes = disk_sb.seg_bytes.get();
    }
    Ok(())
  }

  pub(crate) async fn persist_superblock_with_cat(
    vol: &V,
    wal_writer: &mut WalWriter,
    sync_policy: SyncPolicy,
    cat: &mut CatalogState,
    vm: &mut VolRuntimeMeta,
  ) -> ObjResult<()> {
    let rec =
      write_superblock_and_build_sync(vol, vm, cat.next_lsn, cat.next_lsn.saturating_add(1))
        .await?;
    let new_wal_len = wal_writer
      .append_record(cat.synced_wal_len, &rec, sync_policy)
      .await?;
    apply_wal_record(cat, rec, None)?;
    cat.synced_wal_len = new_wal_len;
    Ok(())
  }

  pub(crate) async fn persist_superblock_state(&self, vm: &mut VolRuntimeMeta) -> ObjResult<()> {
    let (catalog_epoch, next_lsn, cur_wal_len) = {
      let state = self.catalog.borrow();
      (
        state.next_lsn,
        state.next_lsn.saturating_add(1),
        state.synced_wal_len,
      )
    };
    let rec = write_superblock_and_build_sync(&self.vol, vm, catalog_epoch, next_lsn).await?;
    let new_wal_len = {
      let mut writer = self.wal_writer.lock().await;
      writer
        .append_record(cur_wal_len, &rec, self.cfg.sync_policy)
        .await?
    };
    let mut state = self.catalog.borrow_mut();
    apply_wal_record(&mut state, rec, None)?;
    state.synced_wal_len = new_wal_len;
    Ok(())
  }

  pub(crate) async fn reload_catalog_state_only(
    &self,
  ) -> ObjResult<(bool, Option<u64>, Option<u64>)> {
    self.probe_cnt.set(self.probe_cnt.get().saturating_add(1));
    let catalog_dir = self.cfg.root.join(CATALOG_DIR);
    let wal_path = catalog_dir.join(CATALOG_WAL_FILE);
    let (synced_gen, synced_wal_len, checkpoint_lsn) = {
      let state = self.catalog.borrow();
      (
        state.synced_gen,
        state.synced_wal_len,
        state.lsm.checkpoint_lsn(),
      )
    };

    let disk_gen = CatalogLsm::peek_gen(&catalog_dir).await?;
    let wal_len = match hio_metadata(&wal_path).await {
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

    if disk_gen != synced_gen || wal_len < synced_wal_len {
      let (mut next_state, next_fences, max_seg, max_end) =
        load_catalog_state(&catalog_dir, &wal_path).await?;
      next_state.pending_vol_reload = true;
      next_state.pending_max_seg = max_seg;
      next_state.pending_max_end = max_end;
      *self.catalog.borrow_mut() = next_state;
      *self.fence_cache.borrow_mut() = next_fences;
      self.wal_writer.lock().await.reset();
      return Ok((true, max_seg, max_end));
    }

    if wal_len > synced_wal_len {
      let mut pending_records: Vec<CommitRecord> = Vec::new();
      let valid_len = read_wal_tail_streaming(&wal_path, synced_wal_len, false, |rec| {
        pending_records.push(rec);
        Ok(())
      })
      .await?;

      let mut max_seg: Option<u64> = None;
      let mut max_off: Option<u64> = None;
      let mut state = self.catalog.borrow_mut();
      let mut fence_cache = self.fence_cache.borrow_mut();
      for rec in pending_records {
        if rec.lsn > checkpoint_lsn && rec.lsn > state.next_lsn {
          record_max_publish(&mut max_seg, &mut max_off, &rec.op);
          apply_wal_record(&mut state, rec, Some(&mut fence_cache))?;
        }
      }
      state.synced_wal_len = valid_len;
      if let (Some(seg), Some(end)) = (max_seg, max_off) {
        let state_ref = &mut *state;
        merge_seg_end(
          &mut state_ref.pending_max_seg,
          &mut state_ref.pending_max_end,
          seg,
          end,
        );
      }
      return Ok((false, max_seg, max_off));
    }

    Ok((false, None, None))
  }

  pub(crate) async fn refresh_catalog_locked(&self) -> ObjResult<()> {
    let _ = self.reload_catalog_state_only().await?;
    let (reloaded, max_seg, max_end, max_sb_seq, has_lsm, need_seed) = {
      let state = self.catalog.borrow();
      (
        state.pending_vol_reload,
        state.pending_max_seg,
        state.pending_max_end,
        state.max_sb_seq,
        !state.lsm.is_empty(),
        state.active_seg_id,
      )
    };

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
    } else if reloaded && max_seg.is_none() && has_lsm {
      let (lsm, overlay) = {
        let state = self.catalog.borrow();
        (state.lsm.clone(), state.overlay.clone())
      };
      let (active_entries, active_max_end) =
        collect_active_seg_entries(&lsm, &overlay, vm.active_seg_id).await?;
      if let Some(end) = active_max_end {
        vm.active_seg_off = vm.active_seg_off.max(end);
      }
      let mut state = self.catalog.borrow_mut();
      state.active_seg_id = Some(vm.active_seg_id);
      state.active_seg_entries = active_entries;
    }
    if need_seed != Some(vm.active_seg_id) {
      let (lsm, overlay) = {
        let state = self.catalog.borrow();
        (state.lsm.clone(), state.overlay.clone())
      };
      let (active_entries, _) =
        collect_active_seg_entries(&lsm, &overlay, vm.active_seg_id).await?;
      let mut state = self.catalog.borrow_mut();
      state.active_seg_id = Some(vm.active_seg_id);
      state.active_seg_entries = active_entries;
    }
    if let Some(tp) = self.tail_page.borrow_mut().as_mut()
      && (tp.seg_id != vm.active_seg_id || tp.valid_end != vm.active_seg_off)
    {
      tp.invalidate();
    }
    *self.vol_meta.borrow_mut() = vm;
    let mut state = self.catalog.borrow_mut();
    state.pending_vol_reload = false;
    state.pending_max_seg = None;
    state.pending_max_end = None;
    Ok(())
  }
}

//! Incremental catalog LSM + streaming WAL synchronization helpers for `DiskObjStore`.

use std::{cell::Cell, collections::BTreeMap, rc::Rc};

use anydb_spi_obj::{Checksum, ObjErr, ObjResult, VolStore};
use anydb_spi_type::Epoch;
use hio_exec::try_now_ns;
use ihash::HashMap;

use crate::{
  catalog::{CatalogEntry, CatalogLsm, CommitOp, CommitRecord, DeltaOp, encode_wal_frame},
  cfg::SyncPolicy,
  format::unpack_meta_flags,
  seg_io::{
    FRAME_HEADER_LEN, SEGMENT_HEADER_LEN, check_volume_identity, read_superblocks,
    repair_superblocks, write_superblock_quorum,
  },
  store::{DiskObjStore, VolRuntimeMeta},
};

mod mount;
mod recover;
mod reload;
mod scan;
mod seg_state;

pub(crate) use mount::{load_catalog_state, load_catalog_state_readonly};
pub(crate) use recover::{
  OpenTailCtx, ReloadSyncCtx, recover_active_segment_on_open, refresh_active_segment_on_reload,
};
pub(crate) use scan::collect_active_seg_entries;
pub use seg_state::SegIndexCheck;
pub(crate) use seg_state::{RelocateAcct, SegLsmState, VictimPick, VictimQuery};

#[derive(Default)]
pub(crate) struct CatalogState {
  pub(crate) lsm: CatalogLsm,
  pub(crate) overlay: Rc<BTreeMap<String, DeltaOp>>,
  pub(crate) active_seg_id: Option<u64>,
  pub(crate) active_seg_entries: HashMap<String, u64>,
  pub(crate) seg_lsm: SegLsmState,
  pub(crate) next_lsn: u64,
  pub(crate) max_version: u64,
  pub(crate) max_sb_seq: u64,
  pub(crate) synced_gen: u64,
  pub(crate) synced_wal_len: u64,
  pub(crate) witness_seq: u64,
  pub(crate) wal_gen: u64,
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
  match op {
    CommitOp::SegOpened {
      seg_id, start_off, ..
    } => {
      *max_seg = Some(u64::from(*seg_id));
      *max_end = Some(*start_off);
    }
    CommitOp::Publish {
      key,
      vol_id,
      offset,
      stored_len,
      ..
    } if *vol_id > 0 => {
      let seg_id = vol_id - 1;
      let frame_end = offset
        .saturating_add(FRAME_HEADER_LEN)
        .saturating_add(key.len() as u64)
        .saturating_add(u64::from(*stored_len));
      merge_seg_end(max_seg, max_end, seg_id, frame_end);
    }
    CommitOp::SegRelocated {
      key,
      new_seg_id,
      new_off,
      stored_len,
      ..
    } => {
      let frame_end = new_off
        .saturating_add(FRAME_HEADER_LEN)
        .saturating_add(key.len() as u64)
        .saturating_add(u64::from(*stored_len));
      merge_seg_end(max_seg, max_end, u64::from(*new_seg_id), frame_end);
    }
    _ => {}
  }
}

fn build_catalog_entry(lsn: u64, op: &CommitOp) -> ObjResult<Option<(String, CatalogEntry)>> {
  let (key, vol_id, offset, sz, sl, ver, etag, content_digest, crc, epoch, mf) = match op {
    CommitOp::Publish {
      key,
      vol_id,
      offset,
      size_byte: sz,
      stored_len: sl,
      obj_gen: ver,
      etag,
      content_digest,
      checksum_val: crc,
      epoch,
      meta_flags: mf,
    } => (
      key,
      *vol_id,
      *offset,
      *sz,
      *sl,
      *ver,
      *etag,
      *content_digest,
      *crc,
      *epoch,
      *mf,
    ),
    CommitOp::SegRelocated {
      key,
      new_seg_id,
      new_off,
      size_byte: sz,
      stored_len: sl,
      obj_gen: ver,
      etag,
      content_digest,
      checksum_val: crc,
      epoch,
      meta_flags: mf,
      ..
    } => (
      key,
      u64::from(*new_seg_id).saturating_add(1),
      *new_off,
      *sz,
      *sl,
      *ver,
      *etag,
      *content_digest,
      *crc,
      *epoch,
      *mf,
    ),
    _ => return Ok(None),
  };
  let key_len = u16::try_from(key.len()).map_err(|_| ObjErr::Corrupt {
    expected: u32::from(u16::MAX),
    actual: key.len().min(u32::MAX as usize) as u32,
  })?;
  let (alg, codec, stream_class, high_entropy_hint) = unpack_meta_flags(mf)?;
  Ok(Some((
    key.clone(),
    CatalogEntry {
      vol_id,
      offset,
      size_byte: sz,
      stored_len: sl,
      key_len,
      obj_gen: ver,
      etag,
      checksum: Checksum::new(alg, crc),
      epoch: Epoch(epoch),
      lsn,
      content_digest,
      codec,
      high_entropy_hint,
      stream_class,
    },
  )))
}

fn apply_put_entry(state: &mut CatalogState, key: String, entry: CatalogEntry) {
  state.max_version = state.max_version.max(entry.obj_gen);
  if let Some(seg_id) = state.active_seg_id {
    if entry.vol_id == seg_id + 1 {
      state.active_seg_entries.insert(key.clone(), entry.offset);
    } else {
      state.active_seg_entries.remove(&key);
    }
  }
  Rc::make_mut(&mut state.overlay).insert(key, DeltaOp::Put(entry));
}

pub(crate) fn apply_wal_record(
  state: &mut CatalogState,
  rec: CommitRecord,
  fence_cache: Option<&mut HashMap<String, Epoch>>,
) -> ObjResult<()> {
  apply_wal_record_with_prev(state, rec, fence_cache, None)
}

pub(crate) fn apply_wal_record_with_prev(
  state: &mut CatalogState,
  rec: CommitRecord,
  mut fence_cache: Option<&mut HashMap<String, Epoch>>,
  prev_lsm_entry: Option<CatalogEntry>,
) -> ObjResult<()> {
  state.next_lsn = state.next_lsn.max(rec.lsn);
  if let (Some((scope, fence_epoch)), Some(cache)) = (&rec.fence, fence_cache.as_deref_mut()) {
    let entry = cache.entry(scope.clone()).or_insert(Epoch(0));
    if *fence_epoch > entry.0 {
      *entry = Epoch(*fence_epoch);
    }
  }
  if let Some((key, entry)) = build_catalog_entry(rec.lsn, &rec.op)? {
    let frame_len = FRAME_HEADER_LEN
      .saturating_add(u64::from(entry.key_len))
      .saturating_add(u64::from(entry.stored_len));
    let frame_end = entry.offset.saturating_add(frame_len);
    match &rec.op {
      CommitOp::Publish { .. } => {
        let prev_entry = match state.overlay.get(&key) {
          Some(DeltaOp::Put(prev)) => Some(*prev),
          Some(DeltaOp::Tombstone { .. }) => None,
          None => prev_lsm_entry,
        };
        state.seg_lsm.dec_prev_entry(prev_entry.as_ref());
        state
          .seg_lsm
          .record_publish(entry.vol_id, frame_end, frame_len);
      }
      CommitOp::SegRelocated {
        old_seg_id,
        old_seg_gen,
        new_seg_id,
        new_seg_gen,
        ..
      } => {
        state.seg_lsm.record_relocate(RelocateAcct {
          old_seg_id: *old_seg_id,
          old_seg_gen: *old_seg_gen,
          new_seg_id: *new_seg_id,
          new_seg_gen: *new_seg_gen,
          frame_end,
          frame_len,
        })?;
      }
      _ => {}
    }
    apply_put_entry(state, key, entry);
    return Ok(());
  }
  match rec.op {
    CommitOp::Tombstone { key, epoch } => {
      if state.active_seg_id.is_some() {
        state.active_seg_entries.remove(&key);
      }
      let prev_entry = match state.overlay.get(&key) {
        Some(DeltaOp::Put(prev)) => Some(*prev),
        Some(DeltaOp::Tombstone { .. }) => None,
        None => prev_lsm_entry,
      };
      state.seg_lsm.dec_prev_entry(prev_entry.as_ref());
      Rc::make_mut(&mut state.overlay).insert(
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
    CommitOp::SegOpened {
      seg_id,
      seg_gen,
      start_off,
    } => {
      state.seg_lsm.record_opened(seg_id, seg_gen, start_off)?;
      state.active_seg_id = Some(u64::from(seg_id));
      state.active_seg_entries.clear();
    }
    CommitOp::SegSealed {
      seg_id,
      seg_gen,
      end_off,
    } => {
      state.seg_lsm.record_sealed(seg_id, seg_gen, end_off)?;
      if state.active_seg_id == Some(u64::from(seg_id)) {
        state.active_seg_entries.clear();
      }
    }
    CommitOp::SegReclaimed { seg_id, new_gen } => {
      state.seg_lsm.record_reclaimed(seg_id, new_gen)?;
    }
    CommitOp::Publish { .. } | CommitOp::SegRelocated { .. } => {}
  }
  Ok(())
}

pub(super) async fn write_superblock_and_build_sync<V: VolStore>(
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

pub(super) fn encode_sb_wal_batch(
  sb_rec: CommitRecord,
  extra_ops: Vec<CommitOp>,
) -> ObjResult<(Vec<CommitRecord>, Vec<u8>)> {
  let mut records = Vec::with_capacity(1 + extra_ops.len());
  let mut next_lsn = sb_rec.lsn;
  records.push(sb_rec);
  for op in extra_ops {
    next_lsn = next_lsn.saturating_add(1);
    records.push(CommitRecord {
      lsn: next_lsn,
      fence: None,
      op,
    });
  }
  let mut wal_buf = Vec::new();
  for rec in &records {
    let frame = encode_wal_frame(rec)?;
    wal_buf.extend_from_slice(&frame);
  }
  Ok((records, wal_buf))
}

/// RAII guard keeping `wal_tail_dirty` raised and clearing `wal_commit_inflight`
/// if a WAL append+witness path fails or is cancelled.
pub(crate) struct WalAppendGuard<'a> {
  wal_tail_dirty: &'a Cell<bool>,
  wal_commit_inflight: &'a Cell<bool>,
  armed: Cell<bool>,
}

impl<'a> WalAppendGuard<'a> {
  pub(crate) fn arm(wal_tail_dirty: &'a Cell<bool>, wal_commit_inflight: &'a Cell<bool>) -> Self {
    wal_tail_dirty.set(true);
    wal_commit_inflight.set(true);
    Self {
      wal_tail_dirty,
      wal_commit_inflight,
      armed: Cell::new(true),
    }
  }

  pub(crate) fn disarm(&self) {
    self.armed.set(false);
    self.wal_commit_inflight.set(false);
    self.wal_tail_dirty.set(false);
  }
}

impl Drop for WalAppendGuard<'_> {
  fn drop(&mut self) {
    if self.armed.get() {
      self.wal_tail_dirty.set(true);
      self.wal_commit_inflight.set(false);
    }
  }
}

impl<V: VolStore> DiskObjStore<V> {
  pub(crate) async fn sync_superblock_from_disk(vol: &V, vm: &mut VolRuntimeMeta) -> ObjResult<()> {
    let quorum = read_superblocks(vol)
      .await?
      .ok_or_else(|| ObjErr::Backend("mounted volume superblock missing".into()))?;
    check_volume_identity(&quorum.sb, vm.sb.cluster_uuid, vm.sb.vol_uuid)?;
    let disk_sb = repair_superblocks(vol, quorum).await?;
    if disk_sb.seq.get() > vm.sb.seq.get() {
      let prev_active = vm.active_seg_id;
      vm.sb = disk_sb;
      vm.active_seg_id = disk_sb.active_seg_id.get();
      vm.active_seg_off = if vm.active_seg_id != prev_active {
        SEGMENT_HEADER_LEN
      } else {
        vm.active_seg_off.max(SEGMENT_HEADER_LEN)
      };
      vm.next_seg_id = disk_sb.next_seg_id.get();
      vm.seg_bytes = disk_sb.seg_bytes.get();
    }
    Ok(())
  }

  pub(crate) fn record_witness_publish(&self, seq: u64, wal_gen: u64, start_ns: Option<u64>) {
    {
      let mut state = self.catalog.borrow_mut();
      // Witness sequence is monotonic: a stale local value never rolls back shared state.
      if seq > state.witness_seq {
        (state.witness_seq, state.wal_gen) = (seq, wal_gen);
      }
    }
    let ns = start_ns
      .and_then(|start| try_now_ns().ok().map(|now| now.saturating_sub(start)))
      .unwrap_or(1);
    self.last_wal_sync_ns.set(ns.max(1));
    self
      .witness_publish_cnt
      .set(self.witness_publish_cnt.get().saturating_add(1));
  }

  /// Appends pre-encoded WAL bytes, optionally syncs and publishes a witness under a dirty guard.
  pub(crate) async fn append_bytes_and_publish_witness_locked(
    &self,
    cur_wal_len: u64,
    wal_buf: Vec<u8>,
    commit_lsn: u64,
    always_publish_witness: bool,
  ) -> ObjResult<u64> {
    self.ensure_writable()?;
    let policy = self.cfg.sync_policy;
    let publish_witness = always_publish_witness || policy != SyncPolicy::Buffered;
    if !publish_witness {
      return self
        .wal_writer
        .lock()
        .await
        .append_bytes_and_sync(cur_wal_len, wal_buf, policy)
        .await;
    }
    let start_ns = try_now_ns().ok();
    let append_guard = WalAppendGuard::arm(
      &self.sync_group.wal_tail_dirty,
      &self.sync_group.wal_commit_inflight,
    );
    let append_res = self
      .wal_writer
      .lock()
      .await
      .append_bytes_and_sync(cur_wal_len, wal_buf, policy)
      .await;
    let new_wal_len = match append_res {
      Ok(len) => len,
      Err(err) => {
        self.sync_group.wal_commit_inflight.set(false);
        return Err(self.rollback_or_err(cur_wal_len, err).await);
      }
    };
    let (seq, ckpt_lsn, man_gen, wal_gen) = {
      let s = self.catalog.borrow();
      (
        s.witness_seq.saturating_add(1),
        s.lsm.checkpoint_lsn(),
        s.lsm.manifest_gen(),
        s.wal_gen,
      )
    };
    let tup = [seq, commit_lsn, ckpt_lsn, man_gen, wal_gen, new_wal_len];
    // Bind the publish result before checking so the wal_writer MutexGuard drops
    // before rollback_or_err re-acquires self.wal_writer.lock().
    let publish_res = self
      .wal_writer
      .lock()
      .await
      .publish_witness(tup, policy)
      .await;
    if let Err(err) = publish_res {
      self.sync_group.wal_commit_inflight.set(false);
      return Err(self.rollback_or_err(cur_wal_len, err).await);
    }
    self.record_witness_publish(seq, wal_gen, start_ns);
    append_guard.disarm();
    Ok(new_wal_len)
  }

  /// Truncates an un-witnessed WAL tail to the last witness boundary through the single
  /// rollback protocol.
  async fn truncate_stale_wal_tail_locked(&self, witness_meta: [u64; 6]) -> ObjResult<()> {
    self
      .reconcile_witness_then_truncate_meta_locked(witness_meta)
      .await
  }

  /// Rejects writes once a failed witness reconcile invalidated this handle.
  #[inline]
  pub(crate) fn ensure_writable(&self) -> ObjResult<()> {
    if self.sync_group.handle_invalid.get() {
      return Err(ObjErr::Backend(
        "catalog handle invalidated by failed witness reconcile".into(),
      ));
    }
    Ok(())
  }

  /// Single runtime WAL truncation entry.
  ///
  /// Republish the rollback witness derived from the in-memory boundary before truncating.
  async fn reconcile_witness_then_truncate_locked(
    &self,
    commit_lsn: u64,
    new_len: u64,
  ) -> ObjResult<()> {
    let (seq, checkpoint_lsn, manifest_gen, wal_gen) = {
      let state = self.catalog.borrow();
      (
        state.witness_seq.saturating_add(1),
        state.lsm.checkpoint_lsn(),
        state.lsm.manifest_gen(),
        state.wal_gen,
      )
    };
    let rollback_meta = [
      seq,
      commit_lsn,
      checkpoint_lsn,
      manifest_gen,
      wal_gen,
      new_len,
    ];
    self
      .reconcile_witness_then_truncate_meta_locked(rollback_meta)
      .await
  }

  /// Single runtime WAL truncation entry over an explicit rollback witness tuple.
  ///
  /// When the last witness publication outcome is unknown, the rollback witness is republished
  /// and flushed before the WAL is truncated, so no durable witness ever exceeds the truncated
  /// WAL. A reconcile or truncate failure invalidates this handle for further writes and leaves
  /// the WAL untouched.
  async fn reconcile_witness_then_truncate_meta_locked(
    &self,
    rollback_meta: [u64; 6],
  ) -> ObjResult<()> {
    let policy = self.cfg.sync_policy;
    let start_ns = try_now_ns().ok();
    let new_len = rollback_meta[5];
    let wal_gen = rollback_meta[4];
    let res = {
      let mut writer = self.wal_writer.lock().await;
      let res = writer
        .reconcile_witness_then_truncate(rollback_meta, new_len, policy)
        .await;
      if res.is_err() {
        writer.reset();
      }
      res
    };
    match res {
      Ok(Some(seq)) => {
        self.record_witness_publish(seq, wal_gen, start_ns);
        Ok(())
      }
      Ok(None) => Ok(()),
      Err(err) => {
        self.sync_group.handle_invalid.set(true);
        Err(err)
      }
    }
  }

  /// Truncates any un-witnessed WAL tail back to the last durable catalog boundary.
  pub(crate) async fn repair_wal_tail_locked(&self) -> ObjResult<()> {
    self.ensure_writable()?;
    let dirty = self.sync_group.wal_tail_dirty.get();
    let uncertain = if dirty {
      false
    } else {
      let writer = self.wal_writer.lock().await;
      writer.witness_uncertain()
    };
    if !dirty && !uncertain {
      return Ok(());
    }
    let (commit_lsn, synced_len) = {
      let state = self.catalog.borrow();
      (state.next_lsn, state.synced_wal_len)
    };
    if self.cfg.sync_policy != SyncPolicy::Buffered {
      self
        .reconcile_witness_then_truncate_locked(commit_lsn, synced_len)
        .await?;
    }
    self.sync_group.wal_tail_dirty.set(false);
    Ok(())
  }

  /// Rolls back a failed WAL tail write, reporting reconcile or truncate failures.
  ///
  /// Keeps `wal_tail_dirty` set so the next batch repairs the tail again.
  pub(crate) async fn rollback_wal_tail_locked(&self, truncate_to: u64) -> ObjResult<()> {
    self.sync_group.wal_tail_dirty.set(true);
    let commit_lsn = self.catalog.borrow().next_lsn;
    self
      .reconcile_witness_then_truncate_locked(commit_lsn, truncate_to)
      .await
  }

  /// Rolls back a failed WAL tail write and reports both the commit and rollback failures.
  pub(crate) async fn rollback_or_err(&self, truncate_to: u64, err: ObjErr) -> ObjErr {
    match self.rollback_wal_tail_locked(truncate_to).await {
      Ok(()) => err,
      Err(rollback_err) => {
        ObjErr::Backend(format!("wal rollback failed after {err}: {rollback_err}").into())
      }
    }
  }

  pub(crate) async fn append_wal_record_locked(
    &self,
    cur_len: u64,
    rec: &CommitRecord,
  ) -> ObjResult<u64> {
    self.ensure_writable()?;
    let policy = self.cfg.sync_policy;
    if policy == SyncPolicy::Buffered {
      return self
        .wal_writer
        .lock()
        .await
        .append_record(cur_len, rec, policy)
        .await;
    }
    if self.sync_group.defer_wal_sync.get() {
      return Err(ObjErr::Backend(
        "unexpected direct WAL append while sync-group staging is active".into(),
      ));
    }
    self.repair_wal_tail_locked().await?;
    let frame = encode_wal_frame(rec)?;
    self
      .append_bytes_and_publish_witness_locked(cur_len, frame, rec.lsn, false)
      .await
  }

  pub(crate) async fn persist_superblock_with_ops(
    &self,
    vm: &mut VolRuntimeMeta,
    extra_ops: Vec<CommitOp>,
  ) -> ObjResult<()> {
    self.ensure_writable()?;
    self.repair_wal_tail_locked().await?;
    let (catalog_epoch, next_lsn, cur_wal_len) = {
      let s = self.catalog.borrow();
      (s.next_lsn, s.next_lsn.saturating_add(1), s.synced_wal_len)
    };
    let sb_rec = match write_superblock_and_build_sync(&self.vol, vm, catalog_epoch, next_lsn).await
    {
      Ok(rec) => rec,
      Err(err) => {
        if vm.sb.seq.get() > self.vol_meta.borrow().sb.seq.get() {
          // A quorum write may have partially advanced the on-disk superblock sequence.
          self.vol_meta.borrow_mut().sb = vm.sb;
          self.sync_group.handle_invalid.set(true);
        }
        return Err(err);
      }
    };
    let (records, wal_buf) = match encode_sb_wal_batch(sb_rec, extra_ops) {
      Ok(batch) => batch,
      Err(err) => {
        self.vol_meta.borrow_mut().sb = vm.sb;
        self.sync_group.handle_invalid.set(true);
        return Err(err);
      }
    };
    let commit_lsn = records.last().map_or(catalog_epoch, |r| r.lsn);
    let new_wal_len = match self
      .append_bytes_and_publish_witness_locked(cur_wal_len, wal_buf, commit_lsn, true)
      .await
    {
      Ok(len) => len,
      Err(err) => {
        self.vol_meta.borrow_mut().sb = vm.sb;
        self.sync_group.handle_invalid.set(true);
        return Err(err);
      }
    };
    let mut applied_any = false;
    let mut apply_res: ObjResult<()> = Ok(());
    {
      let mut state = self.catalog.borrow_mut();
      for rec in records {
        match apply_wal_record(&mut state, rec, None) {
          Ok(()) => applied_any = true,
          Err(err) => {
            apply_res = Err(err);
            break;
          }
        }
      }
      if apply_res.is_ok() {
        state.synced_wal_len = new_wal_len;
      }
    }
    if applied_any {
      self.invalidate_catalog_page_cache();
    }
    apply_res
  }

  pub(crate) async fn persist_superblock_state(&self, vm: &mut VolRuntimeMeta) -> ObjResult<()> {
    self.persist_superblock_with_ops(vm, Vec::new()).await
  }
}

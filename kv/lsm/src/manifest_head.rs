//! Compact in-memory Manifest header state and monotonic SST ID / edit sequence allocation.

use anydb_kv_format::{
  FormatErr, Manifest, ManifestCheckpoint, SstMeta, VersionEdit, apply_checkpoint_delta,
};
use ihash::HashSet;

use crate::error::{LsmErr, LsmResult};

/// SST ID reservation batch size persisted before writing L0 SST objects.
pub(crate) const SST_ID_RESERVE_BATCH: u64 = 16;

const EDIT_SEQ_OVERFLOW: &str = "manifest edit_seq u64 overflow";
const SST_ID_OVERFLOW: &str = "manifest next_sst_id u64 overflow";

#[inline]
fn overflow_err(msg: &'static str) -> LsmErr {
  LsmErr::Format(FormatErr::InvalidBlock(msg.into()))
}

/// Compact header metadata for the committed Manifest without duplicating `sst_li`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ManifestHead {
  pub(crate) shard_id: u64,
  pub(crate) epoch: u64,
  pub(crate) edit_seq: u64,
  pub(crate) next_sst_id: u64,
  pub(crate) reserved_sst_floor: u64,
  alloc_sst_next: u64,
  pub(crate) reserved_sst_end: u64,
  pub(crate) wal_flushed_seq: u64,
  pub(crate) wal_replay_seq: u64,
  pub(crate) low_watermark_seq: u64,
  pub(crate) checkpoints: Vec<ManifestCheckpoint>,
}

impl ManifestHead {
  pub(crate) fn from_manifest(manifest: &Manifest) -> Self {
    Self::from_manifest_with_reservation(manifest, manifest.next_sst_id)
  }

  pub(crate) fn from_manifest_with_reservation(manifest: &Manifest, alloc_sst_next: u64) -> Self {
    let reserved_sst_end = manifest.next_sst_id;
    Self {
      shard_id: manifest.shard_id,
      epoch: manifest.epoch,
      edit_seq: manifest.edit_seq,
      next_sst_id: manifest.next_sst_id,
      reserved_sst_floor: manifest.reserved_sst_floor,
      alloc_sst_next: alloc_sst_next.min(reserved_sst_end),
      reserved_sst_end,
      wal_flushed_seq: manifest.wal_flushed_seq,
      wal_replay_seq: manifest.wal_replay_seq,
      low_watermark_seq: manifest.low_watermark_seq,
      checkpoints: manifest.checkpoints.clone(),
    }
  }

  pub(crate) fn to_manifest(&self, sst_li: Vec<SstMeta>) -> Manifest {
    Manifest {
      shard_id: self.shard_id,
      epoch: self.epoch,
      edit_seq: self.edit_seq,
      next_sst_id: self.next_sst_id,
      wal_flushed_seq: self.wal_flushed_seq,
      wal_replay_seq: self.wal_replay_seq,
      low_watermark_seq: self.low_watermark_seq,
      sst_li,
      checkpoints: self.checkpoints.clone(),
      reserved_sst_floor: self.reserved_sst_floor,
    }
  }

  pub(crate) fn new_edit(&self, epoch: u64) -> LsmResult<VersionEdit> {
    let edit_seq = self
      .edit_seq
      .checked_add(1)
      .ok_or_else(|| overflow_err(EDIT_SEQ_OVERFLOW))?;
    Ok(VersionEdit {
      shard_id: self.shard_id,
      edit_seq,
      epoch,
      next_sst_id: self.next_sst_id,
      wal_flushed_seq: self.wal_flushed_seq,
      low_watermark_seq: self.low_watermark_seq,
      add_sst_li: Vec::new(),
      del_sst_id_li: Vec::new(),
      add_checkpoints: Vec::new(),
      del_checkpoint_id_li: Vec::new(),
      reserved_sst_floor: self.reserved_sst_floor,
      wal_replay_seq: self.wal_replay_seq,
    })
  }

  #[inline]
  pub(crate) fn has_reserved_sst_id(&self) -> bool {
    self.alloc_sst_next < self.reserved_sst_end
  }

  #[inline]
  pub(crate) fn take_reserved_sst_id(&mut self) -> Option<u64> {
    if self.alloc_sst_next < self.reserved_sst_end {
      let id = self.alloc_sst_next;
      self.alloc_sst_next = id.checked_add(1)?;
      Some(id)
    } else {
      None
    }
  }

  #[inline]
  pub(crate) fn grant_reserved_range(&mut self, start: u64) {
    self.alloc_sst_next = self.alloc_sst_next.max(start).min(self.next_sst_id);
    self.reserved_sst_end = self.next_sst_id;
  }

  pub(crate) fn build_reserve_sst_id_edit(
    &self,
    epoch: u64,
    batch_len: u64,
    min_start: u64,
    pending_flush: bool,
  ) -> LsmResult<(u64, VersionEdit)> {
    let start = self.next_sst_id.max(min_start).max(1);
    let mut edit = self.new_edit(epoch)?;
    edit.next_sst_id = start
      .checked_add(batch_len.max(1))
      .ok_or_else(|| overflow_err(SST_ID_OVERFLOW))?;
    if !pending_flush {
      edit.reserved_sst_floor = self.reserved_sst_floor.max(start);
    }
    Ok((start, edit))
  }

  /// Persist the post-publication cursor used by apply_edit_tail. A pending flush
  /// can still own an earlier ID, so keep its entire reservation until it commits.
  pub(crate) fn record_sst_output(
    &self,
    edit: &mut VersionEdit,
    max_id: u64,
    pending_flush: bool,
  ) -> LsmResult<()> {
    let next = max_id
      .checked_add(1)
      .ok_or_else(|| overflow_err(SST_ID_OVERFLOW))?;
    edit.next_sst_id = self.next_sst_id.max(next);
    if !pending_flush {
      edit.reserved_sst_floor = self.reserved_sst_floor.max(self.alloc_sst_next).max(next);
    }
    Ok(())
  }

  pub(crate) fn build_flush_edit(
    &self,
    epoch: u64,
    flushed_seq: u64,
    wal_replay_seq: u64,
    metas: Vec<SstMeta>,
  ) -> LsmResult<VersionEdit> {
    let mut edit = self.new_edit(epoch)?;
    let max_id = metas.iter().map(|m| m.sst_id).max().unwrap_or(0);
    if max_id > 0 {
      self.record_sst_output(&mut edit, max_id, false)?;
    }
    edit.wal_flushed_seq = self.wal_flushed_seq.max(flushed_seq);
    edit.wal_replay_seq = self.wal_replay_seq.max(wal_replay_seq);
    edit.add_sst_li = metas;
    Ok(edit)
  }

  /// Builds the edit that registers a read-view checkpoint identified by the next published
  /// monotonic `edit_seq` of this shard manifest. The persisted sequence spans generations,
  /// is never derived from the live SST set, and refuses to issue on overflow.
  pub(crate) fn build_register_checkpoint_edit(
    &self,
    epoch: u64,
    live_sst_ids: &HashSet<u64>,
    ttl_ms: u64,
    now_wall_ms: u64,
  ) -> LsmResult<(VersionEdit, ManifestCheckpoint)> {
    let mut edit = self.new_edit(epoch)?;
    let version = edit.edit_seq;
    // Refuse to reuse any already issued identity at or above the next edit sequence.
    if self.checkpoints.iter().any(|cp| cp.id >= version) {
      return Err(LsmErr::ManifestConflict { version });
    }
    let mut sst_id_li: Vec<u64> = live_sst_ids.iter().copied().collect();
    sst_id_li.sort_unstable();
    let ckpt = ManifestCheckpoint {
      id: edit.edit_seq,
      manifest_seq: self.edit_seq,
      expire_wall_ms: now_wall_ms.saturating_add(ttl_ms.max(1)),
      sst_id_li,
    };
    edit.del_checkpoint_id_li = self
      .checkpoints
      .iter()
      .filter(|cp| now_wall_ms >= cp.expire_wall_ms)
      .map(|cp| cp.id)
      .collect();
    edit.add_checkpoints = vec![ckpt.clone()];
    Ok((edit, ckpt))
  }

  pub(crate) fn apply_edit_tail(&mut self, edit: &VersionEdit, max_added: u64) -> LsmResult<()> {
    let next_added = if max_added > 0 {
      Some(
        max_added
          .checked_add(1)
          .ok_or_else(|| overflow_err(SST_ID_OVERFLOW))?,
      )
    } else {
      None
    };
    self.edit_seq = edit.edit_seq;
    self.epoch = edit.epoch;
    self.next_sst_id = self.next_sst_id.max(edit.next_sst_id);
    self.reserved_sst_floor = self.reserved_sst_floor.max(edit.reserved_sst_floor);
    if let Some(next) = next_added {
      self.next_sst_id = self.next_sst_id.max(next);
      self.alloc_sst_next = self.alloc_sst_next.max(next);
      self.reserved_sst_end = self.reserved_sst_end.max(self.alloc_sst_next);
    }
    self.wal_flushed_seq = self.wal_flushed_seq.max(edit.wal_flushed_seq);
    self.wal_replay_seq = self.wal_replay_seq.max(edit.wal_replay_seq);
    self.low_watermark_seq = self.low_watermark_seq.max(edit.low_watermark_seq);
    apply_checkpoint_delta(&mut self.checkpoints, edit);
    Ok(())
  }
}

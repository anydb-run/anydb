//! Shard-level backup span derivation and WAL continuity checks for [`Manifest`] (`ST1_15`).

use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use crate::{
  error::{FormatErr, FormatResult},
  manifest::{Manifest, SstMeta},
  paths::shard_sst_key,
};

/// Immutable shard snapshot span derived from an authoritative [`Manifest`].
#[derive(Debug, Clone, Default, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct ShardBackupSpanMeta {
  /// Virtual shard identifier.
  pub shard_id: u64,
  /// Fencing epoch recorded on the manifest.
  pub epoch: u64,
  /// Manifest edit sequence captured for this span.
  pub manifest_seq: u64,
  /// First WAL sequence replay must apply after restoring immutable SSTs.
  pub wal_replay_start_seq: u64,
  /// Earliest WAL sequence still retained by the shard.
  pub wal_retained_min_seq: u64,
  /// Highest WAL sequence durably absorbed into flushed SSTs.
  pub wal_flushed_seq: u64,
  /// Lowest sequence protected by active compaction / snapshot watermarks.
  pub low_watermark_seq: u64,
  /// Deduplicated canonical immutable SST object keys pinned by live SSTs and active checkpoints.
  pub sst_obj_li: Vec<String>,
  /// Subset of canonical object keys pinned specifically by unexpired read checkpoints.
  pub checkpoint_sst_obj_li: Vec<String>,
}

impl ShardBackupSpanMeta {
  /// Returns only immutable SST object keys added relative to `prev`.
  pub fn incremental_objs(&self, prev: Option<&Self>) -> Vec<String> {
    let mut seen: HashSet<&str> = HashSet::new();
    if let Some(prev) = prev {
      for key in &prev.sst_obj_li {
        let _ = seen.insert(key.as_str());
      }
    }
    let mut out = Vec::new();
    for key in &self.sst_obj_li {
      if seen.insert(key.as_str()) {
        out.push(key.clone());
      }
    }
    out
  }
}

impl Manifest {
  /// Derives a verified shard backup span from this manifest and earliest retained WAL sequence.
  ///
  /// Fails closed if `wal_retained_min_seq` leaves a gap before [`Manifest::wal_replay_start_seq`].
  pub fn backup_span_meta(
    &self,
    wal_retained_min_seq: u64,
    now_wall_ms: u64,
  ) -> FormatResult<ShardBackupSpanMeta> {
    let wal_replay_start_seq = self.wal_replay_start_seq();
    let replay_ceiling = self.wal_flushed_seq.saturating_add(1);
    if wal_retained_min_seq > wal_replay_start_seq || wal_replay_start_seq > replay_ceiling {
      return Err(FormatErr::InvalidBlock(Box::from(
        "shard backup wal log gap between retained min seq and replay start",
      )));
    }
    let mut sst_by_id: HashMap<u64, &SstMeta> = HashMap::with_capacity(self.sst_li.len());
    let mut seen_all: HashSet<String> = HashSet::with_capacity(self.sst_li.len());
    let mut sst_obj_li = Vec::with_capacity(self.sst_li.len());
    for meta in &self.sst_li {
      // reason: rebuild sst_id lookup table where duplicate entries supersede earlier slots
      let _ = sst_by_id.insert(meta.sst_id, meta);
      let key = meta.sst_obj_key(self.shard_id);
      if seen_all.insert(key.clone()) {
        sst_obj_li.push(key);
      }
    }
    let mut seen_ckpt: HashSet<String> = HashSet::new();
    let mut checkpoint_sst_obj_li = Vec::new();
    for sst_id in self.active_checkpoint_sst_ids(now_wall_ms) {
      let key = sst_by_id.get(&sst_id).map_or_else(
        || shard_sst_key(self.shard_id, sst_id),
        |meta| meta.sst_obj_key(self.shard_id),
      );
      if seen_ckpt.insert(key.clone()) {
        checkpoint_sst_obj_li.push(key.clone());
      }
      if seen_all.insert(key.clone()) {
        sst_obj_li.push(key);
      }
    }
    Ok(ShardBackupSpanMeta {
      shard_id: self.shard_id,
      epoch: self.epoch,
      manifest_seq: self.edit_seq,
      wal_replay_start_seq,
      wal_retained_min_seq,
      wal_flushed_seq: self.wal_flushed_seq,
      low_watermark_seq: self.low_watermark_seq,
      sst_obj_li,
      checkpoint_sst_obj_li,
    })
  }
}

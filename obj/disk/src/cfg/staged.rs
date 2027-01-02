//! Staged sync-group catalog overlay, WAL accumulation, and staged put decoding.

use std::{collections::BTreeMap, mem::take};

use anydb_spi_obj::{Checksum, ObjErr, ObjResult};
use anydb_spi_type::Epoch;
use ihash::HashMap;

use crate::{
  catalog::{CatalogEntry, CommitOp, CommitRecord, DeltaOp},
  format::unpack_meta_flags,
};

/// Staged in-memory catalog, WAL, and tail accumulation for one sync group batch.
#[derive(Default)]
pub(crate) struct StagedBatch {
  pub(crate) active: bool,
  pub(crate) has_vol_writes: bool,
  pub(crate) wal_buf: Vec<u8>,
  pub(crate) base_wal_len: u64,
  pub(crate) wal_len: u64,
  pub(crate) next_lsn: u64,
  pub(crate) max_version: u64,
  pub(crate) active_seg_id: u64,
  pub(crate) active_seg_off: u64,
  pub(crate) overlay: BTreeMap<String, DeltaOp>,
  pub(crate) fences: HashMap<String, Epoch>,
  pub(crate) active_seg_entries: HashMap<String, Option<u64>>,
  pub(crate) records: Vec<(CommitRecord, bool)>,
}

impl StagedBatch {
  pub(crate) fn clear(&mut self) {
    let mut wal_buf = take(&mut self.wal_buf);
    wal_buf.clear();
    *self = Self {
      wal_buf,
      ..Self::default()
    };
  }

  pub(super) fn stage_fence_epoch(
    &mut self,
    cache: &HashMap<String, Epoch>,
    scope: &str,
    epoch: u64,
  ) {
    let base = cache.get(scope).copied().unwrap_or(Epoch(0));
    let entry = self.fences.entry(scope.to_owned()).or_insert(base);
    if epoch > entry.0 {
      *entry = Epoch(epoch);
    }
  }

  pub(super) fn stage_put(&mut self, key: &str, entry: CatalogEntry) {
    self.max_version = self.max_version.max(entry.obj_gen);
    let active_entry =
      (entry.vol_id == self.active_seg_id.saturating_add(1)).then_some(entry.offset);
    self.active_seg_entries.insert(key.to_owned(), active_entry);
    self.overlay.insert(key.to_owned(), DeltaOp::Put(entry));
  }
}

pub(super) fn decode_staged_put(
  lsn: u64,
  op: &CommitOp,
) -> ObjResult<Option<(&str, CatalogEntry)>> {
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
    key,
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

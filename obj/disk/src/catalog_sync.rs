//! Incremental catalog checkpoint + WAL synchronization helpers for `DiskObjStore`.

use std::{
  collections::BTreeMap,
  fs::metadata as std_metadata,
  path::Path,
  rc::Rc,
};

use anydb_spi_obj::{Checksum, ChecksumAlg, ObjResult};
use anydb_spi_type::Epoch;
use ihash::HashMap;

use crate::{
  catalog::{
    CatalogCursor, CatalogEntry, CatalogIndex, CatalogScanStats, CommitOp, CommitRecord, DeltaOp,
    read_wal_tail,
  },
  format::unpack_meta_flags,
  seg_io::FRAME_HEADER_LEN,
};

#[derive(Default)]
pub(crate) struct CatalogState {
  pub(crate) index: Option<Rc<CatalogIndex>>,
  pub(crate) overlay: BTreeMap<String, DeltaOp>,
  pub(crate) next_lsn: u64,
  pub(crate) max_version: u64,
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
  if idx_path.exists() {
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
  let wal_len = std_metadata(wal_path).map(|m| m.len()).unwrap_or(0);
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

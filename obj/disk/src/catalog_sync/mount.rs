//! Catalog state loading and initialization-only WAL truncation on mount.

use std::{
  io::{Error as StdIoError, ErrorKind as StdErrorKind},
  path::Path,
};

use anydb_spi_obj::{ObjErr, ObjResult};
use anydb_spi_type::Epoch;
use hio_fs::{metadata as hio_metadata, sync_dir};
use ihash::HashMap;

use super::{CatalogState, SegLsmState, apply_wal_record_with_prev, record_max_publish};
use crate::{
  catalog::{CatalogLsm, CatalogScanStats, CommitOp, WalTailReader, WalWriter},
  cfg::SyncPolicy,
};

pub(crate) async fn load_catalog_state(
  catalog_dir: &Path,
  wal_path: &Path,
  active_seg_id: u64,
  sync_policy: SyncPolicy,
) -> ObjResult<(
  CatalogState,
  HashMap<String, Epoch>,
  Option<u64>,
  Option<u64>,
)> {
  load_catalog_state_inner(catalog_dir, wal_path, active_seg_id, sync_policy, true).await
}

pub(crate) async fn load_catalog_state_readonly(
  catalog_dir: &Path,
  wal_path: &Path,
  active_seg_id: u64,
  sync_policy: SyncPolicy,
) -> ObjResult<(
  CatalogState,
  HashMap<String, Epoch>,
  Option<u64>,
  Option<u64>,
)> {
  load_catalog_state_inner(catalog_dir, wal_path, active_seg_id, sync_policy, false).await
}

async fn load_catalog_state_inner(
  catalog_dir: &Path,
  wal_path: &Path,
  active_seg_id: u64,
  sync_policy: SyncPolicy,
  allow_truncate: bool,
) -> ObjResult<(
  CatalogState,
  HashMap<String, Epoch>,
  Option<u64>,
  Option<u64>,
)> {
  let lsm = CatalogLsm::open(catalog_dir).await?;
  let seg_entries = lsm.load_seg_table(catalog_dir).await?;
  let witness = WalWriter::load_witness_tuple(catalog_dir).await?;
  let allow_fresh_empty = witness.is_none() && lsm.is_empty() && active_seg_id == u64::MAX;
  if witness.is_none() && !allow_fresh_empty {
    return Err(ObjErr::Backend(
      "catalog witness missing on initialized volume".into(),
    ));
  }
  let checkpoint_lsn = lsm.checkpoint_lsn();
  let mut next = CatalogState {
    next_lsn: checkpoint_lsn,
    max_version: lsm.max_version(),
    synced_gen: lsm.manifest_gen(),
    witness_seq: witness.map_or(0, |w| w[0]),
    wal_gen: witness.map_or(0, |w| w[4]),
    ..Default::default()
  };
  let mut fence_cache = HashMap::default();
  for (scope, epoch) in lsm.fences() {
    fence_cache.insert(scope.clone(), Epoch(*epoch));
  }
  next.seg_lsm = SegLsmState::from_lsm(&lsm, &seg_entries);
  next.lsm = lsm;

  let wal_meta = match hio_metadata(&*hio::current_driver(), wal_path).await {
    Ok(meta) => meta,
    Err(err) => {
      let io: StdIoError = err.into();
      if io.kind() == StdErrorKind::NotFound {
        if allow_fresh_empty {
          return Ok((next, fence_cache, None, None));
        }
        return Err(ObjErr::Backend(
          "catalog WAL missing on initialized volume".into(),
        ));
      }
      return Err(ObjErr::Io(Box::new(io)));
    }
  };
  let stat_size = wal_meta.size;
  // Records at or below an already-checkpointed boundary are skipped during the
  // witness-cutover crash window so only uncheckpointed records reach the overlay.
  let skip_upto = match witness {
    Some(w) if w[5] == 0 && checkpoint_lsn >= w[2] => checkpoint_lsn,
    _ => 0,
  };
  let mut max_seg: Option<u64> = None;
  let mut max_off: Option<u64> = None;
  let mut max_wal_lsn = 0_u64;
  let max_witnessed_lsn = (sync_policy != SyncPolicy::Buffered)
    .then(|| witness.map(|w| w[1]))
    .flatten();
  let mut reader = WalTailReader::open(wal_path, 0, false).await?;
  let mut lsm_stats = CatalogScanStats::default();
  while let Some(rec) = reader.next_record().await? {
    max_wal_lsn = max_wal_lsn.max(rec.lsn);
    let witnessed = max_witnessed_lsn.is_none_or(|limit| rec.lsn <= limit);
    if witnessed && rec.lsn > skip_upto {
      record_max_publish(&mut max_seg, &mut max_off, &rec.op);
      let prev_lsm_entry = match &rec.op {
        CommitOp::Publish { key, .. } | CommitOp::Tombstone { key, .. }
          if !next.lsm.is_empty()
            && !next.seg_lsm.seg_table.is_empty()
            && !next.overlay.contains_key(key) =>
        {
          next.lsm.get(key.as_bytes(), &mut lsm_stats).await?
        }
        _ => None,
      };
      apply_wal_record_with_prev(&mut next, rec, Some(&mut fence_cache), prev_lsm_entry)?;
    }
  }
  let valid_len = reader.finish().await?;
  if let Some(w) = witness {
    let special = w[5] == 0
      && stat_size > 0
      && checkpoint_lsn >= w[2]
      && max_wal_lsn <= w[2]
      && valid_len == stat_size;
    if special {
      if allow_truncate {
        // Initialization-only truncation: mount path runs before any runtime witness publish.
        let mut writer = WalWriter::new(wal_path.to_path_buf());
        writer.truncate_init_only(0, SyncPolicy::SyncAll).await?;
        if let Some(parent) = wal_path.parent() {
          sync_dir(&*hio::current_driver(), parent)
            .await
            .map_err(|e| {
              let io: StdIoError = e.into();
              ObjErr::Io(Box::new(io))
            })?;
        }
      }
      next.synced_wal_len = 0;
    } else {
      if valid_len < w[5] || next.next_lsn < w[1] {
        return Err(ObjErr::Corrupt {
          expected: w[5].min(u64::from(u32::MAX)) as u32,
          actual: valid_len.min(u64::from(u32::MAX)) as u32,
        });
      }
      let target_len = if sync_policy != SyncPolicy::Buffered {
        w[5]
      } else {
        valid_len
      };
      if allow_truncate && target_len < stat_size {
        // Initialization-only truncation: mount path runs before any runtime witness publish.
        let mut writer = WalWriter::new(wal_path.to_path_buf());
        writer
          .truncate_init_only(target_len, SyncPolicy::SyncAll)
          .await?;
      }
      next.synced_wal_len = target_len;
    }
  } else {
    next.synced_wal_len = valid_len;
  }
  Ok((next, fence_cache, max_seg, max_off))
}

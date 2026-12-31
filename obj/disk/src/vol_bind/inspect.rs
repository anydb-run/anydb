//! Read-only key inspection of bound directory and raw volumes without mutation.

use std::{cell::RefCell, collections::BTreeMap, path::Path};

use anydb_spi_obj::{ObjErr, ObjKey, ObjResult, VolKind, VolStore};
use tier_codec::LocalTierCodec;

use super::{SEGMENTS_DIR, catalog_binding, check_manifest, path_exists_async, probe_dir_layout};
use crate::{
  catalog::{CATALOG_DIR, CATALOG_WAL_FILE, CatalogEntry, CatalogScanStats, DeltaOp},
  catalog_sync::{CatalogState, load_catalog_state_readonly},
  cfg::{DiskCfg, SyncPolicy},
  read::{ReadVolCtx, read_entry_slice_readonly},
  seg_io::{check_volume_identity, map_vol_err, read_superblocks},
  seg_proto::SUPERBLOCK_GUARD_SIZE,
  vol::{DirCacheMode, DirSegVol, dir::DEFAULT_DIR_INIT_BYTES},
};

/// Snapshot of one bound volume collected through read-only catalog inspection.
pub struct InspectedVolKeys {
  /// Bound volume UUID from the winning superblock copy.
  pub vol_uuid: [u8; 16],
  /// Bound cluster UUID from the winning superblock copy.
  pub cluster_uuid: [u8; 16],
  /// Requested values by key, or `None` when the key is absent or deleted.
  pub values: BTreeMap<String, Option<Vec<u8>>>,
}

async fn lookup_entry(cat: &CatalogState, key: &ObjKey) -> ObjResult<Option<CatalogEntry>> {
  if let Some(op) = cat.overlay.get(key.as_str()) {
    return Ok(match op {
      DeltaOp::Put(entry) => Some(*entry),
      DeltaOp::Tombstone { .. } => None,
    });
  }
  if cat.lsm.is_empty() {
    return Ok(None);
  }
  let mut stats = CatalogScanStats::default();
  cat.lsm.get(key.as_str().as_bytes(), &mut stats).await
}

pub(crate) async fn inspect_vol_keys_readonly<V: VolStore>(
  catalog_dir: &Path,
  vol: &V,
  sync_policy: SyncPolicy,
  keys: &[&ObjKey],
) -> ObjResult<InspectedVolKeys> {
  let quorum = read_superblocks(vol)
    .await?
    .ok_or_else(|| ObjErr::Backend("inspected volume superblock missing".into()))?;
  let sb = quorum.sb;
  let bind = catalog_binding(catalog_dir)
    .await?
    .ok_or_else(|| ObjErr::Backend("inspected volume missing catalog binding".into()))?;
  if bind.vol_kind != vol.vol_kind() {
    return Err(ObjErr::Backend(
      "volume kind mismatch against bound catalog metadata".into(),
    ));
  }
  check_volume_identity(&sb, bind.cluster_uuid, bind.vol_uuid)?;
  check_manifest(catalog_dir).await?;
  let wal_path = catalog_dir.join(CATALOG_WAL_FILE);
  let (cat, ..) =
    load_catalog_state_readonly(catalog_dir, &wal_path, sb.active_seg_id.get(), sync_policy)
      .await?;
  let codec =
    RefCell::new(LocalTierCodec::new().map_err(|e| ObjErr::Backend(Box::from(e.to_string())))?);
  let ctx = ReadVolCtx {
    vol,
    seg_bytes: sb.seg_bytes.get(),
    codec: &codec,
  };
  let mut values = BTreeMap::new();
  for &key in keys {
    let value = match lookup_entry(&cat, key).await? {
      Some(entry) => Some(read_entry_slice_readonly(&ctx, key, &entry, None).await?),
      None => None,
    };
    values.insert(key.as_str().to_owned(), value);
  }
  Ok(InspectedVolKeys {
    vol_uuid: sb.vol_uuid,
    cluster_uuid: sb.cluster_uuid,
    values,
  })
}

pub(crate) async fn inspect_dir_keys_readonly(
  cfg: &DiskCfg,
  keys: &[&ObjKey],
) -> ObjResult<Option<InspectedVolKeys>> {
  let catalog_dir = cfg.root.join(CATALOG_DIR);
  let seg_dir = cfg.root.join(SEGMENTS_DIR);
  let has_catalog = path_exists_async(&catalog_dir).await?;
  let has_segments = path_exists_async(&seg_dir).await?;
  if !has_catalog && !has_segments {
    return Ok(None);
  }
  if !has_catalog || !has_segments {
    return Err(ObjErr::Backend(
      "directory volume requires both catalog and segments directories".into(),
    ));
  }
  let bind = catalog_binding(&catalog_dir).await?.ok_or_else(|| {
    ObjErr::Backend("existing volume missing catalog binding; refusing to inspect".into())
  })?;
  if bind.vol_kind != VolKind::DirSeg {
    return Err(ObjErr::Backend(
      "volume kind mismatch: expected directory store".into(),
    ));
  }
  check_manifest(&catalog_dir).await?;
  let layout = probe_dir_layout(&seg_dir).await?;
  let (seg_bytes, align) =
    layout.ok_or_else(|| ObjErr::Backend("directory volume superblock missing".into()))?;
  let min_cap = DEFAULT_DIR_INIT_BYTES.max(SUPERBLOCK_GUARD_SIZE as u64 + seg_bytes);
  let vol = DirSegVol::open_with_cache_mode(
    &seg_dir,
    align,
    seg_bytes,
    min_cap,
    DirCacheMode::DirectPreferred,
  )
  .await
  .map_err(map_vol_err)?;
  inspect_vol_keys_readonly(&catalog_dir, &vol, cfg.sync_policy, keys)
    .await
    .map(Some)
}

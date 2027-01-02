//! Offline repair for degraded raw block volumes preserving `UL1_49` identity checks.

use std::{
  fs::{File as StdFile, OpenOptions, TryLockError},
  io::{Error as StdIoError, ErrorKind as StdErrorKind},
  path::{Path, PathBuf},
};

use anydb_spi_obj::{ObjErr, ObjResult, VolKind, VolStore};
use hio_exec::spawn_blocking;
use hio_fs::{OpenOpt, metadata as hio_metadata, sync_dir};
use hio_trait::FileStat;
use ihash::HashSet;

use super::{catalog_binding, check_manifest, group::catalog_location, path_exists_async};
use crate::{
  catalog::{
    CATALOG_DIR, CATALOG_LOCK_FILE, CATALOG_WAL_FILE, CatalogLsm, WalWriter,
    read_wal_tail_streaming,
  },
  cfg::DiskCfg,
  seg_io::{
    check_volume_identity, map_vol_err, read_and_verify_segment_header, read_superblocks,
    repair_superblocks,
  },
  seg_proto::SuperblockQuorum,
  store::map_io,
  vol::RawBlockVol,
};

/// Per-volume outcome reported by [`repair_raw_offline`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OfflineVolumeRepair {
  /// Raw block device or backing image path inspected.
  pub dev_path: PathBuf,
  /// Catalog metadata root directory associated with this volume.
  pub meta_root: PathBuf,
  /// Bound cluster UUID verified against the superblock quorum.
  pub cluster_uuid: [u8; 16],
  /// Bound volume UUID verified against the superblock quorum.
  pub vol_uuid: [u8; 16],
  /// Winning superblock sequence number.
  pub sb_seq: u64,
  /// Number of degraded or stale superblock replica slots restored (`0..=2`).
  pub sb_repaired_slots: usize,
  /// Number of trailing torn bytes truncated from `catalog.wal`.
  pub wal_truncated_bytes: u64,
}

/// Summary returned by [`repair_raw_offline`] across one or more raw volumes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OfflineRepairReport {
  /// Total number of degraded superblock replica slots restored across all volumes.
  pub sb_repaired: usize,
  /// Total number of trailing torn bytes truncated from `catalog.wal` files.
  pub wal_truncated_bytes: u64,
  /// Per-volume repair outcomes in caller target order.
  pub volumes: Vec<OfflineVolumeRepair>,
}

struct OfflineLockGuard(Option<StdFile>);

impl Drop for OfflineLockGuard {
  fn drop(&mut self) {
    if let Some(file) = self.0.take() {
      let _ = file.unlock();
    }
  }
}

struct WalPlan {
  path: PathBuf,
  stat_size: u64,
  valid_len: u64,
}

struct RepairTarget {
  meta_root: PathBuf,
  catalog_dir: PathBuf,
  location: (u64, PathBuf),
  vol: RawBlockVol,
  stat: FileStat,
  quorum: SuperblockQuorum,
  wal: Option<WalPlan>,
  _lock: OfflineLockGuard,
}

#[derive(Default)]
struct SeenTargets {
  roots: HashSet<(u64, PathBuf)>,
  images: HashSet<u64>,
  volumes: HashSet<[u8; 16]>,
}

async fn try_lock_existing_catalog(catalog_dir: &Path) -> ObjResult<OfflineLockGuard> {
  let lock_path = catalog_dir.join(CATALOG_LOCK_FILE);
  let opened = spawn_blocking(
    move || match OpenOptions::new().write(true).open(&lock_path) {
      Ok(file) => Ok(Some(file)),
      Err(err) if err.kind() == StdErrorKind::NotFound => Ok(None),
      Err(err) => Err(err),
    },
  )
  .await
  .map_err(|_| {
    map_io(StdIoError::new(
      StdErrorKind::Interrupted,
      "offline repair lock open canceled",
    ))
  })?
  .map_err(map_io)?;
  let Some(file) = opened else {
    return Ok(OfflineLockGuard(None));
  };
  match file.try_lock() {
    Ok(()) => Ok(OfflineLockGuard(Some(file))),
    Err(TryLockError::WouldBlock) => Err(ObjErr::Backend(
      "raw volume catalog is locked by a running process; stop it before offline repair".into(),
    )),
    Err(TryLockError::Error(err)) => Err(map_io(err)),
  }
}

async fn check_handle_matches_path(vol: &RawBlockVol, expected: FileStat) -> ObjResult<()> {
  let current = vol.opened_stat().await.map_err(map_vol_err)?;
  let named = hio_metadata(&*crate::current_driver_obj()?, vol.path())
    .await
    .map_err(map_io)?;
  if current.ino != expected.ino
    || current.ino != named.ino
    || current.nlink == 0
    || current.size != expected.size
    || current.size != named.size
    || current.is_file != named.is_file
  {
    return Err(ObjErr::Backend(
      "raw target changed during offline repair".into(),
    ));
  }
  Ok(())
}

async fn inspect_active_segment(
  vol: &RawBlockVol,
  sb_seg_id: u64,
  sb_seg_bytes: u64,
) -> ObjResult<()> {
  if sb_seg_id == u64::MAX {
    return Ok(());
  }
  let header = read_and_verify_segment_header(vol, sb_seg_id, sb_seg_bytes).await?;
  if header.seg_id.get() != sb_seg_id || header.seg_bytes.get() != sb_seg_bytes {
    return Err(ObjErr::Backend("raw volume active segment mismatch".into()));
  }
  Ok(())
}

async fn inspect_catalog_wal(
  catalog_dir: &Path,
  lsm: &CatalogLsm,
  active_seg_id: u64,
) -> ObjResult<Option<WalPlan>> {
  let witness = WalWriter::load_witness_tuple(catalog_dir).await?;
  let allow_fresh_empty = witness.is_none() && lsm.is_empty() && active_seg_id == u64::MAX;
  if witness.is_none() && !allow_fresh_empty {
    return Err(ObjErr::Backend(
      "catalog witness missing on initialized volume; refusing offline repair".into(),
    ));
  }
  let wal_path = catalog_dir.join(CATALOG_WAL_FILE);
  if !path_exists_async(&wal_path).await? {
    return if allow_fresh_empty {
      Ok(None)
    } else {
      Err(ObjErr::Backend(
        "catalog WAL missing on initialized volume; refusing offline repair".into(),
      ))
    };
  }
  let stat_size = hio_metadata(&*crate::current_driver_obj()?, &wal_path)
    .await
    .map_err(map_io)?
    .size;
  let mut max_lsn = 0_u64;
  let valid_len = read_wal_tail_streaming(&wal_path, 0, false, |rec| {
    max_lsn = max_lsn.max(rec.lsn);
    Ok(())
  })
  .await?;
  if let Some(w) = witness {
    let checkpoint_lsn = lsm.checkpoint_lsn();
    let post_ckpt_ok =
      w[5] == 0 && checkpoint_lsn >= w[2] && checkpoint_lsn >= w[1] && max_lsn <= checkpoint_lsn;
    if !post_ckpt_ok && (valid_len < w[5] || max_lsn < w[1]) {
      return Err(ObjErr::Corrupt {
        expected: w[5].min(u64::from(u32::MAX)) as u32,
        actual: valid_len.min(u64::from(u32::MAX)) as u32,
      });
    }
  }
  Ok(Some(WalPlan {
    path: wal_path,
    stat_size,
    valid_len,
  }))
}

async fn validate_one(
  cfg: DiskCfg,
  path: &Path,
  seen: &mut SeenTargets,
) -> ObjResult<RepairTarget> {
  let location = catalog_location(&cfg.root).await?;
  if !seen.roots.insert(location.clone()) {
    return Err(ObjErr::Backend("duplicate raw group catalog".into()));
  }
  let catalog_dir = cfg.root.join(CATALOG_DIR);
  if !path_exists_async(&catalog_dir).await? {
    return Err(ObjErr::Backend(
      "raw volume catalog directory missing; refusing offline repair".into(),
    ));
  }
  let lock = try_lock_existing_catalog(&catalog_dir).await?;
  let bind = catalog_binding(&catalog_dir).await?.ok_or_else(|| {
    ObjErr::Backend("raw volume missing catalog binding; refusing offline repair".into())
  })?;
  if bind.vol_kind != VolKind::RawBlock {
    return Err(ObjErr::Backend(
      format!(
        "volume kind mismatch: catalog bound to {:?}, expected RawBlock",
        bind.vol_kind
      )
      .into(),
    ));
  }
  if bind.raw_path.as_deref() != Some(path) {
    return Err(ObjErr::Backend(
      "raw group path differs from bound catalog".into(),
    ));
  }
  if bind.cluster_uuid == [0; 16] || bind.vol_uuid == [0; 16] || !seen.volumes.insert(bind.vol_uuid)
  {
    return Err(ObjErr::Backend(
      "missing or duplicate raw volume identity".into(),
    ));
  }
  check_manifest(&catalog_dir).await?;

  let vol = RawBlockVol::open(path).await.map_err(map_vol_err)?;
  let stat = vol.opened_stat().await.map_err(map_vol_err)?;
  let capacity = vol.capacity_byte();
  if stat.is_file && (stat.ino == 0 || !seen.images.insert(stat.ino) || stat.size != capacity) {
    return Err(ObjErr::Backend("duplicate or incomplete raw image".into()));
  }
  check_handle_matches_path(&vol, stat).await?;

  let quorum = read_superblocks(&vol).await?.ok_or_else(|| {
    ObjErr::Backend("raw volume superblock missing; refusing offline repair".into())
  })?;
  check_volume_identity(&quorum.sb, bind.cluster_uuid, bind.vol_uuid)?;
  if quorum.sb.vol_bytes.get() != capacity {
    return Err(ObjErr::Backend(
      "raw group capacity differs from superblock".into(),
    ));
  }
  let active_seg_id = quorum.sb.active_seg_id.get();
  inspect_active_segment(&vol, active_seg_id, quorum.sb.seg_bytes.get()).await?;
  let lsm = CatalogLsm::open(&catalog_dir).await?;
  let wal = inspect_catalog_wal(&catalog_dir, &lsm, active_seg_id).await?;

  Ok(RepairTarget {
    meta_root: cfg.root,
    catalog_dir,
    location,
    vol,
    stat,
    quorum,
    wal,
    _lock: lock,
  })
}

async fn verify_target_unchanged(target: &RepairTarget) -> ObjResult<()> {
  if catalog_location(&target.meta_root).await? != target.location {
    return Err(ObjErr::Backend(
      "raw catalog location changed during offline repair".into(),
    ));
  }
  check_handle_matches_path(&target.vol, target.stat).await
}

async fn truncate_wal_and_sync(catalog_dir: &Path, plan: &WalPlan) -> ObjResult<u64> {
  if plan.valid_len >= plan.stat_size {
    return Ok(0);
  }
  let file = OpenOpt::new(crate::current_driver_obj()?)
    .write(true)
    .open(&plan.path)
    .await
    .map_err(map_io)?;
  let res = async {
    file.set_len(plan.valid_len).await.map_err(map_io)?;
    file.sync_all().await.map_err(map_io)
  }
  .await;
  let close_res = file.close().await;
  res?;
  close_res.map_err(map_io)?;
  sync_dir(&*crate::current_driver_obj()?, catalog_dir)
    .await
    .map_err(map_io)?;
  Ok(plan.stat_size - plan.valid_len)
}

async fn repair_one(target: &RepairTarget) -> ObjResult<OfflineVolumeRepair> {
  verify_target_unchanged(target).await?;
  let expected_sb = target.quorum.sb;
  let sb_repaired_slots = target.quorum.needs_repair.iter().filter(|&&d| d).count();
  if sb_repaired_slots > 0 {
    repair_superblocks(&target.vol, target.quorum).await?;
    let verified = read_superblocks(&target.vol).await?.ok_or_else(|| {
      ObjErr::Backend("raw volume superblock disappeared after offline repair".into())
    })?;
    check_volume_identity(&verified.sb, expected_sb.cluster_uuid, expected_sb.vol_uuid)?;
    if verified.sb.seq != expected_sb.seq
      || verified.sb.checksum != expected_sb.checksum
      || verified.needs_repair.contains(&true)
    {
      return Err(ObjErr::Backend(
        "offline superblock repair failed to restore all 4/4 replicas".into(),
      ));
    }
  }
  let wal_truncated_bytes = match &target.wal {
    Some(plan) => truncate_wal_and_sync(&target.catalog_dir, plan).await?,
    None => 0,
  };
  Ok(OfflineVolumeRepair {
    dev_path: target.vol.path().to_path_buf(),
    meta_root: target.meta_root.clone(),
    cluster_uuid: expected_sb.cluster_uuid,
    vol_uuid: expected_sb.vol_uuid,
    sb_seq: expected_sb.seq.get(),
    sb_repaired_slots,
    wal_truncated_bytes,
  })
}

/// Validates and repairs degraded raw block volume(s) offline.
///
/// Every target is verified read-only before any write is issued:
/// - refuses unbound, blank, duplicate, locked, or identity-mismatched volumes (`UL1_49`),
/// - refuses volumes without a valid superblock quorum (`< 2/4` matching replicas),
/// - refuses initialized volumes missing their catalog witness or missing witnessed WAL records,
/// - restores degraded `2/4` or `3/4` superblock slots and verifies all `4/4` slots match,
/// - truncates trailing torn bytes from `catalog.wal` followed by `sync_all` and `sync_dir`.
pub async fn repair_raw_offline(
  targets: impl IntoIterator<Item = (DiskCfg, PathBuf)>,
) -> ObjResult<OfflineRepairReport> {
  let mut seen = SeenTargets::default();
  let mut plans = Vec::new();
  for (cfg, path) in targets {
    plans.push(validate_one(cfg, &path, &mut seen).await?);
  }
  if plans.is_empty() {
    return Err(ObjErr::InvalidArg("empty raw drive set".into()));
  }
  let mut sb_repaired = 0_usize;
  let mut wal_truncated_bytes = 0_u64;
  let mut volumes = Vec::with_capacity(plans.len());
  for target in &plans {
    let outcome = repair_one(target).await?;
    sb_repaired = sb_repaired.saturating_add(outcome.sb_repaired_slots);
    wal_truncated_bytes = wal_truncated_bytes.saturating_add(outcome.wal_truncated_bytes);
    volumes.push(outcome);
  }
  Ok(OfflineRepairReport {
    sb_repaired,
    wal_truncated_bytes,
    volumes,
  })
}

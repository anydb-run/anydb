//! Read-only preparation of a local raw drive set before opening any catalog.

use std::{
  collections::BTreeSet,
  fs::symlink_metadata,
  io::ErrorKind,
  path::{Path, PathBuf},
};

use anydb_spi_obj::{ObjErr, ObjKey, ObjResult, VolStore};
use hio_buf::AlignedBuf;
use hio_fs::{metadata, read_dir};
use hio_trait::FileStat;

use super::{
  BindIdentity, InspectedVolKeys, VolBinding, catalog_binding, eligible_image,
  has_existing_catalog, inspect_mount, inspect_vol_keys_readonly, path_exists_async,
};
use crate::{
  catalog::{CATALOG_DIR, CATALOG_WAL_FILE, CatalogLsm, read_wal_tail_streaming},
  cfg::DiskCfg,
  seg_io::{
    DEFAULT_SEG_BYTES, map_vol_err, read_and_verify_segment_header, usable_seg_count,
    validate_empty_image_layout, verify_empty_image_aligned, verify_format_header_aligned,
  },
  seg_proto::{Superblock, SuperblockQuorum},
  store::{DiskObjStore, map_io},
  vol::{RawBlockVol, VolBackend},
};

pub(super) struct GroupCheck {
  binding: Option<VolBinding>,
  capacity: u64,
}

impl GroupCheck {
  // Repeat the identity checks under each catalog lock. A prepared image may
  // never turn into an existing mount or vice versa.
  pub(super) fn check(
    &self,
    binding: Option<&VolBinding>,
    quorum: Option<&SuperblockQuorum>,
    capacity: u64,
  ) -> ObjResult<()> {
    if binding != self.binding.as_ref() || capacity != self.capacity {
      return Err(ObjErr::Backend(
        "raw group binding or capacity changed".into(),
      ));
    }
    if let Some(q) = quorum {
      if q.needs_repair.contains(&true) || q.sb.active_seg_id.get() == u64::MAX {
        return Err(ObjErr::Backend(
          "raw group requires offline superblock repair".into(),
        ));
      }
      if q.sb.vol_bytes.get() != capacity {
        return Err(ObjErr::Backend(
          "raw group capacity differs from superblock".into(),
        ));
      }
    }
    Ok(())
  }
}

async fn verify_catalog(catalog: &Path, vol: &RawBlockVol, sb: &Superblock) -> ObjResult<()> {
  if !has_existing_catalog(catalog).await? {
    return Err(ObjErr::Backend(
      "bound raw volume missing catalog records".into(),
    ));
  }
  let id = sb.active_seg_id.get();
  let stride = sb.seg_bytes.get();
  let header = read_and_verify_segment_header(vol, id, stride).await?;
  if header.seg_id.get() != id || header.seg_bytes.get() != stride {
    return Err(ObjErr::Backend("raw volume active segment mismatch".into()));
  }
  // The normal catalog loader repairs torn tails; preparation must never do so.
  CatalogLsm::open(catalog).await?;
  let wal = catalog.join(CATALOG_WAL_FILE);
  if path_exists_async(&wal).await? {
    let expected = metadata(&*crate::current_driver_obj()?, &wal)
      .await
      .map_err(map_io)?
      .size;
    let valid = read_wal_tail_streaming(&wal, 0, false, |_| Ok(())).await?;
    if valid != expected {
      return Err(ObjErr::Backend(
        "raw volume catalog WAL requires offline repair".into(),
      ));
    }
  }
  Ok(())
}

// Identify the nearest existing directory and the yet-to-be-created suffix.
// This catches aliases of an empty catalog, its root or the shared data directory.
pub(super) async fn catalog_location(root: &Path) -> ObjResult<(u64, PathBuf)> {
  let catalog = root.join(CATALOG_DIR);
  let anchor = if path_exists_async(&catalog).await? {
    catalog.as_path()
  } else if path_exists_async(root).await? {
    root
  } else {
    root
      .parent()
      .ok_or_else(|| ObjErr::InvalidArg("missing raw catalog parent".into()))?
  };
  let suffix = catalog
    .strip_prefix(anchor)
    .map_err(|_| ObjErr::InvalidArg("invalid raw catalog path".into()))?;
  let parent = if anchor.as_os_str().is_empty() {
    Path::new(".")
  } else {
    anchor
  };
  let stat = metadata(&*crate::current_driver_obj()?, parent)
    .await
    .map_err(map_io)?;
  if !stat.is_dir || stat.ino == 0 {
    return Err(ObjErr::Backend("invalid raw catalog directory".into()));
  }
  Ok((stat.ino, suffix.to_path_buf()))
}

struct PreparedRawVolume {
  cfg: DiskCfg,
  vol: RawBlockVol,
  ident: BindIdentity,
  stat: FileStat,
  location: (u64, PathBuf),
  new_dev: Option<u64>,
}

// A new volume needs a pristine metadata root. A stale symlink, directory
// store or partial initialization is evidence to preserve for recovery.
async fn require_unused_root(root: &Path) -> ObjResult<()> {
  match symlink_metadata(root) {
    Err(err) if err.kind() == ErrorKind::NotFound => return Ok(()),
    Err(err) => return Err(map_io(err)),
    Ok(stat)
      if stat.is_dir()
        && read_dir(&*crate::current_driver_obj()?, root)
          .await
          .map_err(map_io)?
          .is_empty() =>
    {
      return Ok(());
    }
    Ok(_) => {}
  }
  Err(ObjErr::Backend(
    "raw initialization requires an unused metadata root".into(),
  ))
}

impl PreparedRawVolume {
  async fn check_location(&self) -> ObjResult<()> {
    if catalog_location(&self.cfg.root).await? != self.location {
      return Err(ObjErr::Backend(
        "raw catalog location changed during preparation".into(),
      ));
    }
    Ok(())
  }

  async fn check_open_handle_and_mount(&self) -> ObjResult<Option<SuperblockQuorum>> {
    let current = self.vol.opened_stat().await.map_err(map_vol_err)?;
    let named = metadata(&*crate::current_driver_obj()?, self.vol.path())
      .await
      .map_err(map_io)?;
    if current.ino != self.stat.ino
      || current.ino != named.ino
      || current.nlink == 0
      || current.size != self.stat.size
      || current.size != named.size
      || current.is_file != named.is_file
    {
      return Err(ObjErr::Backend(
        "raw group target changed during preparation".into(),
      ));
    }
    let catalog = self.cfg.root.join(CATALOG_DIR);
    inspect_mount(&catalog, &self.vol, &self.ident).await
  }

  // Validate catalog or 512 KiB format guard during `prepare` / `prepare_new`.
  // Full-disk empty verification runs once in `open_if_running` so it avoids
  // duplicate scans and honors cooperative shutdown checks mid-scan.
  async fn verify_header(&self) -> ObjResult<()> {
    let catalog = self.cfg.root.join(CATALOG_DIR);
    match self.check_open_handle_and_mount().await? {
      Some(quorum) => verify_catalog(&catalog, &self.vol, &quorum.sb).await,
      None => {
        validate_empty_image_layout(&self.vol, self.ident.seg_bytes)?;
        verify_format_header_aligned(&self.vol).await
      }
    }
  }

  async fn verify_with_stop(
    &mut self,
    scan_buf: &mut Option<AlignedBuf>,
    stopped: &impl Fn() -> bool,
  ) -> ObjResult<()> {
    let catalog = self.cfg.root.join(CATALOG_DIR);
    match self.check_open_handle_and_mount().await? {
      Some(quorum) => verify_catalog(&catalog, &self.vol, &quorum.sb).await,
      None => {
        verify_empty_image_aligned(&self.vol, self.ident.seg_bytes, scan_buf, stopped).await?;
        self.ident.empty_verified = true;
        Ok(())
      }
    }
  }
}

/// A single-use, ordered set of raw volume handles verified without writing.
///
/// Dropping the set before [`Self::open`] abandons preparation. The caller
/// remains responsible for authorizing the device list and checking node
/// ownership, external mounts, snapshots and cluster layout.
pub struct PreparedRawVolumes(Vec<PreparedRawVolume>);

impl PreparedRawVolumes {
  /// Prepare an explicitly authorized, entirely blank set of Linux block devices.
  ///
  /// Each tuple contains the metadata root configuration, stable device path,
  /// expected Linux `dev_t` and exact capacity in bytes. The caller must verify
  /// node ownership, LV identities, mount sources and cluster-wide authorization.
  /// No catalog or device is modified until [`Self::open`]. This is not a
  /// recovery entry point for a partially initialized set.
  pub async fn prepare_new(
    cluster_uuid: [u8; 16],
    targets: impl IntoIterator<Item = (DiskCfg, PathBuf, u64, u64)>,
  ) -> ObjResult<Self> {
    if cluster_uuid == [0; 16] {
      return Err(ObjErr::InvalidArg("missing raw cluster identity".into()));
    }
    let mut devices = BTreeSet::new();
    let mut roots = BTreeSet::new();
    let mut plan = Vec::new();
    for (cfg, path, dev, bytes) in targets {
      if dev == 0
        || usable_seg_count(bytes, DEFAULT_SEG_BYTES) == 0
        || !path.is_absolute()
        || path.to_str().is_none()
      {
        return Err(ObjErr::InvalidArg(
          "invalid raw device authorization".into(),
        ));
      }
      if !devices.insert(dev) {
        return Err(ObjErr::InvalidArg(
          "duplicate raw device authorization".into(),
        ));
      }
      require_unused_root(&cfg.root).await?;
      let location = catalog_location(&cfg.root).await?;
      if !roots.insert(location.clone()) {
        return Err(ObjErr::Backend("duplicate raw group catalog".into()));
      }
      plan.push((cfg, path, dev, bytes, location));
    }
    if plan.is_empty() {
      return Err(ObjErr::InvalidArg("empty raw drive set".into()));
    }
    let mut drives = Vec::with_capacity(plan.len());
    for (cfg, path, dev, capacity, location) in plan {
      let vol = RawBlockVol::open_new_block(&path, dev, capacity)
        .await
        .map_err(map_vol_err)?;
      let stat = vol.opened_stat().await.map_err(map_vol_err)?;
      let mut ident = BindIdentity::new(DEFAULT_SEG_BYTES, Some(path), Some(cluster_uuid));
      ident.group = Some(GroupCheck {
        binding: None,
        capacity,
      });
      drives.push(PreparedRawVolume {
        cfg,
        vol,
        ident,
        stat,
        location,
        new_dev: Some(dev),
      });
    }
    // Hold every exclusive descriptor throughout header and target validation.
    for drive in &drives {
      drive.verify_header().await?;
    }
    let prepared = Self(drives);
    prepared.check_new_targets().await?;
    Ok(prepared)
  }

  // The first path or its parent may have changed during the final scan.
  async fn check_new_targets(&self) -> ObjResult<()> {
    for drive in &self.0 {
      if let Some(dev) = drive.new_dev {
        drive.check_location().await?;
        require_unused_root(&drive.cfg.root).await?;
        drive.vol.verify_new_block(dev).await.map_err(map_vol_err)?;
      }
    }
    Ok(())
  }

  /// Verify all local bindings, superblock copies, capacities and identities.
  /// Only explicitly named, entirely blank regular images can form a new set.
  pub async fn prepare(targets: impl IntoIterator<Item = (DiskCfg, PathBuf)>) -> ObjResult<Self> {
    let mut drives = Vec::new();
    let mut roots = BTreeSet::new();
    let mut images = BTreeSet::new();
    let mut volumes = BTreeSet::new();
    let mut bound = None;
    for (cfg, path) in targets {
      let location = catalog_location(&cfg.root).await?;
      if !roots.insert(location.clone()) {
        return Err(ObjErr::Backend("duplicate raw group catalog".into()));
      }
      let binding = catalog_binding(&cfg.root.join(CATALOG_DIR)).await?;
      if bound
        .replace(binding.is_some())
        .is_some_and(|was| was != binding.is_some())
      {
        return Err(ObjErr::Backend(
          "cannot mix new and existing raw volumes".into(),
        ));
      }
      if let Some(bind) = &binding {
        if bind.raw_path.as_ref() != Some(&path) {
          return Err(ObjErr::Backend(
            "raw group path differs from bound catalog".into(),
          ));
        }
        if bind.cluster_uuid == [0; 16]
          || bind.vol_uuid == [0; 16]
          || !volumes.insert(bind.vol_uuid)
        {
          return Err(ObjErr::Backend(
            "missing or duplicate raw volume identity".into(),
          ));
        }
      }
      let vol = RawBlockVol::open(&path).await.map_err(map_vol_err)?;
      let stat = vol.opened_stat().await.map_err(map_vol_err)?;
      let capacity = vol.capacity_byte();
      // The portable stat API has no device number. Conservatively reject
      // ambiguous file identifiers rather than initialize the same image twice.
      if stat.is_file && (stat.ino == 0 || !images.insert(stat.ino) || stat.size != capacity) {
        return Err(ObjErr::Backend("duplicate or incomplete raw image".into()));
      }
      let init = binding.is_none() && eligible_image(&path, stat, capacity);
      let mut ident = BindIdentity::new(DEFAULT_SEG_BYTES, init.then_some(path), None);
      ident.group = Some(GroupCheck { binding, capacity });
      let drive = PreparedRawVolume {
        cfg,
        vol,
        ident,
        stat,
        location,
        new_dev: None,
      };
      drive.verify_header().await?;
      drives.push(drive);
    }
    if drives.is_empty() {
      return Err(ObjErr::InvalidArg("empty raw drive set".into()));
    }
    Ok(Self(drives))
  }

  /// Recheck the entire set before the first write, then mount the same open
  /// handles in order. Failures during subsequent writes are not transactional.
  pub async fn open(self) -> ObjResult<Vec<DiskObjStore>> {
    self.open_if_running(|| false).await
  }

  /// Inspects requested keys on every initialized prepared volume without writing.
  pub async fn inspect_keys_readonly(
    &self,
    keys: &[&ObjKey],
  ) -> ObjResult<Vec<Option<InspectedVolKeys>>> {
    let mut inspected_li = Vec::with_capacity(self.0.len());
    for drive in &self.0 {
      let bound = drive
        .ident
        .group
        .as_ref()
        .is_some_and(|check| check.binding.is_some());
      if !bound {
        inspected_li.push(None);
        continue;
      }
      let catalog = drive.cfg.root.join(CATALOG_DIR);
      let inspected =
        inspect_vol_keys_readonly(&catalog, &drive.vol, drive.cfg.sync_policy, keys).await?;
      inspected_li.push(Some(inspected));
    }
    Ok(inspected_li)
  }

  /// Check for shutdown before, during, and after the read-only group scan.
  /// Once catalog creation starts, finish mounting without polling shutdown
  /// between drives to avoid leaving a partially initialized group.
  pub async fn open_if_running(
    mut self,
    stopped: impl Fn() -> bool,
  ) -> ObjResult<Vec<DiskObjStore>> {
    if stopped() {
      return Err(ObjErr::Cancelled);
    }
    let mut scan_buf = None;
    for drive in &mut self.0 {
      if stopped() {
        return Err(ObjErr::Cancelled);
      }
      drive.check_location().await?;
      if drive.new_dev.is_none() {
        drive.vol.refresh_capacity().await.map_err(map_vol_err)?;
      }
      drive.verify_with_stop(&mut scan_buf, &stopped).await?;
    }
    drop(scan_buf);
    // Capacity and aliases must still agree after the slowest full scan.
    self.check_new_targets().await?;
    if stopped() {
      return Err(ObjErr::Cancelled);
    }
    let mut stores = Vec::with_capacity(self.0.len());
    for PreparedRawVolume {
      cfg, vol, ident, ..
    } in self.0
    {
      let store =
        DiskObjStore::open_with_aligned_vol_inner(cfg, VolBackend::Raw(vol), ident).await?;
      stores.push(store);
    }
    Ok(stores)
  }
}

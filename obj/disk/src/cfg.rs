//! Disk store configuration, durability policy, raw-device discovery, and advisory lock.

use core::{
  cell::Cell,
  sync::atomic::{AtomicBool, AtomicUsize, Ordering},
  time::Duration,
};
use std::{
  collections::BTreeMap,
  fs::{File as StdFile, OpenOptions, TryLockError},
  io::{Error as StdIoError, ErrorKind},
  path::{Path, PathBuf},
  sync::{Arc, Mutex as StdMutex, Weak},
};

use anydb_spi_obj::{ChecksumAlg, ObjErr, ObjResult, VolKind};
use hio::{spawn_blocking, time::sleep, yield_now};

use crate::format::DEFAULT_BLOCK_BYTE;

/// Default directory containing numbered AnyDB raw block devices (`raw0`, `raw1`, ...).
pub const DEFAULT_RAW_DEV_DIR: &str = "/dev/anydb";
/// Maximum numbered raw drive slots probed by [`probe_raw_drive_li_in`].
pub const MAX_RAW_DRIVE_PROBE: usize = 16;

fn is_writable_raw_candidate(path: &Path) -> bool {
  path.exists() && !path.is_dir() && OpenOptions::new().read(true).write(true).open(path).is_ok()
}

/// Probes all writable numbered raw block devices in `dir` (`raw0`..`raw15`).
#[must_use]
pub fn probe_raw_drive_li_in(dir: &Path) -> Vec<PathBuf> {
  if !dir.is_dir() {
    return Vec::new();
  }
  let mut dev_li = Vec::new();
  for idx in 0..MAX_RAW_DRIVE_PROBE {
    let candidate = dir.join(format!("raw{idx}"));
    if is_writable_raw_candidate(&candidate) {
      dev_li.push(candidate);
    }
  }
  dev_li
}

/// Probes default Linux raw block drives (`/dev/anydb/raw{0..15}`).
#[must_use]
pub fn probe_raw_drive_li() -> Vec<PathBuf> {
  probe_raw_drive_li_in(Path::new(DEFAULT_RAW_DEV_DIR))
}

/// Volume target resolution: explicit `raw_dev` is always pinned strictly as `RawBlock`;
/// unconfigured (`None`) probes writable `/dev/anydb/raw*` candidates before falling back to `fallback_dir`.
pub fn probe_raw_or_dir(raw_dev: Option<&Path>, fallback_dir: &Path) -> (VolKind, PathBuf) {
  if let Some(candidate) = raw_dev {
    return (VolKind::RawBlock, candidate.to_path_buf());
  }
  if let Some(candidate) = probe_raw_drive_li().into_iter().next() {
    return (VolKind::RawBlock, candidate);
  }
  (VolKind::DirSeg, fallback_dir.to_path_buf())
}

/// Durability level applied before an atomic object rename or hard link.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SyncPolicy {
  /// Buffer writes in the OS page cache.
  Buffered,
  /// Call `fdatasync` before publishing the object into place.
  #[default]
  SyncData,
  /// Call full `fsync` and `sync_dir` before returning.
  SyncAll,
}

/// Configuration for [`crate::DiskObjStore`].
#[derive(Debug, Clone)]
pub struct DiskCfg {
  /// Root directory holding `data/` (for directory segments) and `catalog/`.
  pub root: PathBuf,
  /// Checksum block size in bytes (defaults to 64 KiB).
  pub block_byte: u32,
  /// Durability mode for object writes.
  pub sync_policy: SyncPolicy,
  /// Checksum algorithm stored alongside newly written objects.
  pub checksum_alg: ChecksumAlg,
}

impl DiskCfg {
  /// Creates a configuration with default 64 KiB CRC32C blocks and `fdatasync` durability.
  pub fn new(root: impl Into<PathBuf>) -> Self {
    Self {
      root: root.into(),
      block_byte: DEFAULT_BLOCK_BYTE,
      sync_policy: SyncPolicy::SyncData,
      checksum_alg: ChecksumAlg::default(),
    }
  }
}

/// Non-blocking exclusive advisory lock guard referencing an open `catalog.lock` descriptor.
pub(crate) struct LockFileGuard<'a>(&'a StdFile);

impl Drop for LockFileGuard<'_> {
  fn drop(&mut self) {
    let _ = self.0.unlock();
  }
}

pub(crate) async fn open_lock_file(
  path: &Path,
  map_io: fn(StdIoError) -> ObjErr,
) -> ObjResult<StdFile> {
  let lock_path = path.to_path_buf();
  spawn_blocking(move || {
    OpenOptions::new()
      .create(true)
      .write(true)
      .truncate(false)
      .open(&lock_path)
  })
  .await
  .map_err(|_| {
    map_io(StdIoError::new(
      ErrorKind::Interrupted,
      "lock open canceled",
    ))
  })?
  .map_err(map_io)
}

pub(crate) async fn acquire_cached_lock_file(
  file: &StdFile,
  map_io: fn(StdIoError) -> ObjErr,
) -> ObjResult<LockFileGuard<'_>> {
  let mut yield_cnt = 0_u8;
  let mut backoff_us = 100_u64;
  loop {
    match file.try_lock() {
      Ok(()) => return Ok(LockFileGuard(file)),
      Err(TryLockError::WouldBlock) => {
        if yield_cnt < 4 {
          yield_cnt += 1;
          yield_now().await;
        } else {
          sleep(Duration::from_micros(backoff_us)).await;
          backoff_us = (backoff_us * 2).min(2_000);
        }
      }
      Err(TryLockError::Error(err)) => return Err(map_io(err)),
    }
  }
}

pub(crate) struct SharedCatalogSlot {
  count: AtomicUsize,
  cohort_shared: AtomicBool,
}

static SHARED_CATALOGS: StdMutex<Option<BTreeMap<PathBuf, Weak<SharedCatalogSlot>>>> =
  StdMutex::new(None);

/// Tracks whether multiple live `DiskObjStore` handles in this process share `catalog_dir`.
pub(crate) struct CatalogHandleLease {
  key: PathBuf,
  slot: Arc<SharedCatalogSlot>,
  explicit_shared: Cell<bool>,
}

impl CatalogHandleLease {
  pub(crate) fn acquire(catalog_dir: &Path) -> Self {
    let key = catalog_dir
      .canonicalize()
      .unwrap_or_else(|_| catalog_dir.to_path_buf());
    let mut guard = match SHARED_CATALOGS.lock() {
      Ok(g) => g,
      Err(poisoned) => poisoned.into_inner(),
    };
    let map = guard.get_or_insert_with(BTreeMap::new);
    let slot = map.get(&key).and_then(Weak::upgrade).unwrap_or_else(|| {
      let fresh = Arc::new(SharedCatalogSlot {
        count: AtomicUsize::new(0),
        cohort_shared: AtomicBool::new(false),
      });
      map.insert(key.clone(), Arc::downgrade(&fresh));
      fresh
    });
    let prev = slot.count.fetch_add(1, Ordering::AcqRel);
    if prev >= 1 {
      slot.cohort_shared.store(true, Ordering::Release);
    }
    Self {
      key,
      slot,
      explicit_shared: Cell::new(false),
    }
  }

  #[inline]
  pub(crate) fn is_shared(&self) -> bool {
    self.explicit_shared.get()
      || self.slot.cohort_shared.load(Ordering::Acquire)
      || self.slot.count.load(Ordering::Acquire) > 1
  }

  pub(crate) fn set_explicit_shared(&self, shared: bool) {
    self.explicit_shared.set(shared);
  }
}

impl Drop for CatalogHandleLease {
  fn drop(&mut self) {
    if self.slot.count.fetch_sub(1, Ordering::AcqRel) == 1 {
      let mut guard = match SHARED_CATALOGS.lock() {
        Ok(g) => g,
        Err(poisoned) => poisoned.into_inner(),
      };
      if let Some(map) = guard.as_mut()
        && map.get(&self.key).and_then(Weak::upgrade).is_none()
      {
        map.remove(&self.key);
      }
    }
  }
}

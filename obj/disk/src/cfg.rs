//! Disk store configuration, durability policy, raw-device discovery, and advisory lock.

use core::cell::Cell;
use std::{
  cell::RefCell,
  collections::BTreeMap,
  fs::{File as StdFile, OpenOptions, TryLockError},
  io::{Error as StdIoError, ErrorKind},
  path::{Path, PathBuf},
  rc::Rc,
};

use anydb_spi_obj::{ChecksumAlg, ObjErr, ObjResult, VolKind};
use hio_ctrl::ExpBackoff;
use hio_exec::{sleep, spawn_blocking, yield_now};
use hio_fs::AtomicSyncMode;

use crate::format::DEFAULT_BLOCK_BYTE;

mod staged;
mod sync_group;

pub(crate) use sync_group::SyncGroup;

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
  (0..MAX_RAW_DRIVE_PROBE)
    .map(|idx| dir.join(format!("raw{idx}")))
    .filter(|candidate| is_writable_raw_candidate(candidate))
    .collect()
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

impl SyncPolicy {
  /// Converts this durability policy into the matching atomic-write sync mode.
  pub(crate) const fn atomic_sync_mode(self) -> AtomicSyncMode {
    match self {
      Self::Buffered => AtomicSyncMode::None,
      Self::SyncData => AtomicSyncMode::Data,
      Self::SyncAll => AtomicSyncMode::Full,
    }
  }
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

  pub(crate) fn validate(&self) -> ObjResult<()> {
    if self.block_byte == 0 {
      return Err(ObjErr::InvalidArg(
        "disk config block_byte must be non-zero".into(),
      ));
    }
    Ok(())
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
  let mut backoff = ExpBackoff::new(100, 2_000, 5).state();
  loop {
    match file.try_lock() {
      Ok(()) => return Ok(LockFileGuard(file)),
      Err(TryLockError::WouldBlock) => {
        if yield_cnt < 4 {
          yield_cnt += 1;
          yield_now().await;
        } else {
          sleep(backoff.next_equal_jitter()).await;
        }
      }
      Err(TryLockError::Error(err)) => return Err(map_io(err)),
    }
  }
}

pub(crate) struct SharedCatalogSlot {
  count: Cell<usize>,
  cohort_shared: Cell<bool>,
}

thread_local! {
  static SHARED_CATALOGS: RefCell<BTreeMap<PathBuf, Rc<SharedCatalogSlot>>> =
    const { RefCell::new(BTreeMap::new()) };
}

/// Tracks whether multiple live `DiskObjStore` handles on this core share `catalog_dir`.
pub(crate) struct CatalogHandleLease {
  key: PathBuf,
  slot: Rc<SharedCatalogSlot>,
  explicit_shared: Cell<bool>,
}

impl CatalogHandleLease {
  pub(crate) async fn acquire(
    catalog_dir: &Path,
    map_io: fn(StdIoError) -> ObjErr,
  ) -> ObjResult<Self> {
    let dir = catalog_dir.to_path_buf();
    let key = spawn_blocking(move || dir.canonicalize())
      .await
      .map_err(|_| {
        map_io(StdIoError::new(
          ErrorKind::Interrupted,
          "catalog canonicalize canceled",
        ))
      })?
      .map_err(map_io)?;
    let slot = SHARED_CATALOGS.with(|cell| {
      let mut map = cell.borrow_mut();
      Rc::clone(map.entry(key.clone()).or_insert_with(|| {
        Rc::new(SharedCatalogSlot {
          count: Cell::new(0),
          cohort_shared: Cell::new(false),
        })
      }))
    });
    let prev = slot.count.get();
    slot.count.set(prev.saturating_add(1));
    if prev >= 1 {
      slot.cohort_shared.set(true);
    }
    Ok(Self {
      key,
      slot,
      explicit_shared: Cell::new(false),
    })
  }

  #[inline]
  pub(crate) fn is_shared(&self) -> bool {
    self.explicit_shared.get() || self.slot.cohort_shared.get() || self.slot.count.get() > 1
  }

  pub(crate) fn set_explicit_shared(&self, shared: bool) {
    self.explicit_shared.set(shared);
  }
}

impl Drop for CatalogHandleLease {
  fn drop(&mut self) {
    let next = self.slot.count.get().saturating_sub(1);
    self.slot.count.set(next);
    if next == 0 {
      let _ = SHARED_CATALOGS.try_with(|cell| {
        if let Ok(mut map) = cell.try_borrow_mut() {
          map.remove(&self.key);
        }
      });
    }
  }
}

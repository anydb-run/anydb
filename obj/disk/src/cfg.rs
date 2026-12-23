//! Disk store configuration, durability policy, raw-device discovery, and advisory lock.

use std::{
  fs::{File as StdFile, OpenOptions, TryLockError},
  io::Error as StdIoError,
  path::{Path, PathBuf},
};

use anydb_spi_obj::{ChecksumAlg, ObjErr, ObjResult, VolKind};
use hio::yield_now;

use crate::format::DEFAULT_BLOCK_BYTE;

/// Default Linux LVM raw block device path probed before falling back to directory segments.
pub const DEFAULT_RAW_DEV_PATH: &str = "/dev/anydb/raw";

/// Zero-config volume discovery: uses `raw_dev` (default `/dev/anydb/raw`) when present and
/// writable, otherwise falls back cleanly to `fallback_dir` (`DirSeg`).
pub fn probe_raw_or_dir(raw_dev: Option<&Path>, fallback_dir: &Path) -> (VolKind, PathBuf) {
  let candidate = raw_dev.unwrap_or_else(|| Path::new(DEFAULT_RAW_DEV_PATH));
  if candidate.exists()
    && OpenOptions::new().read(true).write(true).open(candidate).is_ok()
  {
    (VolKind::RawBlock, candidate.to_path_buf())
  } else {
    (VolKind::DirSeg, fallback_dir.to_path_buf())
  }
}

/// Durability level applied before an atomic object rename or hard link.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SyncPolicy {
  /// Buffer writes in the OS page cache.
  #[default]
  Buffered,
  /// Call `fdatasync` before publishing the object into place.
  SyncData,
  /// Call full `fsync` and `sync_dir` before returning.
  SyncAll,
}

/// Configuration for [`crate::DiskObjStore`].
#[derive(Debug, Clone)]
pub struct DiskCfg {
  /// Root directory holding `data/`, `fence/`, `tmp/`, and `catalog/`.
  pub root: PathBuf,
  /// Checksum block size in bytes (defaults to 64 KiB).
  pub block_byte: u32,
  /// Durability mode for object writes.
  pub sync_policy: SyncPolicy,
  /// Checksum algorithm stored alongside newly written objects.
  pub checksum_alg: ChecksumAlg,
}

impl DiskCfg {
  /// Creates a configuration with default 64 KiB CRC32C blocks and buffered sync.
  pub fn new(root: impl Into<PathBuf>) -> Self {
    Self {
      root: root.into(),
      block_byte: DEFAULT_BLOCK_BYTE,
      sync_policy: SyncPolicy::Buffered,
      checksum_alg: ChecksumAlg::default(),
    }
  }
}

/// Non-blocking exclusive advisory file lock guard releasing on drop.
pub(crate) struct ScopeLockGuard(StdFile);

impl Drop for ScopeLockGuard {
  fn drop(&mut self) {
    let _ = self.0.unlock();
  }
}

pub(crate) async fn acquire_lock_file(
  path: &Path,
  map_io: fn(StdIoError) -> ObjErr,
) -> ObjResult<ScopeLockGuard> {
  loop {
    let file = OpenOptions::new()
      .create(true)
      .write(true)
      .truncate(false)
      .open(path)
      .map_err(map_io)?;
    match file.try_lock() {
      Ok(()) => return Ok(ScopeLockGuard(file)),
      Err(TryLockError::WouldBlock) => yield_now().await,
      Err(TryLockError::Error(err)) => return Err(map_io(err)),
    }
  }
}

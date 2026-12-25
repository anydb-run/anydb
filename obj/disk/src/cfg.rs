//! Disk store configuration, durability policy, raw-device discovery, and advisory lock.

use core::time::Duration;
use std::{
  fs::{File as StdFile, OpenOptions, TryLockError},
  io::{Error as StdIoError, ErrorKind},
  path::{Path, PathBuf},
};

use anydb_spi_obj::{ChecksumAlg, ObjErr, ObjResult, VolKind};
use hio::{spawn_blocking, time::sleep, yield_now};

use crate::format::DEFAULT_BLOCK_BYTE;

/// Default Linux LVM raw block device path probed before falling back to directory segments.
pub const DEFAULT_RAW_DEV_PATH: &str = "/dev/anydb/raw";
/// Default directory containing numbered AnyDB raw block devices (`raw0`, `raw1`, ...).
pub const DEFAULT_RAW_DEV_DIR: &str = "/dev/anydb";
/// Maximum numbered raw drive slots probed by [`probe_raw_drive_li_in`].
pub const MAX_RAW_DRIVE_PROBE: usize = 16;

fn is_writable_raw_candidate(path: &Path) -> bool {
  path.exists() && !path.is_dir() && OpenOptions::new().read(true).write(true).open(path).is_ok()
}

/// Probes all writable raw block devices in `dir` (`raw0`..`raw15`, or legacy `raw`).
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
  if dev_li.is_empty() {
    let legacy = dir.join("raw");
    if is_writable_raw_candidate(&legacy) {
      dev_li.push(legacy);
    }
  }
  dev_li
}

/// Probes default Linux raw block drives (`/dev/anydb/raw{0..15}` or `/dev/anydb/raw`).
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
  let lock_path = path.to_path_buf();
  let file = spawn_blocking(move || {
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
  .map_err(map_io)?;

  let mut yield_cnt = 0_u8;
  let mut backoff_us = 100_u64;
  loop {
    match file.try_lock() {
      Ok(()) => return Ok(ScopeLockGuard(file)),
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

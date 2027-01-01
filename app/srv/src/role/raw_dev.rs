//! Raw block device configuration and boot-thread path probe cache.

use core::result::Result as CoreResult;
use std::{
  collections::BTreeMap,
  fs,
  io::ErrorKind,
  path::{Path, PathBuf},
};

use crate::error::{Error, Result};

/// Default per-device NVMe weighted in-flight I/O cost shared across cores on one disk.
pub const DEFAULT_NVME_IO_BUDGET_COST: u64 = 4096;

const RAW_DEV_CACHE_CAP: usize = 256;

/// Preloaded immutable raw-device path probe cache populated on the boot thread.
#[derive(Debug, Clone, Default)]
pub struct RawDevCache {
  entry_li: BTreeMap<PathBuf, CoreResult<bool, String>>,
  overflowed: bool,
}

impl RawDevCache {
  /// Builds an immutable raw-device cache from `nvme_li`, failing on capacity overflow or
  /// non-`NotFound` metadata probe errors.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Invalid`] if distinct non-`/dev/` paths exceed `RAW_DEV_CACHE_CAP` or
  /// any path fails metadata inspection (other than `NotFound`).
  pub fn try_preload(nvme_li: &[NvmeDeviceCfg]) -> Result<Self> {
    if nvme_li.is_empty() {
      return Ok(Self::default());
    }
    let mut entry_li = BTreeMap::new();
    for nvme in nvme_li {
      if nvme.path.starts_with("/dev/") || entry_li.contains_key(&nvme.path) {
        continue;
      }
      if entry_li.len() >= RAW_DEV_CACHE_CAP {
        return Err(Error::Invalid(format!(
          "raw device cache capacity ({RAW_DEV_CACHE_CAP}) exceeded at `{}`",
          nvme.path.display()
        )));
      }
      let is_raw = probe_raw_dev_sync(&nvme.path).map_err(Error::Invalid)?;
      entry_li.insert(nvme.path.clone(), Ok(is_raw));
    }
    Ok(Self {
      entry_li,
      overflowed: false,
    })
  }

  /// Builds an immutable raw-device cache from `nvme_li` using blocking metadata probes.
  ///
  /// Probe errors and cache capacity overflow are recorded so lookups fail closed.
  #[must_use]
  pub fn preload(nvme_li: &[NvmeDeviceCfg]) -> Self {
    if nvme_li.is_empty() {
      return Self::default();
    }
    let mut entry_li = BTreeMap::new();
    let mut overflowed = false;
    for nvme in nvme_li {
      if nvme.path.starts_with("/dev/") || entry_li.contains_key(&nvme.path) {
        continue;
      }
      if entry_li.len() >= RAW_DEV_CACHE_CAP {
        overflowed = true;
        break;
      }
      entry_li.insert(nvme.path.clone(), probe_raw_dev_sync(&nvme.path));
    }
    Self {
      entry_li,
      overflowed,
    }
  }

  /// Checks whether `path` is a `/dev/` node or raw block image, propagating probe or
  /// cache-capacity errors.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Invalid`] if `RAW_DEV_CACHE_CAP` was exceeded or probing `path`
  /// failed with a non-`NotFound` error.
  pub fn try_is_raw_dev_path(&self, path: &Path) -> Result<bool> {
    if path.starts_with("/dev/") {
      return Ok(true);
    }
    if let Some(res) = self.entry_li.get(path) {
      return res.clone().map_err(Error::Invalid);
    }
    if self.overflowed {
      return Err(Error::Invalid(format!(
        "raw device cache capacity ({RAW_DEV_CACHE_CAP}) exceeded before `{}`",
        path.display()
      )));
    }
    if hio::try_current_driver().is_some() {
      return Ok(false);
    }
    probe_raw_dev_sync(path).map_err(Error::Invalid)
  }

  /// Returns whether `path` is a `/dev/` node or preloaded raw block image without issuing
  /// blocking `std::fs::metadata` inside an active `hio` event loop.
  ///
  /// Probe errors and cache-capacity overflows fail closed (`true`).
  #[must_use]
  pub fn is_raw_dev_path(&self, path: &Path) -> bool {
    self.try_is_raw_dev_path(path).unwrap_or(true)
  }
}

fn probe_raw_dev_sync(path: &Path) -> CoreResult<bool, String> {
  if path.starts_with("/dev/") {
    return Ok(true);
  }
  match fs::metadata(path) {
    Ok(meta) => Ok(!meta.is_dir()),
    Err(err) if err.kind() == ErrorKind::NotFound => match fs::symlink_metadata(path) {
      Ok(_) => Err(format!(
        "raw device path `{}` is a dangling symlink",
        path.display()
      )),
      Err(sym_err) if sym_err.kind() == ErrorKind::NotFound => Ok(false),
      Err(sym_err) => Err(format!(
        "failed to inspect raw device path `{}`: {sym_err}",
        path.display()
      )),
    },
    Err(err) => Err(format!(
      "failed to inspect raw device path `{}`: {err}",
      path.display()
    )),
  }
}

/// Physical NVMe device capacity specification used for per-device I/O budget sharing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NvmeDeviceCfg {
  /// Mount or device path hosted on this physical NVMe namespace.
  pub path: PathBuf,
  /// Weighted in-flight cost shared across all cores pinning onto this device.
  pub io_budget_cost: u64,
  /// Reed-Solomon data shard count (`K`) for pools formed across local devices.
  pub ec_k: u8,
  /// Reed-Solomon parity shard count (`M`) for pools formed across local devices.
  pub ec_m: u8,
}

impl Default for NvmeDeviceCfg {
  fn default() -> Self {
    Self {
      path: PathBuf::new(),
      io_budget_cost: DEFAULT_NVME_IO_BUDGET_COST,
      ec_k: 1,
      ec_m: 0,
    }
  }
}

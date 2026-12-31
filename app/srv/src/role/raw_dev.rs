//! Raw block device configuration and boot-thread path probe cache.

use std::{
  collections::BTreeMap,
  fs,
  path::{Path, PathBuf},
};

/// Default per-device NVMe weighted in-flight I/O cost shared across cores on one disk.
pub const DEFAULT_NVME_IO_BUDGET_COST: u64 = 4096;

const RAW_DEV_CACHE_CAP: usize = 256;

/// Preloaded immutable raw-device path probe cache populated on the boot thread.
#[derive(Debug, Clone, Default)]
pub struct RawDevCache {
  entry_li: BTreeMap<PathBuf, bool>,
}

impl RawDevCache {
  /// Builds an immutable raw-device cache from `nvme_li` using blocking metadata probes.
  #[must_use]
  pub fn preload(nvme_li: &[NvmeDeviceCfg]) -> Self {
    if nvme_li.is_empty() {
      return Self::default();
    }
    let mut entry_li = BTreeMap::new();
    for nvme in nvme_li {
      if nvme.path.starts_with("/dev/") || entry_li.contains_key(&nvme.path) {
        continue;
      }
      if entry_li.len() >= RAW_DEV_CACHE_CAP {
        break;
      }
      entry_li.insert(nvme.path.clone(), probe_raw_dev_sync(&nvme.path));
    }
    Self { entry_li }
  }

  /// Returns whether `path` is a `/dev/` node or preloaded raw block image without issuing
  /// blocking `std::fs::metadata` inside an active `hio` event loop.
  #[must_use]
  pub fn is_raw_dev_path(&self, path: &Path) -> bool {
    if path.starts_with("/dev/") {
      return true;
    }
    if let Some(&val) = self.entry_li.get(path) {
      return val;
    }
    if hio::try_current_driver().is_some() {
      return false;
    }
    probe_raw_dev_sync(path)
  }
}

fn probe_raw_dev_sync(path: &Path) -> bool {
  path.starts_with("/dev/") || fs::metadata(path).is_ok_and(|meta| !meta.is_dir())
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

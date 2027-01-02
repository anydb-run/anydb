//! Per-core asynchronous local block object store backed by `hio::fs`.
//!
//! Each object is stored with payload at offset 0, 4 KiB-aligned tail metadata,
//! and a per-block CRC32 table (default 64 KiB blocks). A persistent multi-level
//! `prefix_block` + `eliasfano` catalog indexed with `icode` columnar values and
//! a unified CRC32-framed WAL powers O(log N + K) paginated listings without
//! directory enumeration.

mod catalog;
mod catalog_ops;
mod catalog_sync;
mod cfg;
mod format;
mod nocow;
mod read;
pub mod seal;
mod seg_io;
pub mod seg_pin;
mod seg_reclaim;
pub mod seg_scan;
mod store;
mod stream;
mod stream_write;
pub mod vol;
mod vol_bind;

use std::{io::Error as IoError, rc::Rc};

pub use anydb_obj_disk_proto as seg_proto;
pub use anydb_spi_obj::DirectBypassReason;
use anydb_spi_obj::{ObjErr, ObjResult, VolErr, VolResult};
pub use catalog::{
  CATALOG_DIR, CATALOG_IDX_FILE, CATALOG_IDX_TMP_FILE, CATALOG_LOCK_FILE, CATALOG_WAL_FILE,
  CatalogCheckpointStats, CatalogCursor, CatalogEntry, CatalogIndex, CatalogPageCacheStats,
  CatalogScanStats, CheckpointMeta, STANDALONE_VOL_ID, prefix_upper_bound,
};
#[cfg(feature = "test-support")]
pub use catalog::{WitnessFile, WitnessFs, WitnessIoFuture, swap_witness_fs};
use hio_exec::try_current_driver as try_exec_driver;
use hio_fs::File;
use hio_trait::{IoError as HioIoError, IoResult};
/// Returns `(page_cache_stats, (resident_blocks, max_blocks))` for the current core.
pub fn catalog_cache_stats() -> (CatalogPageCacheStats, (usize, usize)) {
  (
    catalog::core_page_cache_stats(),
    catalog::core_block_cache_usage(),
  )
}
pub use catalog_sync::SegIndexCheck;
pub use cfg::{
  DEFAULT_RAW_DEV_DIR, DiskCfg, MAX_RAW_DRIVE_PROBE, SyncPolicy, probe_raw_drive_li,
  probe_raw_drive_li_in, probe_raw_or_dir,
};
pub use format::{DEFAULT_BLOCK_BYTE, OBJ_VERSION, SECTOR_ALIGN};
pub use seg_pin::{SegPinGuard, SegPinTable};
pub use seg_reclaim::{ReclaimBudget, ReclaimStats};
pub use store::DiskObjStore;
pub use stream::{DirectTransferPlan, StreamReadStats};
pub use vol::{DirCacheMode, PinnedSegFile};
pub use vol_bind::{
  InspectedVolKeys, OfflineRepairReport, OfflineVolumeRepair, PreparedRawVolumes,
  repair_raw_offline,
};

#[cfg(target_os = "linux")]
pub(crate) type PlatDriver = hio_linux::LinuxDriver;
#[cfg(target_os = "macos")]
pub(crate) type PlatDriver = hio_mac::MacDriver;
#[cfg(target_os = "windows")]
pub(crate) type PlatDriver = hio_win::WinDriver;

pub(crate) type HioFile = File<PlatDriver>;

#[inline]
pub(crate) fn try_current_driver() -> Option<Rc<PlatDriver>> {
  try_exec_driver::<PlatDriver>()
}

#[inline]
pub(crate) fn current_driver_obj() -> ObjResult<Rc<PlatDriver>> {
  try_current_driver()
    .ok_or_else(|| ObjErr::Backend("anydb_obj_disk called outside a hio runtime".into()))
}

#[inline]
pub(crate) fn current_driver_vol() -> VolResult<Rc<PlatDriver>> {
  try_current_driver().ok_or_else(|| {
    VolErr::Io(Box::new(IoError::other(
      "anydb_obj_disk called outside a hio runtime",
    )))
  })
}

#[inline]
pub(crate) fn current_driver_io() -> IoResult<Rc<PlatDriver>> {
  try_current_driver().ok_or_else(|| {
    HioIoError::from(IoError::other(
      "anydb_obj_disk called outside a hio runtime",
    ))
  })
}

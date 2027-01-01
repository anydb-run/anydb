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
pub mod seg_proto;
mod seg_reclaim;
pub mod seg_scan;
mod store;
mod stream;
mod stream_write;
pub mod vol;
mod vol_bind;

pub use anydb_spi_obj::DirectBypassReason;
pub use catalog::{
  CATALOG_DIR, CATALOG_IDX_FILE, CATALOG_IDX_TMP_FILE, CATALOG_LOCK_FILE, CATALOG_WAL_FILE,
  CatalogCheckpointStats, CatalogCursor, CatalogEntry, CatalogIndex, CatalogScanStats,
  CheckpointMeta, STANDALONE_VOL_ID, prefix_upper_bound,
};
#[doc(hidden)]
pub use catalog::CatalogPageCacheStats;
#[doc(hidden)]
pub fn catalog_cache_stats() -> (CatalogPageCacheStats, (usize, usize)) {
  (
    catalog::core_page_cache_stats(),
    catalog::core_block_cache_usage(),
  )
}
#[doc(hidden)]
pub use catalog::{WitnessFile, WitnessFs, WitnessIoFuture, swap_witness_fs};
#[doc(hidden)]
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

pub(crate) type HioFile = hio_fs::File<hio::PlatDriver>;

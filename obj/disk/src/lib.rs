//! Per-core asynchronous local block object store backed by `hio::fs`.
//!
//! Each object is stored with payload at offset 0, 4 KiB-aligned tail metadata,
//! and a per-block CRC32 table (default 64 KiB blocks). A persistent multi-level
//! `prefix_block` + `eliasfano` catalog indexed with `icode` columnar values and
//! a unified CRC32-framed WAL powers O(log N + K) paginated listings without
//! directory enumeration.

mod catalog;
mod cfg;
mod format;
mod store;

pub use catalog::{
  CATALOG_DIR, CATALOG_IDX_FILE, CATALOG_IDX_TMP_FILE, CATALOG_LOCK_FILE, CATALOG_WAL_FILE,
  CatalogCheckpointStats, CatalogCursor, CatalogEntry, CatalogIndex, CatalogScanStats,
  CheckpointMeta, STANDALONE_VOL_ID, prefix_upper_bound,
};
pub use cfg::{DEFAULT_RAW_DEV_PATH, DiskCfg, SyncPolicy, probe_raw_or_dir};
pub use format::{DEFAULT_BLOCK_BYTE, OBJ_FOOTER_LEN, OBJ_MAGIC, OBJ_VERSION, SECTOR_ALIGN};
pub use store::DiskObjStore;

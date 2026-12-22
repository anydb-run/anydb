//! Per-core asynchronous local block object store backed by `hio::fs`.
//!
//! Each object is stored with an explicit versioned header, raw key bytes, a
//! per-block CRC32C table (default 64 KiB blocks) and the payload. Fine-grained
//! `range_read` fetches and verifies only the touched blocks instead of reading
//! whole objects or 4 MiB chunks.

mod format;
mod store;

pub use format::{DEFAULT_BLOCK_BYTE, OBJ_FOOTER_LEN, OBJ_MAGIC, OBJ_VERSION, SECTOR_ALIGN};
pub use store::{DiskCfg, DiskObjStore, SyncPolicy};

//! Per-core `!Send` append-only NVMe [`RegionCache`] and S3-FIFO [`HybridCache`] for `hio`.
//!
//! Built over `hio_fs` (`OpenOpt::direct`, `FixedBufPool`, `IoSched`), `hio_ctrl::SingleFlight`,
//! and `s3fifo::S3Fifo` without cross-thread locking or double OS page caching.

mod format;
mod hybrid;
mod key;
mod policy;
mod region;

pub use format::{
  BATCH_HDR_LEN, BATCH_MAGIC, BATCH_TAIL_LEN, BATCH_TAIL_MAGIC, BATCH_VER, ENTRY_FLAG_DATA,
  ENTRY_FLAG_TOMBSTONE, ENTRY_HDR_LEN, ENTRY_MAGIC, ENTRY_VER, REGION_FLAG_HAS_IDENTITY,
  REGION_FLAG_PACK_POOL, REGION_HDR_LEN, REGION_MAGIC, REGION_VER, TAIL_INDEX_HDR_LEN,
  TAIL_INDEX_MAGIC, TAIL_INDEX_REC_LEN, TAIL_INDEX_VER,
};
pub use hybrid::{
  CacheBytes, CacheStats, HybridCache, HybridCfg, HybridLoadErr, PutOutcome, SinkClock,
};
pub use key::{BLOCK_KEY_LEN, BlockKey, BlockKind};
pub use policy::{
  AdmissionPicker, AlwaysAdmit, CacheHint, RejectAllAdmit, Throttle, TinyLfuAdmit, WritePolicy,
};
pub use region::{
  DatasetIdentity, DiskCacheErr, DiskCacheResult, RecoverMode, RegionCache, RegionCfg,
  SMALL_PACK_MAX_BYTES,
};

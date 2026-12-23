//! Storage-agnostic `!Send` KV, transaction, CDC, and usage contracts.
//!
//! All asynchronous traits use `!Send` RPITIT static dispatch without `Arc`,
//! `Mutex`, `RwLock`, or `dyn` trait objects, and leak zero TiKV, PD, or
//! Protobuf types.

mod error;
mod store;
mod types;

pub use anydb_spi_type::DeadlineMs;
pub use error::{KvErr, KvResult, kv_err_sqlstate};
pub use store::{CdcSource, KvStore, KvTxn, UsageSink};
pub use types::{
  CdcCursor, CdcEvent, CdcOp, CdcPage, CommitMode, CommitRes, KeyRange, KeyVersion, KvBatch,
  KvBatchPushErr, KvPair, LockMode, LockWaitPolicy, ScanStatus, ScanStop, ShardFence, TenantUsage,
  VersionedVal, WriteCond, WriteItem, WriteOp,
};

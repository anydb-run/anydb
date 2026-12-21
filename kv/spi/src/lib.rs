//! Storage-agnostic `!Send` KV, transaction, CDC, and usage contracts.
//!
//! All asynchronous traits use `!Send` RPITIT static dispatch without `Arc`,
//! `Mutex`, `RwLock`, or `dyn` trait objects, and leak zero TiKV, PD, or
//! Protobuf types.

mod error;
mod store;
mod ts;
mod types;

pub use error::{KvErr, KvResult};
pub use store::{CdcSource, KvStore, KvTxn, UsageSink};
pub use ts::HlcTs;
pub use types::{
  CdcEvent, CdcOp, CommitMode, CommitRes, KeyRange, KvPair, TenantUsage, WriteCond, WriteItem,
  WriteOp,
};

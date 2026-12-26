//! Storage-agnostic `!Send` KV, transaction, CDC, and usage contracts.
//!
//! All asynchronous traits use `!Send` RPITIT static dispatch without `Arc`,
//! `Mutex`, `RwLock`, or `dyn` trait objects, and leak zero TiKV, PD, or
//! Protobuf types.

mod error;
mod store;
mod types;

pub use error::{KvErr, KvResult, kv_err_sqlstate};
pub use store::{CdcSource, KvStore, KvTxn};
pub use types::{
  CdcCursor, CdcEvent, CdcOp, CdcPage, CommitRes, KeyRange, KeyVersion, KvBatch, KvBatchPushErr,
  KvPair, LockMode, LockWaitPolicy, ScanStatus, ScanStop, ShardFence, VersionedVal, WriteCond,
  WriteItem, WriteOp,
};

impl WriteCond {
  /// Merges two write preconditions for the same key within one transaction.
  pub fn merge(self, next: Self) -> KvResult<Self> {
    match (self, next) {
      (Self::None, cond) | (cond, Self::None) => Ok(cond),
      (a, b) if a == b => Ok(a),
      _ => Err(KvErr::Conflict),
    }
  }
}

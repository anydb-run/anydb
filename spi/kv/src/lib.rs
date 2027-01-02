//! Storage-agnostic `!Send` KV, transaction, CDC, and usage contracts.
//!
//! All asynchronous traits use `!Send` RPITIT static dispatch without `Arc`,
//! `Mutex`, `RwLock`, or `dyn` trait objects, and leak zero backend engine or
//! wire-protocol types.

mod deadline;
mod error;
mod fence;
mod gc_lease;
mod store;
mod types;

pub use deadline::{
  check_deadline_at_ns, check_deadline_ms, deadline_ms_to_ns, deadline_ms_to_ns_at,
  try_check_deadline_ms, try_deadline_ms_to_ns,
};
pub use error::{KvErr, KvResult, kv_err_sqlstate};
pub use fence::{FenceSet, push_unique_fence};
pub use gc_lease::{
  GC_LEASE_TAG_BARRIER, GC_LEASE_TAG_LEASE, GC_LEASE_TAG_NODE_GENERATION,
  GC_LEASE_TAG_SSI_SAFE_POINT, GC_LEASE_TAG_WATERMARK, GcLeaseFloorState, SYS_GC_LEASE_END,
  SYS_GC_LEASE_PREFIX, SYS_GC_LEASE_TABLE_ID, scan_gc_lease_floor, scan_gc_lease_floor_state,
};
pub use store::{CdcSource, KvStore, KvTxn};
pub use types::{
  CdcCursor, CdcEvent, CdcOldEvent, CdcOldPage, CdcOldValue, CdcOp, CdcPage, CommitRes, KeyRange,
  KeyVersion, KvBatch, KvBatchPushErr, KvPair, LockMode, LockWaitPolicy, ScanStatus, ScanStop,
  ShardFence, VersionedVal, WriteCond, WriteItem, WriteOp, prev_cdc_read_ts,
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

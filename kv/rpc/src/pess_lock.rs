//! Re-exports the shared pessimistic lock manager from `anydb_kv_txn` for `ShardKvStore`.

#[cfg(feature = "test-support")]
pub(crate) use anydb_kv_txn::PessLockClock;
pub(crate) use anydb_kv_txn::{
  PessAcquireCtx, PessLockMgr, PessTryAcquire, PessWaitCtx, PessWaiterGuard,
};

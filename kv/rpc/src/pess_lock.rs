//! Re-exports the shared pessimistic lock manager from `anydb_kv_txn` for `ShardKvStore`.

pub(crate) use anydb_kv_txn::{
  PessAcquireCtx, PessLockClock, PessLockMgr, PessTryAcquire, PessWaitCtx, PessWaiterGuard,
};

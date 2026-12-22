//! Deterministic in-memory `!Send` simulator implementing `anydb_kv_spi`.
//!
//! Multiple [`ScopedMemKvStore`] instances with distinct keyspace prefixes can
//! share one [`MockKvCluster`], exercising multi-org keyspace isolation, MVCC
//! snapshot reads, pessimistic locks, CDC polling, and usage reporting
//! in-process without external storage services.

pub mod spi;

pub use spi::{
  MAX_KEY_LEN, MemKvStore, MemKvTxn, MockKvCluster, ScopedMemKvStore, ScopedMemKvTxn,
};

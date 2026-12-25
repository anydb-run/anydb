//! Deterministic in-memory `!Send` simulator implementing `anydb_spi_kv`.
//!
//! Multiple [`ScopedMemKvStore`] instances with distinct keyspace prefixes can
//! share one [`MockKvCluster`], exercising multi-org keyspace isolation, MVCC
//! snapshot reads, pessimistic locks, CDC polling, and usage reporting
//! in-process without external storage services.

#![forbid(unsafe_code)]

pub mod clock;
pub mod conformance;
pub mod spi;

pub use clock::MockWallClock;
pub use spi::{MAX_KEY_LEN, MemKvStore, MemKvTxn, MockKvCluster, ScopedMemKvStore, ScopedMemKvTxn};

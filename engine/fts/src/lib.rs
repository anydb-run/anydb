//! Stateless, protocol-agnostic sharded GIN engine on TiKV-compatible keys.
//!
//! `anydb_fts` owns one subsystem only: the inverted posting index shared by
//! PostgreSQL, MariaDB, Oracle and Valkey `FT.*`. Versioned document rows carry
//! the handle and inlined length, versioned vector rows back exact rechecks,
//! generation-tagged delta rows hold the online writes, and a background pass
//! folds them into fixed `2^16`-document `roaring` shards.
//!
//! The engine keeps no in-memory index state. Document numbers come from the
//! cluster-wide `anydb_autoid` sequence, [`GinStore`] is an asynchronous
//! `!Send` RPITIT that binds directly to a [`anydb_store::SqlTxn`], and
//! [`gin::TiKvGinStore`] adapts one transaction to the posting-list keyspace.
//! Any number of stateless compute nodes can therefore index and query the
//! same physical index without coordination beyond TiKV and `SYS_AUTOID`.
//!
//! PostgreSQL-only row security and wire `LISTEN`/`NOTIFY` do not belong here;
//! they live in `anydb_pg_binder` and `anydb_pg_server` respectively.

pub mod codec;
mod doc_set;
mod key;
mod store;

pub mod error;
pub mod gin;

/// One owned key/value pair of a store scan.
pub type KvPair = (Vec<u8>, Vec<u8>);

pub use error::{Error, Result};
pub use gin::{
  CHUNK_BITS, CHUNK_DOC_CNT, CHUNK_MASK, CompactReport, DELTA_COMPACT_CNT, DocSet, GinConfig,
  GinDocAlloc, GinDocKey, GinKeySpace, GinStore, GinWriteKey, SCAN_PAGE, ScanSpan, ShardedGin,
  TiKvGinStore,
};

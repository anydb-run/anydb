//! Tier-2 full-text search, row-level security and cluster `LISTEN`/`NOTIFY`.
//!
//! The crate has three independent subsystems:
//!
//! - [`fts`] parses `tsvector`/`tsquery`, tokenizes documents and ranks matches.
//!   [`gin`] stores its posting lists as append-shaped delta keys that a
//!   background pass folds into fixed `2^16`-document `roaring` shards. A shard
//!   stays a few KiB, well below the TiKV 1.5 MiB Raft entry limit, and two
//!   writers indexing different rows never contend on the same compressed key.
//! - [`rls`] combines `PERMISSIVE` and `RESTRICT` policies, enforces `WITH CHECK`
//!   with SQLSTATE `42501`, and builds a `LEAKPROOF` security barrier that keeps
//!   unsafe user predicates above the policy filters. Mode A `_scope_id`
//!   isolation stays below `BYPASSRLS`, so a superuser never crosses tenants.
//! - [`notify`] stages `NOTIFY` in a savepoint-aware transaction overlay, writes
//!   the surviving events atomically to `SYS_NOTIFY_LOG`, garbage-collects old
//!   time buckets, and fans committed events to worker reactors through
//!   `hio_mesh::WakeMatrix`. Session queues release `'A'` frames only at a
//!   `ReadyForQuery('I')` boundary.
//!
//! Everything is single-core state: owners use `&mut`/`Cell` and hand work to
//! another reactor through the mesh, never through shared maps or locks.

pub mod error;
pub mod fts;
pub mod gin;
pub mod notify;
pub mod rls;

/// One owned key/value pair of a store scan.
pub type KvPair = (Vec<u8>, Vec<u8>);

pub use error::{Error, Result};

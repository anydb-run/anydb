//! Reserved system tables and their comparable key layout.
//!
//! Every catalog row follows `b't' || encode_i64(sys_table_id) || b"_r"` so
//! TiKV Row v2, transactions and CDC see the catalog as ordinary tables.
//! Identifiers inside a row are fixed-width big-endian, which keeps point
//! lookups and prefix scans byte-comparable. Every builder reserves its exact
//! tail length, so a key is allocated once.
//!
//! The builders are grouped by purpose: [`meta`] owns the metadata directory the
//! CDC stream observes, and [`coord`] owns coordination leases, accounting and
//! replication bookkeeping. This module holds the reserved table identifiers and
//! the byte primitives both groups share.

mod coord;
mod meta;

use anydb_base::{KeyBound, KeyRange};
use anydb_tuple::{ID_LEN, PREFIX_LEN, TABLE_PREFIX, decode_i64, encode_i64, push_record_prefix};
pub use coord::*;
pub use meta::*;

/// `pg_database` metadata table.
pub const SYS_META_DB: i64 = 1;
/// `pg_namespace` metadata table.
pub const SYS_META_SCHEMA: i64 = 2;
/// Object metadata table (`pg_class`, `pg_attribute`, index and constraint rows).
pub const SYS_META_OBJ: i64 = 3;
/// Reverse `(tenant, database, oid) -> object key` table.
pub const SYS_META_OID: i64 = 4;
/// Views, materialized views and their query descriptors.
pub const SYS_META_VIEW: i64 = 24;
/// Sequences and their durable allocation watermarks.
pub const SYS_META_SEQ: i64 = 25;
/// User-defined enum and composite types.
pub const SYS_META_ENUM: i64 = 26;
/// Row-level security policies.
pub const SYS_META_POLICY: i64 = 27;
/// User triggers.
pub const SYS_META_TRIGGER: i64 = 28;
/// Logical replication publications.
pub const SYS_META_PUB: i64 = 29;
/// Logical replication subscriptions.
pub const SYS_META_SUB: i64 = 30;
/// Installed extensions and their persisted options.
pub const SYS_META_EXT: i64 = 31;
/// Per-`(table, scope)` distributed SSI epoch rows.
///
/// The table sits above the CDC metadata window because every serializable
/// predicate write touches it.
pub const SYS_SSI_EPOCH: i64 = 72;
/// Sharded DDL job queue.
pub const SYS_DDL_JOB: i64 = 74;
/// Published cold-tier segment manifest.
pub const SYS_COLD_MANIFEST: i64 = 75;
/// Durable `LISTEN`/`NOTIFY` log.
pub const SYS_NOTIFY_LOG: i64 = 76;
/// Outbound logical replication slot catalogue.
///
/// Slots are rewritten by every `StandbyStatusUpdate`, so they must stay outside
/// the CDC metadata window instead of clearing every worker cache.
pub const SYS_REPL_SLOT: i64 = 78;
/// Exported replication snapshot bookkeeping.
pub const SYS_REPL_SNAPSHOT: i64 = 79;
/// Independent materialized-view refresh lease.
pub const SYS_IVM_LEASE: i64 = 77;
/// Tenant-scoped PG role metadata, name index and membership.
pub const SYS_META_ROLE: i64 = 14;
/// Per-database monotonic schema version fence.
pub const SYS_SCHEMA_VER: i64 = 64;
/// Per-database incremental schema diff journal.
pub const SYS_SCHEMA_DIFF: i64 = 65;
/// Cluster-wide compute node lease and activity watermark.
pub const SYS_NODE_LEASE: i64 = 66;
/// Cross-node online DDL scheduler lease.
pub const SYS_DDL_LEASE: i64 = 67;
/// Cross-node advisory lock leases.
pub const SYS_ADVISORY_LOCK: i64 = 68;
/// Inbound replication subscription leases.
pub const SYS_SUB_LEASE: i64 = 69;
/// Cross-node query cancel signals.
pub const SYS_CANCEL_SIGNAL: i64 = 70;
/// Per-keyspace GC coordinator lease table.
pub const SYS_GC_LEASE: i64 = 73;

/// Per-node current billing counters.
pub const SYS_USAGE_CURRENT: i64 = 128;
/// Per-node hourly billing buckets.
pub const SYS_USAGE_BUCKET: i64 = 129;
/// Per-node usage compaction lease.
pub const SYS_USAGE_LEASE: i64 = 131;
/// Background table and column statistics.
pub const SYS_STATS: i64 = 132;
/// Per-`(tenant, database, sequence)` auto-increment watermarks.
pub const SYS_AUTOID: i64 = 133;
/// Durable deferred range-destruction tasks.
pub const SYS_GC_TASK: i64 = 134;

/// First physical table id available to a user table.
pub const FIRST_USER_PHYS_TABLE_ID: i64 = 1024;
/// Exclusive end of the reserved system table range.
pub const SYSTEM_TABLE_END: i64 = 1024;
/// Exclusive end of the CDC-observed metadata range.
///
/// The window covers `SYS_META_DB..=SYS_SCHEMA_DIFF`, so the per-database version
/// fence and its incremental diff journal reach every core while the
/// coordination tables, including `SYS_NODE_LEASE = 66`, stay out. Usage
/// counters, statistics, leases and replication bookkeeping are system tables,
/// but they are not metadata: the CDC metadata stream must not ship a counter,
/// lease or slot update to every core.
pub const META_STREAM_END: i64 = 66;
/// Exclusive end of the contiguous object-level catalog tables.
pub const META_OBJECT_TABLE_END: i64 = SYS_META_EXT + 1;

/// Last OID reserved for builtin bootstrap objects.
pub const DATABASE_LAST_SYSTEM_OID: u32 = 16_383;
/// First OID handed to a user object inside one database.
pub const FIRST_USER_OID: u32 = 16_384;

/// Marker byte of one tenant row inside `SYS_META_DB`.
const TENANT_ROW_TAG: u8 = b'T';
/// Marker byte of one database row inside `SYS_META_DB`.
const DB_ROW_TAG: u8 = b'D';
/// Marker byte of one `SYS_GC_LEASE` row.
const GC_LEASE_ROW_TAG: u8 = b'l';
/// Marker byte of one `SYS_DDL_LEASE` shard row.
const DDL_SHARD_LEASE_TAG: u8 = b'l';
/// Marker byte of one `SYS_META_ROLE` primary row.
pub const ROLE_ROW_TAG: u8 = b'r';
/// Marker byte of one `SYS_META_ROLE` name-index row.
pub const ROLE_NAME_TAG: u8 = b'n';
/// Marker byte of one `SYS_META_ROLE` membership row.
pub const ROLE_MEMBER_TAG: u8 = b'm';

/// Builds `b't' || encode_i64(table_id)` with no record marker.
///
/// The nine-byte bound is the exact half-open boundary of one physical table:
/// it covers both the `_r` row space and the `_i` index space.
#[inline]
pub fn table_boundary(table_id: i64) -> Vec<u8> {
  let mut out = Vec::with_capacity(1 + ID_LEN);
  out.push(TABLE_PREFIX);
  out.extend_from_slice(&encode_i64(table_id));
  out
}

/// Builds `b't' || encode_i64(table_id) || b"_r"`.
pub(super) fn table_prefix(table_id: i64) -> Vec<u8> {
  table_prefix_with(table_id, 0)
}

/// Builds the table record prefix with room for `tail_len` trailing bytes, so
/// a key builder never reallocates.
#[inline]
pub fn table_prefix_with(table_id: i64, tail_len: usize) -> Vec<u8> {
  let mut out = Vec::with_capacity(PREFIX_LEN + tail_len);
  push_record_prefix(&mut out, table_id);
  out
}

/// Half-open range covering every row and index entry of one physical table.
///
/// The upper bound advances to the next table id. The last `i64` table has no
/// successor, so its range stays open instead of wrapping into user space.
pub fn table_range(table_id: i64) -> KeyRange {
  let end = match table_id.checked_add(1) {
    Some(next) => KeyBound::Excluded(table_boundary(next)),
    None => KeyBound::Unbounded,
  };
  KeyRange::with_bound(KeyBound::Included(table_boundary(table_id)), end)
}

/// Appends one `u64` in big-endian order.
#[inline]
pub(super) fn push_u64(out: &mut Vec<u8>, value: u64) {
  out.extend_from_slice(&value.to_be_bytes());
}

/// Appends one `u32` in big-endian order.
#[inline]
pub(super) fn push_u32(out: &mut Vec<u8>, value: u32) {
  out.extend_from_slice(&value.to_be_bytes());
}

/// Strips `b't' || encode_i64(table_id) || b"_r"` without allocating.
#[inline]
pub(super) fn strip_table_prefix(key: &[u8], table_id: i64) -> Option<&[u8]> {
  if key.len() < PREFIX_LEN || key[0] != TABLE_PREFIX || &key[1 + ID_LEN..PREFIX_LEN] != b"_r" {
    return None;
  }
  let encoded = decode_i64(&key[1..1 + ID_LEN]).ok()?;
  (encoded == table_id).then_some(&key[PREFIX_LEN..])
}

/// Reads one big-endian `u64`.
pub(super) fn read_u64(raw: &[u8]) -> Option<u64> {
  let buf: [u8; 8] = raw.try_into().ok()?;
  Some(u64::from_be_bytes(buf))
}

/// Physical table id encoded at the start of `key`.
pub fn table_id_of(key: &[u8]) -> Option<i64> {
  let raw = key.strip_prefix(&[TABLE_PREFIX])?;
  decode_i64(raw).ok()
}

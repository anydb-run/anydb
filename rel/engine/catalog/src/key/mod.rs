//! Reserved system tables and their comparable key layout.
//!
//! Every catalog row follows `b't' || u64_be(table_id) || b'r'` so
//! Row v2, transactions and CDC see the catalog as ordinary tables.
//! Identifiers inside a row are fixed-width big-endian, which keeps point
//! lookups and prefix scans byte-comparable. Every builder reserves its exact
//! tail length, so a key is allocated once.
//!
//! The builders are grouped by purpose: [`meta`] owns the metadata directory the
//! CDC stream observes, and [`coord`] owns coordination leases, allocations and
//! replication bookkeeping. This module holds the reserved table identifiers and
//! the byte primitives both groups share.

mod coord;
mod meta;

use core::str;

use anydb_base::{KeyBound, KeyRange};
use anydb_tuple::{
  ID_LEN, PREFIX_LEN, ROW_TAG, TABLE_PREFIX, push_record_prefix,
  table_boundary as tuple_table_boundary, table_end,
};
pub use coord::*;
pub use meta::*;

/// `pg_database` metadata table.
pub const SYS_META_DB: i64 = 1;
/// `pg_namespace` metadata table.
pub const SYS_META_SCHEMA: i64 = 2;
/// Object metadata table (`pg_class`, `pg_attribute`, index and constraint rows).
pub const SYS_META_OBJ: i64 = 3;
/// Reverse `(org, database, oid) -> object key` table.
pub const SYS_META_OID: i64 = 4;
/// Forward `(org, database, schema, kind, normalized_name) -> object id` directory table.
pub const SYS_META_NAME: i64 = 5;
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
/// Per-database monotonic schema version fence plus the cluster epoch row.
///
/// Every database keeps a row of its own, and the whole cluster shares one
/// additional row that carries the single global epoch sequence.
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
/// Compact `SYS_GC_LEASE` identifier handed to the GC coordinator.
pub const SYS_GC_LEASE_TABLE: u16 = SYS_GC_LEASE as u16;
const _: [(); 1] = [(); (SYS_GC_LEASE > 0 && SYS_GC_LEASE <= u16::MAX as i64) as usize];

/// Background table and column statistics.
pub const SYS_STATS: i64 = 132;
/// Per-`(org, database, sequence)` auto-increment watermarks.
pub const SYS_AUTOID: i64 = 133;
/// Durable deferred range-destruction tasks.
pub const SYS_GC_TASK: i64 = 134;
/// Replayable HNSW graph mutations staged with their base-table transaction.
pub const SYS_HNSW_INTENT: i64 = 135;

/// First physical table id available to a user table.
pub const FIRST_USER_PHYS_TABLE_ID: i64 = 4096;
/// Exclusive end of the reserved system table range.
pub const SYSTEM_TABLE_END: i64 = 4096;

/// Physical zone of one reserved system table.
///
/// The frozen layout splits `[1, 256)` into four disjoint windows so a drop,
/// a CDC subscription or a GC sweep can address one whole window. The numbers
/// of every reserved table are a one-time disk baseline: never renumber a table
/// after the first row is written, allocate inside its window instead.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum SystemZone {
  /// Low-frequency metadata observed by the catalog CDC stream.
  Meta = 0,
  /// Low-frequency coordination tables subscribed on demand.
  Coordination = 1,
  /// Runtime tables with no CDC subscription.
  Runtime = 2,
  /// Billing tables with no CDC subscription.
  Usage = 3,
}

/// First table id of the [`SystemZone::Meta`] window (inclusive).
pub const ZONE_META_BEGIN: i64 = 1;
/// End of the [`SystemZone::Meta`] window (exclusive).
pub const ZONE_META_END: i64 = 64;
/// First table id of the [`SystemZone::Coordination`] window (inclusive).
pub const ZONE_COORD_BEGIN: i64 = 64;
/// End of the [`SystemZone::Coordination`] window (exclusive).
pub const ZONE_COORD_END: i64 = 96;
/// First table id of the [`SystemZone::Runtime`] window (inclusive).
pub const ZONE_RUNTIME_BEGIN: i64 = 128;
/// End of the [`SystemZone::Runtime`] window (exclusive).
pub const ZONE_RUNTIME_END: i64 = 192;
/// First table id of the [`SystemZone::Usage`] window (inclusive).
pub const ZONE_USAGE_BEGIN: i64 = 192;
/// End of the [`SystemZone::Usage`] window (exclusive).
pub const ZONE_USAGE_END: i64 = 256;

const _: [(); 1] = [(); (ZONE_META_BEGIN < ZONE_META_END) as usize];
const _: [(); 1] = [(); (ZONE_META_END == ZONE_COORD_BEGIN) as usize];
const _: [(); 1] = [(); (ZONE_COORD_BEGIN < ZONE_COORD_END) as usize];
const _: [(); 1] = [(); (ZONE_COORD_END < ZONE_RUNTIME_BEGIN) as usize];
const _: [(); 1] = [(); (ZONE_RUNTIME_BEGIN < ZONE_RUNTIME_END) as usize];
const _: [(); 1] = [(); (ZONE_RUNTIME_END == ZONE_USAGE_BEGIN) as usize];
const _: [(); 1] = [(); (ZONE_USAGE_BEGIN < ZONE_USAGE_END) as usize];
const _: [(); 1] = [(); (ZONE_USAGE_END <= SYSTEM_TABLE_END) as usize];

/// Zone owning `table_id`, or `None` for a gap or a user table.
#[inline]
pub const fn system_zone(table_id: i64) -> Option<SystemZone> {
  if table_id >= ZONE_META_BEGIN && table_id < ZONE_META_END {
    Some(SystemZone::Meta)
  } else if table_id >= ZONE_COORD_BEGIN && table_id < ZONE_COORD_END {
    Some(SystemZone::Coordination)
  } else if table_id >= ZONE_RUNTIME_BEGIN && table_id < ZONE_RUNTIME_END {
    Some(SystemZone::Runtime)
  } else if table_id >= ZONE_USAGE_BEGIN && table_id < ZONE_USAGE_END {
    Some(SystemZone::Usage)
  } else {
    None
  }
}

/// Whether `table_id` belongs exactly to `zone`.
#[inline]
pub const fn in_zone(table_id: i64, zone: SystemZone) -> bool {
  matches!(
    (system_zone(table_id), zone),
    (Some(SystemZone::Meta), SystemZone::Meta)
      | (Some(SystemZone::Coordination), SystemZone::Coordination)
      | (Some(SystemZone::Runtime), SystemZone::Runtime)
      | (Some(SystemZone::Usage), SystemZone::Usage)
  )
}

const _: [(); 1] = [(); (in_zone(SYS_META_DB, SystemZone::Meta)) as usize];
const _: [(); 1] = [(); (in_zone(SYS_META_SCHEMA, SystemZone::Meta)) as usize];
const _: [(); 1] = [(); (in_zone(SYS_META_OBJ, SystemZone::Meta)) as usize];
const _: [(); 1] = [(); (in_zone(SYS_META_OID, SystemZone::Meta)) as usize];
const _: [(); 1] = [(); (in_zone(SYS_META_NAME, SystemZone::Meta)) as usize];
const _: [(); 1] = [(); (in_zone(SYS_META_VIEW, SystemZone::Meta)) as usize];
const _: [(); 1] = [(); (in_zone(SYS_META_SEQ, SystemZone::Meta)) as usize];
const _: [(); 1] = [(); (in_zone(SYS_META_ENUM, SystemZone::Meta)) as usize];
const _: [(); 1] = [(); (in_zone(SYS_META_POLICY, SystemZone::Meta)) as usize];
const _: [(); 1] = [(); (in_zone(SYS_META_TRIGGER, SystemZone::Meta)) as usize];
const _: [(); 1] = [(); (in_zone(SYS_META_PUB, SystemZone::Meta)) as usize];
const _: [(); 1] = [(); (in_zone(SYS_META_SUB, SystemZone::Meta)) as usize];
const _: [(); 1] = [(); (in_zone(SYS_META_EXT, SystemZone::Meta)) as usize];

const _: [(); 1] = [(); (in_zone(SYS_SCHEMA_VER, SystemZone::Coordination)) as usize];
const _: [(); 1] = [(); (in_zone(SYS_SCHEMA_DIFF, SystemZone::Coordination)) as usize];
const _: [(); 1] = [(); (in_zone(SYS_NODE_LEASE, SystemZone::Coordination)) as usize];
const _: [(); 1] = [(); (in_zone(SYS_DDL_LEASE, SystemZone::Coordination)) as usize];
const _: [(); 1] = [(); (in_zone(SYS_ADVISORY_LOCK, SystemZone::Coordination)) as usize];
const _: [(); 1] = [(); (in_zone(SYS_SUB_LEASE, SystemZone::Coordination)) as usize];
const _: [(); 1] = [(); (in_zone(SYS_CANCEL_SIGNAL, SystemZone::Coordination)) as usize];
const _: [(); 1] = [(); (in_zone(SYS_GC_LEASE, SystemZone::Coordination)) as usize];
const _: [(); 1] = [(); (in_zone(SYS_DDL_JOB, SystemZone::Coordination)) as usize];
const _: [(); 1] = [(); (in_zone(SYS_COLD_MANIFEST, SystemZone::Coordination)) as usize];
const _: [(); 1] = [(); (in_zone(SYS_NOTIFY_LOG, SystemZone::Coordination)) as usize];
const _: [(); 1] = [(); (in_zone(SYS_IVM_LEASE, SystemZone::Coordination)) as usize];
const _: [(); 1] = [(); (in_zone(SYS_REPL_SLOT, SystemZone::Coordination)) as usize];
const _: [(); 1] = [(); (in_zone(SYS_REPL_SNAPSHOT, SystemZone::Coordination)) as usize];

const _: [(); 1] = [(); (in_zone(SYS_STATS, SystemZone::Runtime)) as usize];
const _: [(); 1] = [(); (in_zone(SYS_AUTOID, SystemZone::Runtime)) as usize];
const _: [(); 1] = [(); (in_zone(SYS_GC_TASK, SystemZone::Runtime)) as usize];

/// Exclusive end of the CDC-observed metadata range.
///
/// The window covers `SYS_META_DB..=SYS_SCHEMA_DIFF`, so the per-database version
/// fence and its incremental diff journal reach every core while the
/// coordination tables, including `SYS_NODE_LEASE = 66`, stay out. Statistics,
/// leases and replication bookkeeping are system tables, but they are not
/// metadata: the CDC metadata stream must not ship a statistic, lease or slot
/// update to every core.
pub const META_STREAM_END: i64 = SYS_SCHEMA_DIFF + 1;

const _: [(); 1] =
  [(); (META_STREAM_END > ZONE_META_BEGIN && META_STREAM_END <= ZONE_COORD_END) as usize];
/// Exclusive end of the contiguous object-level catalog tables.
pub const META_OBJECT_TABLE_END: i64 = SYS_META_EXT + 1;

/// Last OID reserved for builtin bootstrap objects.
pub const DATABASE_LAST_SYSTEM_OID: u32 = 16_383;
/// First OID handed to a user object inside one database.
pub const FIRST_USER_OID: u32 = 16_384;

/// Marker byte of one database row inside `SYS_META_DB`.
const DB_ROW_TAG: u8 = b'D';
/// Marker byte of one unique database-name index row inside `SYS_META_DB`.
const DB_NAME_TAG: u8 = b'N';
/// Marker byte of one reverse normalized-name row inside `SYS_META_DB`.
const DB_NORM_TAG: u8 = b'M';
/// Marker byte of one permanent database generation fence.
const DB_GENERATION_TAG: u8 = b'G';
/// Marker byte of one `SYS_GC_LEASE` row.
const GC_LEASE_ROW_TAG: u8 = b'l';
/// Marker byte of one `SYS_DDL_LEASE` shard row.
const DDL_SHARD_LEASE_TAG: u8 = b'l';

/// Builds `b't' || u64_be(table_id)` with no record marker.
///
/// The nine-byte bound is the exact half-open boundary of one physical table:
/// it covers both the `b'r'` row space and the `b'i'` index space.
#[inline]
pub fn table_boundary(table_id: i64) -> Vec<u8> {
  tuple_table_boundary(table_id)
}

/// Builds `b't' || u64_be(table_id) || b'r'`.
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
/// successor, so it stops at `Excluded(b"u")` instead of spilling into later
/// key domains.
pub fn table_range(table_id: i64) -> KeyRange {
  KeyRange::with_bound(
    KeyBound::Included(table_boundary(table_id)),
    KeyBound::Excluded(table_end(table_id)),
  )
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

/// Strips `b't' || u64_be(table_id) || b'r'` without allocating.
#[inline]
pub(super) fn strip_table_prefix(key: &[u8], table_id: i64) -> Option<&[u8]> {
  if key.len() < PREFIX_LEN || key[0] != TABLE_PREFIX || key[1 + ID_LEN] != ROW_TAG {
    return None;
  }
  let buf: [u8; ID_LEN] = key[1..1 + ID_LEN].try_into().ok()?;
  let encoded = u64::from_be_bytes(buf) as i64;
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
  let buf: [u8; ID_LEN] = raw.get(..ID_LEN)?.try_into().ok()?;
  Some(u64::from_be_bytes(buf) as i64)
}

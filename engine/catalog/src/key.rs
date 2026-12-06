//! Reserved system tables and their comparable key layout.
//!
//! Every catalog row follows `b't' || encode_i64(sys_table_id) || b"_r"` so
//! TiKV Row v2, transactions and CDC see the catalog as ordinary tables.
//! Identifiers inside a row are fixed-width big-endian, which keeps point
//! lookups and prefix scans byte-comparable. Every builder reserves its exact
//! tail length, so a key is allocated once.

use core::str::from_utf8;

use anydb_base::{KeyBound, KeyRange};
use anydb_tuple::{ID_LEN, PREFIX_LEN, TABLE_PREFIX, decode_i64, encode_i64, push_record_prefix};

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
pub const SYS_REPL_SLOT: i64 = 11;
/// Exported replication snapshot bookkeeping.
pub const SYS_REPL_SNAPSHOT: i64 = 12;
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
/// Usage counters, statistics, coordination leases and the SSI epoch table are
/// system tables, but they are not metadata: the CDC metadata stream must not
/// ship a counter or lease update to every core.
pub const META_STREAM_END: i64 = 64;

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
fn table_prefix(table_id: i64) -> Vec<u8> {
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
fn push_u64(out: &mut Vec<u8>, value: u64) {
  out.extend_from_slice(&value.to_be_bytes());
}

/// Appends one `u32` in big-endian order.
#[inline]
fn push_u32(out: &mut Vec<u8>, value: u32) {
  out.extend_from_slice(&value.to_be_bytes());
}

/// Prefix covering every tenant row in `SYS_META_DB`.
///
/// Tenant rows carry their own marker, so a tenant scan is `O(tenants)` and
/// never touches a database row.
pub fn tenant_prefix() -> Vec<u8> {
  let mut out = table_prefix_with(SYS_META_DB, 1);
  out.push(TENANT_ROW_TAG);
  out
}

/// Key of one tenant row.
pub fn tenant_key(tenant_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_META_DB, 1 + ID_LEN);
  out.push(TENANT_ROW_TAG);
  push_u64(&mut out, tenant_id);
  out
}

/// Key of one database row: `SYS_META_DB('D', tenant, db)`.
///
/// Database id zero is rejected by `Catalog`; the separate row markers make the
/// reserved value unrepresentable instead of silently colliding with a tenant.
pub fn db_key(tenant_id: u64, db_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_META_DB, 1 + ID_LEN * 2);
  out.push(DB_ROW_TAG);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  out
}

/// Prefix covering every database of one tenant.
pub fn db_tenant_prefix(tenant_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_META_DB, 1 + ID_LEN);
  out.push(DB_ROW_TAG);
  push_u64(&mut out, tenant_id);
  out
}

/// Key of one role row: `SYS_META_ROLE(tenant, 'r', role)`.
///
/// The tenant identifier leads every role key, so two tenants can own a role
/// with the same name without sharing a row. The [`ROLE_ROW_TAG`] keeps primary
/// rows disjoint from the variable-width name index, whose total length can
/// otherwise match a primary row.
pub fn role_key(tenant_id: u64, role_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_META_ROLE, ID_LEN * 2 + 1);
  push_u64(&mut out, tenant_id);
  out.push(ROLE_ROW_TAG);
  push_u64(&mut out, role_id);
  out
}

/// Prefix covering every role row of one tenant, including name and membership
/// indexes.
pub fn role_tenant_prefix(tenant_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_META_ROLE, ID_LEN);
  push_u64(&mut out, tenant_id);
  out
}

/// Prefix covering only the primary role rows of one tenant.
pub fn role_row_prefix(tenant_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_META_ROLE, ID_LEN + 1);
  push_u64(&mut out, tenant_id);
  out.push(ROLE_ROW_TAG);
  out
}

/// Key of one role name index row: `SYS_META_ROLE(tenant, 'n', name)`.
pub fn role_name_key(tenant_id: u64, name_utf8: &str) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_META_ROLE, ID_LEN + 1 + name_utf8.len());
  push_u64(&mut out, tenant_id);
  out.push(ROLE_NAME_TAG);
  out.extend_from_slice(name_utf8.as_bytes());
  out
}

/// Prefix covering every role name index row of one tenant.
pub fn role_name_prefix(tenant_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_META_ROLE, ID_LEN + 1);
  push_u64(&mut out, tenant_id);
  out.push(ROLE_NAME_TAG);
  out
}

/// Key of one membership row:
/// `SYS_META_ROLE(tenant, 'm', member_role_id, grant_role_id)`.
pub fn role_member_key(tenant_id: u64, member_role_id: u64, grant_role_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_META_ROLE, ID_LEN * 3 + 1);
  push_u64(&mut out, tenant_id);
  out.push(ROLE_MEMBER_TAG);
  push_u64(&mut out, member_role_id);
  push_u64(&mut out, grant_role_id);
  out
}

/// Prefix covering every role membership row of one tenant.
pub fn role_member_tenant_prefix(tenant_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_META_ROLE, ID_LEN + 1);
  push_u64(&mut out, tenant_id);
  out.push(ROLE_MEMBER_TAG);
  out
}

/// Parses a `SYS_META_ROLE` membership key into `(tenant_id, member_role_id, grant_role_id)`.
pub fn parse_role_member_key(key: &[u8]) -> Option<(u64, u64, u64)> {
  let raw = strip_table_prefix(key, SYS_META_ROLE)?;
  if raw.len() != 3 * ID_LEN + 1 || raw.get(ID_LEN) != Some(&ROLE_MEMBER_TAG) {
    return None;
  }
  Some((
    read_u64(raw.get(..ID_LEN)?)?,
    read_u64(raw.get(ID_LEN + 1..2 * ID_LEN + 1)?)?,
    read_u64(raw.get(2 * ID_LEN + 1..3 * ID_LEN + 1)?)?,
  ))
}

/// Parses a `SYS_META_ROLE` primary key into `(tenant_id, role_id)`.
pub fn parse_role_key(key: &[u8]) -> Option<(u64, u64)> {
  let raw = strip_table_prefix(key, SYS_META_ROLE)?;
  if raw.len() != 2 * ID_LEN + 1 || raw.get(ID_LEN) != Some(&ROLE_ROW_TAG) {
    return None;
  }
  Some((
    read_u64(raw.get(..ID_LEN)?)?,
    read_u64(raw.get(ID_LEN + 1..2 * ID_LEN + 1)?)?,
  ))
}

/// Parses a `SYS_META_ROLE` name index key into `(tenant_id, name)`.
pub fn parse_role_name_key(key: &[u8]) -> Option<(u64, &str)> {
  let raw = strip_table_prefix(key, SYS_META_ROLE)?;
  let tenant = read_u64(raw.get(..8)?)?;
  let rest = raw.get(8..)?;
  let name = rest.strip_prefix(&[ROLE_NAME_TAG])?;
  from_utf8(name).ok().map(|name| (tenant, name))
}

/// Key of one schema row: `SYS_META_SCHEMA(tenant, db, schema)`.
pub fn schema_key(tenant_id: u64, db_id: u64, schema_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_META_SCHEMA, ID_LEN * 3);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  push_u64(&mut out, schema_id);
  out
}

/// Prefix covering every schema of one database.
pub fn schema_db_prefix(tenant_id: u64, db_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_META_SCHEMA, ID_LEN * 2);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  out
}

/// Key of one logical object: `SYS_META_OBJ(tenant, db, schema, table)`.
pub fn obj_key(tenant_id: u64, db_id: u64, schema_id: u64, table_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_META_OBJ, ID_LEN * 4);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  push_u64(&mut out, schema_id);
  push_u64(&mut out, table_id);
  out
}

/// Prefix covering every object of one database.
pub fn obj_db_prefix(tenant_id: u64, db_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_META_OBJ, ID_LEN * 2);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  out
}

/// Prefix covering every object of one schema.
pub fn obj_schema_prefix(tenant_id: u64, db_id: u64, schema_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_META_OBJ, ID_LEN * 3);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  push_u64(&mut out, schema_id);
  out
}

/// Key of one reverse-OID row: `SYS_META_OID(tenant, db, oid)`.
pub fn oid_key(tenant_id: u64, db_id: u64, oid: u32) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_META_OID, ID_LEN * 2 + 4);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  push_u32(&mut out, oid);
  out
}

/// Prefix covering every OID row of one database.
pub fn oid_db_prefix(tenant_id: u64, db_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_META_OID, ID_LEN * 2);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  out
}

/// Value of a reverse-OID row, which is the exact object key.
#[inline]
pub fn oid_value(tenant_id: u64, db_id: u64, schema_id: u64, table_id: u64) -> Vec<u8> {
  obj_key(tenant_id, db_id, schema_id, table_id)
}

/// Key of the monotonic schema version fence of one database.
pub fn schema_ver_key(tenant_id: u64, db_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_SCHEMA_VER, ID_LEN * 2);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  out
}

/// Prefix covering every schema version row.
pub fn schema_ver_prefix() -> Vec<u8> {
  table_prefix(SYS_SCHEMA_VER)
}

/// Key of one incremental schema diff record.
pub fn schema_diff_key(tenant_id: u64, db_id: u64, version: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_SCHEMA_DIFF, ID_LEN * 3);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  push_u64(&mut out, version);
  out
}

/// Prefix covering every schema diff record of one database.
pub fn schema_diff_prefix(tenant_id: u64, db_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_SCHEMA_DIFF, ID_LEN * 2);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  out
}

/// Key of one cluster-wide compute node lease.
pub fn node_lease_key(node_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_NODE_LEASE, ID_LEN);
  push_u64(&mut out, node_id);
  out
}

/// Prefix covering every compute node lease.
pub fn node_lease_prefix() -> Vec<u8> {
  table_prefix(SYS_NODE_LEASE)
}

/// Key of the online DDL scheduler lease of one database.
pub fn ddl_lease_key(tenant_id: u64, db_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_DDL_LEASE, ID_LEN * 2);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  out
}

/// Key of one advisory lock lease.
pub fn advisory_lock_key(tenant_id: u64, db_id: u64, lock_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ADVISORY_LOCK, ID_LEN * 3);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  push_u64(&mut out, lock_id);
  out
}

/// Prefix covering every advisory lock of one database.
pub fn advisory_lock_prefix(tenant_id: u64, db_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ADVISORY_LOCK, ID_LEN * 2);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  out
}

/// Key of one inbound replication subscription lease.
pub fn sub_lease_key(tenant_id: u64, db_id: u64, slot_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_SUB_LEASE, ID_LEN * 3);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  push_u64(&mut out, slot_id);
  out
}

/// Key of one cross-node cancel signal.
pub fn cancel_signal_key(tenant_id: u64, db_id: u64, pid: u32) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_CANCEL_SIGNAL, ID_LEN * 2 + 4);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  push_u32(&mut out, pid);
  out
}

/// Key of one per-keyspace GC coordinator lease.
pub fn gc_lease_key(keyspace_id: u32) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_GC_LEASE, 1 + 4);
  out.push(GC_LEASE_ROW_TAG);
  push_u32(&mut out, keyspace_id);
  out
}

/// Half-open range covering every metadata row the CDC stream observes.
///
/// The window ends after `SYS_SCHEMA_DIFF`, so the per-database version fence
/// and its incremental diff journal reach every core while the coordination
/// tables above them stay out. The bounds are nine-byte table prefixes, so the
/// window covers both the `_r` row space and the `_i` index space.
pub fn meta_stream_range() -> KeyRange {
  KeyRange::with_bound(
    KeyBound::Included(table_boundary(SYS_META_DB)),
    KeyBound::Excluded(table_boundary(SYS_SCHEMA_DIFF + 1)),
  )
}

/// Whether `key` belongs to the CDC-observed metadata range.
pub fn is_meta_key(key: &[u8]) -> bool {
  let Some(table_id) = table_id_of(key) else {
    return false;
  };
  (SYS_META_DB..META_STREAM_END).contains(&table_id)
}

/// Whether `key` belongs to any reserved system table below user tables.
pub fn is_system_key(key: &[u8]) -> bool {
  let Some(table_id) = table_id_of(key) else {
    return false;
  };
  (SYS_META_DB..SYSTEM_TABLE_END).contains(&table_id)
}

/// Physical table id encoded at the start of `key`.
pub fn table_id_of(key: &[u8]) -> Option<i64> {
  let raw = key.strip_prefix(&[TABLE_PREFIX])?;
  decode_i64(raw).ok()
}

/// Key of one node's current billing counters.
pub fn usage_current_key(tenant_id: u64, db_id: u64, node_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_USAGE_CURRENT, ID_LEN * 3);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  push_u64(&mut out, node_id);
  out
}

/// Key of one node's hourly bucket, where `bucket_hour` is Unix epoch hours.
pub fn usage_bucket_key(tenant_id: u64, db_id: u64, bucket_hour: u64, node_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_USAGE_BUCKET, ID_LEN * 4);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  push_u64(&mut out, bucket_hour);
  push_u64(&mut out, node_id);
  out
}

/// Key of one node's usage compaction lease.
pub fn usage_lease_key(tenant_id: u64, db_id: u64, node_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_USAGE_LEASE, ID_LEN * 3);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  push_u64(&mut out, node_id);
  out
}

/// Key of one auto-increment window: `SYS_AUTOID(tenant, db, seq)`.
///
/// The three identifiers are fixed-width big-endian, so a tenant scan and a
/// `(tenant, database)` scan are plain prefix ranges.
pub fn autoid_key(tenant_id: u64, db_id: u64, seq_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_AUTOID, 3 * ID_LEN);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  push_u64(&mut out, seq_id);
  out
}

/// Prefix covering every auto-increment window of one tenant.
pub fn autoid_tenant_prefix(tenant_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_AUTOID, ID_LEN);
  push_u64(&mut out, tenant_id);
  out
}

/// Exclusive end of the auto-increment windows of one tenant.
///
/// The last tenant falls back to the nine-byte prefix of the next reserved
/// table, so the range never touches an adjacent table's index keys.
pub fn autoid_tenant_end(tenant_id: u64) -> Vec<u8> {
  match tenant_id.checked_add(1) {
    Some(next) => autoid_tenant_prefix(next),
    None => table_boundary(SYS_AUTOID + 1),
  }
}

/// Prefix of every replication slot of one database.
pub fn repl_slot_prefix(tenant_id: u64, db_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_REPL_SLOT, ID_LEN * 2);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  out
}

/// Key of one replication slot.
pub fn repl_slot_key(tenant_id: u64, db_id: u64, slot_id: u64) -> Vec<u8> {
  let mut out = repl_slot_prefix(tenant_id, db_id);
  out.reserve(ID_LEN);
  push_u64(&mut out, slot_id);
  out
}

/// Prefix of every exported replication snapshot of one database.
pub fn repl_snapshot_prefix(tenant_id: u64, db_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_REPL_SNAPSHOT, ID_LEN * 2);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  out
}

/// Key of one exported replication snapshot.
pub fn repl_snapshot_key(tenant_id: u64, db_id: u64, snapshot_id: u64) -> Vec<u8> {
  let mut out = repl_snapshot_prefix(tenant_id, db_id);
  out.reserve(ID_LEN);
  push_u64(&mut out, snapshot_id);
  out
}

/// Prefix covering every durable GC task.
pub fn gc_task_prefix() -> Vec<u8> {
  table_prefix(SYS_GC_TASK)
}

/// Prefix covering every durable GC task owned by `tenant_id`.
pub fn gc_task_tenant_prefix(tenant_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_GC_TASK, ID_LEN);
  push_u64(&mut out, tenant_id);
  out
}

/// Key of one durable GC task: `SYS_GC_TASK(tenant_id, task_id)`.
pub fn gc_task_key(tenant_id: u64, task_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_GC_TASK, ID_LEN * 2);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, task_id);
  out
}

/// Key of one object-level metadata row in `table_id`.
///
/// Every object catalog table shares the same four-level identity layout, so a
/// database drop and a schema scan never need a table-specific decoder.
pub fn meta_object_key(
  table_id: i64,
  tenant_id: u64,
  db_id: u64,
  schema_id: u64,
  object_id: u64,
) -> Vec<u8> {
  let mut out = table_prefix_with(table_id, ID_LEN * 4);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  push_u64(&mut out, schema_id);
  push_u64(&mut out, object_id);
  out
}

/// Prefix covering every object-level row of one schema.
pub fn meta_object_prefix(table_id: i64, tenant_id: u64, db_id: u64, schema_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(table_id, ID_LEN * 3);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  push_u64(&mut out, schema_id);
  out
}

/// Parses one object-level metadata key into its four-level identity.
pub fn parse_meta_object_key(table_id: i64, key: &[u8]) -> Option<(u64, u64, u64, u64)> {
  let raw = strip_table_prefix(key, table_id)?;
  if raw.len() != ID_LEN * 4 {
    return None;
  }
  Some((
    read_u64(raw.get(..8)?)?,
    read_u64(raw.get(8..16)?)?,
    read_u64(raw.get(16..24)?)?,
    read_u64(raw.get(24..32)?)?,
  ))
}

/// Key of one view descriptor.
pub fn view_key(tenant_id: u64, db_id: u64, schema_id: u64, view_id: u64) -> Vec<u8> {
  meta_object_key(SYS_META_VIEW, tenant_id, db_id, schema_id, view_id)
}

/// Prefix covering every view of one schema.
pub fn view_prefix(tenant_id: u64, db_id: u64, schema_id: u64) -> Vec<u8> {
  meta_object_prefix(SYS_META_VIEW, tenant_id, db_id, schema_id)
}

/// Key of one sequence descriptor.
pub fn seq_key(tenant_id: u64, db_id: u64, schema_id: u64, seq_id: u64) -> Vec<u8> {
  meta_object_key(SYS_META_SEQ, tenant_id, db_id, schema_id, seq_id)
}

/// Prefix covering every sequence of one schema.
pub fn seq_prefix(tenant_id: u64, db_id: u64, schema_id: u64) -> Vec<u8> {
  meta_object_prefix(SYS_META_SEQ, tenant_id, db_id, schema_id)
}

/// Key of one user-defined type descriptor.
pub fn enum_key(tenant_id: u64, db_id: u64, schema_id: u64, enum_id: u64) -> Vec<u8> {
  meta_object_key(SYS_META_ENUM, tenant_id, db_id, schema_id, enum_id)
}

/// Prefix covering every user-defined type of one schema.
pub fn enum_prefix(tenant_id: u64, db_id: u64, schema_id: u64) -> Vec<u8> {
  meta_object_prefix(SYS_META_ENUM, tenant_id, db_id, schema_id)
}

/// Key of one row-level security policy.
pub fn policy_key(tenant_id: u64, db_id: u64, schema_id: u64, policy_id: u64) -> Vec<u8> {
  meta_object_key(SYS_META_POLICY, tenant_id, db_id, schema_id, policy_id)
}

/// Prefix covering every policy of one schema.
pub fn policy_prefix(tenant_id: u64, db_id: u64, schema_id: u64) -> Vec<u8> {
  meta_object_prefix(SYS_META_POLICY, tenant_id, db_id, schema_id)
}

/// Key of one trigger descriptor.
pub fn trigger_key(tenant_id: u64, db_id: u64, schema_id: u64, trigger_id: u64) -> Vec<u8> {
  meta_object_key(SYS_META_TRIGGER, tenant_id, db_id, schema_id, trigger_id)
}

/// Prefix covering every trigger of one schema.
pub fn trigger_prefix(tenant_id: u64, db_id: u64, schema_id: u64) -> Vec<u8> {
  meta_object_prefix(SYS_META_TRIGGER, tenant_id, db_id, schema_id)
}

/// Key of one logical replication publication.
pub fn pub_key(tenant_id: u64, db_id: u64, schema_id: u64, pub_id: u64) -> Vec<u8> {
  meta_object_key(SYS_META_PUB, tenant_id, db_id, schema_id, pub_id)
}

/// Prefix covering every publication of one schema.
pub fn pub_prefix(tenant_id: u64, db_id: u64, schema_id: u64) -> Vec<u8> {
  meta_object_prefix(SYS_META_PUB, tenant_id, db_id, schema_id)
}

/// Key of one logical replication subscription.
pub fn sub_key(tenant_id: u64, db_id: u64, schema_id: u64, sub_id: u64) -> Vec<u8> {
  meta_object_key(SYS_META_SUB, tenant_id, db_id, schema_id, sub_id)
}

/// Prefix covering every subscription of one schema.
pub fn sub_prefix(tenant_id: u64, db_id: u64, schema_id: u64) -> Vec<u8> {
  meta_object_prefix(SYS_META_SUB, tenant_id, db_id, schema_id)
}

/// Key of one installed extension descriptor.
pub fn ext_key(tenant_id: u64, db_id: u64, schema_id: u64, ext_id: u64) -> Vec<u8> {
  meta_object_key(SYS_META_EXT, tenant_id, db_id, schema_id, ext_id)
}

/// Prefix covering every extension of one schema.
pub fn ext_prefix(tenant_id: u64, db_id: u64, schema_id: u64) -> Vec<u8> {
  meta_object_prefix(SYS_META_EXT, tenant_id, db_id, schema_id)
}

/// Key of one online DDL shard lease: `SYS_DDL_LEASE('l', shard)`.
pub fn ddl_shard_lease_key(shard: u16) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_DDL_LEASE, 1 + 2);
  out.push(DDL_SHARD_LEASE_TAG);
  out.extend_from_slice(&shard.to_be_bytes());
  out
}

/// Parses a `SYS_META_SCHEMA` key into `(tenant, database, schema)`.
pub fn parse_schema_key(key: &[u8]) -> Option<(u64, u64, u64)> {
  let raw = strip_table_prefix(key, SYS_META_SCHEMA)?;
  if raw.len() != ID_LEN * 3 {
    return None;
  }
  Some((
    read_u64(raw.get(..8)?)?,
    read_u64(raw.get(8..16)?)?,
    read_u64(raw.get(16..24)?)?,
  ))
}

/// Strips `b't' || encode_i64(table_id) || b"_r"` without allocating.
#[inline]
fn strip_table_prefix(key: &[u8], table_id: i64) -> Option<&[u8]> {
  if key.len() < PREFIX_LEN || key[0] != TABLE_PREFIX || &key[1 + ID_LEN..PREFIX_LEN] != b"_r" {
    return None;
  }
  let encoded = decode_i64(&key[1..1 + ID_LEN]).ok()?;
  (encoded == table_id).then_some(&key[PREFIX_LEN..])
}

/// Parses a `SYS_META_OBJ` key into its four-level identity.
pub fn parse_obj_key(key: &[u8]) -> Option<(u64, u64, u64, u64)> {
  let raw = strip_table_prefix(key, SYS_META_OBJ)?;
  if raw.len() != 4 * ID_LEN {
    return None;
  }
  Some((
    read_u64(raw.get(..8)?)?,
    read_u64(raw.get(8..16)?)?,
    read_u64(raw.get(16..24)?)?,
    read_u64(raw.get(24..32)?)?,
  ))
}

/// Reads one big-endian `u64`.
fn read_u64(raw: &[u8]) -> Option<u64> {
  let buf: [u8; 8] = raw.try_into().ok()?;
  Some(u64::from_be_bytes(buf))
}

/// Whether a user object may own `oid`.
///
/// Bootstrap objects occupy `1..=DATABASE_LAST_SYSTEM_OID`; user objects start
/// strictly above it so the two ranges can never collide.
#[inline]
pub fn is_user_oid(oid: u32) -> bool {
  oid >= FIRST_USER_OID
}

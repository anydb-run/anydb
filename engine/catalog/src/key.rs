//! Reserved system tables and their comparable key layout.
//!
//! Every catalog row follows `b't' || encode_i64(sys_table_id) || b"_r"` so
//! TiKV Row v2, transactions and CDC see the catalog as ordinary tables.
//! Identifiers inside a row are fixed-width big-endian, which keeps point
//! lookups and prefix scans byte-comparable.

use core::str::from_utf8;

use anydb_base::{KeyBound, KeyRange};
use anydb_tuple::{ID_LEN, PREFIX_LEN, TABLE_PREFIX, decode_i64, encode_i64};

/// `pg_database` metadata table.
pub const SYS_META_DB: i64 = 1;
/// `pg_namespace` metadata table.
pub const SYS_META_SCHEMA: i64 = 2;
/// Object metadata table (`pg_class`, `pg_attribute`, index and constraint rows).
pub const SYS_META_OBJ: i64 = 3;
/// Reverse `(tenant, database, oid) -> object key` table.
pub const SYS_META_OID: i64 = 4;
/// Monotonic identifier watermark table.
pub const SYS_ID_GEN: i64 = 5;
/// Per-keyspace GC coordinator lease table.
pub const SYS_GC_LEASE: i64 = 6;
/// Per-`(table, scope)` distributed SSI epoch rows.
pub const SYS_SSI_EPOCH: i64 = 7;
/// Sharded DDL job queue.
pub const SYS_DDL_JOB: i64 = 8;
/// Published cold-tier segment manifest.
pub const SYS_COLD_MANIFEST: i64 = 9;
/// Durable `LISTEN`/`NOTIFY` log.
pub const SYS_NOTIFY_LOG: i64 = 10;
/// Outbound logical replication slot catalogue.
pub const SYS_REPL_SLOT: i64 = 11;
/// Exported replication snapshot bookkeeping.
pub const SYS_REPL_SNAPSHOT: i64 = 12;
/// Independent materialized-view refresh lease.
pub const SYS_IVM_LEASE: i64 = 13;
/// Tenant-scoped PG role metadata, name index and membership.
pub const SYS_META_ROLE: i64 = 14;
/// Embedded multi-core catalog directory and Tier-2 state snapshot.
pub const SYS_META_EMBED: i64 = 15;

/// Per-node current billing counters.
pub const SYS_USAGE_CURRENT: i64 = 128;
/// Per-node hourly billing buckets.
pub const SYS_USAGE_BUCKET: i64 = 129;
/// Per-node per-table byte counters.
pub const SYS_USAGE_TABLE: i64 = 130;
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
/// Usage counters, statistics and the other `[128, 1024)` tables are system
/// tables, but they are not metadata: the CDC metadata stream must not ship a
/// counter update to every core.
pub const META_STREAM_END: i64 = 64;

/// Last OID reserved for builtin bootstrap objects.
pub const DATABASE_LAST_SYSTEM_OID: u32 = 16_383;
/// First OID handed to a user object inside one database.
pub const FIRST_USER_OID: u32 = 16_384;

/// Marker byte of one `SYS_ID_GEN` counter row.
pub const ID_GEN_ROW_TAG: u8 = b'g';
/// Marker byte of one `SYS_GC_LEASE` row.
pub const GC_LEASE_ROW_TAG: u8 = b'l';
/// Marker byte of one `SYS_META_ROLE` primary row.
pub const ROLE_ROW_TAG: u8 = b'r';
/// Marker byte of one `SYS_META_ROLE` name-index row.
pub const ROLE_NAME_TAG: u8 = b'n';
/// Marker byte of one `SYS_META_ROLE` membership row.
pub const ROLE_MEMBER_TAG: u8 = b'm';

/// Builds `b't' || encode_i64(table_id) || b"_r"`.
fn table_prefix(table_id: i64) -> Vec<u8> {
  table_prefix_with(table_id, 0)
}

/// Builds the table prefix with room for `tail_len` trailing bytes, so a key
/// builder never reallocates.
fn table_prefix_with(table_id: i64, tail_len: usize) -> Vec<u8> {
  let mut out = Vec::with_capacity(PREFIX_LEN + tail_len);
  out.push(TABLE_PREFIX);
  out.extend_from_slice(&encode_i64(table_id));
  out.extend_from_slice(b"_r");
  out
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

/// Prefix covering every database and tenant row in `SYS_META_DB`.
pub fn tenant_prefix() -> Vec<u8> {
  table_prefix(SYS_META_DB)
}

/// Key of one tenant row. Database id zero is reserved for the tenant row.
pub fn tenant_key(tenant_id: u64) -> Vec<u8> {
  db_key(tenant_id, 0)
}

/// Key of one database row: `SYS_META_DB(tenant, db)`.
pub fn db_key(tenant_id: u64, db_id: u64) -> Vec<u8> {
  let mut out = table_prefix(SYS_META_DB);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  out
}

/// Prefix covering every database of one tenant.
pub fn db_tenant_prefix(tenant_id: u64) -> Vec<u8> {
  let mut out = table_prefix(SYS_META_DB);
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
  let mut out = table_prefix(SYS_META_ROLE);
  push_u64(&mut out, tenant_id);
  out.push(ROLE_ROW_TAG);
  push_u64(&mut out, role_id);
  out
}

/// Prefix covering every role row of one tenant, including name and membership
/// indexes.
pub fn role_tenant_prefix(tenant_id: u64) -> Vec<u8> {
  let mut out = table_prefix(SYS_META_ROLE);
  push_u64(&mut out, tenant_id);
  out
}

/// Prefix covering only the primary role rows of one tenant.
pub fn role_row_prefix(tenant_id: u64) -> Vec<u8> {
  let mut out = table_prefix(SYS_META_ROLE);
  push_u64(&mut out, tenant_id);
  out.push(ROLE_ROW_TAG);
  out
}

/// Key of one role name index row: `SYS_META_ROLE(tenant, 'n', name)`.
pub fn role_name_key(tenant_id: u64, name_utf8: &str) -> Vec<u8> {
  let mut out = table_prefix(SYS_META_ROLE);
  push_u64(&mut out, tenant_id);
  out.push(ROLE_NAME_TAG);
  out.extend_from_slice(name_utf8.as_bytes());
  out
}

/// Prefix covering every role name index row of one tenant.
pub fn role_name_prefix(tenant_id: u64) -> Vec<u8> {
  let mut out = table_prefix(SYS_META_ROLE);
  push_u64(&mut out, tenant_id);
  out.push(ROLE_NAME_TAG);
  out
}

/// Key of one membership row:
/// `SYS_META_ROLE(tenant, 'm', member_role_id, grant_role_id)`.
pub fn role_member_key(tenant_id: u64, member_role_id: u64, grant_role_id: u64) -> Vec<u8> {
  let mut out = table_prefix(SYS_META_ROLE);
  push_u64(&mut out, tenant_id);
  out.push(ROLE_MEMBER_TAG);
  push_u64(&mut out, member_role_id);
  push_u64(&mut out, grant_role_id);
  out
}

/// Prefix covering every role membership row of one tenant.
pub fn role_member_tenant_prefix(tenant_id: u64) -> Vec<u8> {
  let mut out = table_prefix(SYS_META_ROLE);
  push_u64(&mut out, tenant_id);
  out.push(ROLE_MEMBER_TAG);
  out
}

/// Key of the embedded multi-core metadata snapshot in [`SYS_META_EMBED`].
pub fn embed_meta_key() -> Vec<u8> {
  let mut out = table_prefix_with(SYS_META_EMBED, 3);
  out.extend_from_slice(b"dir");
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
  let mut out = table_prefix(SYS_META_SCHEMA);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  push_u64(&mut out, schema_id);
  out
}

/// Prefix covering every schema of one database.
pub fn schema_db_prefix(tenant_id: u64, db_id: u64) -> Vec<u8> {
  let mut out = table_prefix(SYS_META_SCHEMA);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  out
}

/// Key of one logical object: `SYS_META_OBJ(tenant, db, schema, table)`.
pub fn obj_key(tenant_id: u64, db_id: u64, schema_id: u64, table_id: u64) -> Vec<u8> {
  let mut out = table_prefix(SYS_META_OBJ);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  push_u64(&mut out, schema_id);
  push_u64(&mut out, table_id);
  out
}

/// Prefix covering every object of one database.
pub fn obj_db_prefix(tenant_id: u64, db_id: u64) -> Vec<u8> {
  let mut out = table_prefix(SYS_META_OBJ);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  out
}

/// Prefix covering every object of one schema.
pub fn obj_schema_prefix(tenant_id: u64, db_id: u64, schema_id: u64) -> Vec<u8> {
  let mut out = table_prefix(SYS_META_OBJ);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  push_u64(&mut out, schema_id);
  out
}

/// Key of one reverse-OID row: `SYS_META_OID(tenant, db, oid)`.
pub fn oid_key(tenant_id: u64, db_id: u64, oid: u32) -> Vec<u8> {
  let mut out = table_prefix(SYS_META_OID);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  push_u32(&mut out, oid);
  out
}

/// Prefix covering every OID row of one database.
pub fn oid_db_prefix(tenant_id: u64, db_id: u64) -> Vec<u8> {
  let mut out = table_prefix(SYS_META_OID);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  out
}

/// Value of a reverse-OID row, which is the exact object key.
#[inline]
pub fn oid_value(tenant_id: u64, db_id: u64, schema_id: u64, table_id: u64) -> Vec<u8> {
  obj_key(tenant_id, db_id, schema_id, table_id)
}

/// Key of one sharded identifier watermark.
///
/// `scope_a` and `scope_b` narrow per-database counters such as OIDs; the
/// global kinds pass `0` for both.
pub fn id_gen_key(kind: u8, shard_id: u16, scope_a: u64, scope_b: u64) -> Vec<u8> {
  let mut out = table_prefix(SYS_ID_GEN);
  out.push(ID_GEN_ROW_TAG);
  out.push(kind);
  push_u64(&mut out, u64::from(shard_id));
  push_u64(&mut out, scope_a);
  push_u64(&mut out, scope_b);
  out
}

/// Key of one per-keyspace GC coordinator lease.
pub fn gc_lease_key(keyspace_id: u32) -> Vec<u8> {
  let mut out = table_prefix(SYS_GC_LEASE);
  out.push(GC_LEASE_ROW_TAG);
  push_u32(&mut out, keyspace_id);
  out
}

/// Half-open range covering every catalog system table row.
///
/// This is the exact CDC observation window the infra core subscribes to;
/// user tables start at [`FIRST_USER_PHYS_TABLE_ID`] and are never included.
pub fn meta_stream_range() -> KeyRange {
  let mut begin = Vec::with_capacity(PREFIX_LEN);
  begin.push(TABLE_PREFIX);
  begin.extend_from_slice(&encode_i64(SYS_META_DB));
  begin.extend_from_slice(b"_r");
  let mut end = Vec::with_capacity(PREFIX_LEN);
  end.push(TABLE_PREFIX);
  end.extend_from_slice(&encode_i64(META_STREAM_END));
  end.extend_from_slice(b"_r");
  KeyRange::with_bound(KeyBound::Included(begin), KeyBound::Excluded(end))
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
fn table_id_of(key: &[u8]) -> Option<i64> {
  let raw = key.strip_prefix(&[TABLE_PREFIX])?;
  decode_i64(raw).ok()
}

/// Prefix of the per-node billing counters of one database.
pub fn usage_current_prefix(tenant_id: u64, db_id: u64) -> Vec<u8> {
  let mut out = table_prefix(SYS_USAGE_CURRENT);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  out
}

/// Key of one node's current billing counters.
pub fn usage_current_key(tenant_id: u64, db_id: u64, node_id: u32) -> Vec<u8> {
  let mut out = usage_current_prefix(tenant_id, db_id);
  push_u32(&mut out, node_id);
  out
}

/// Prefix of the hourly buckets of one database.
pub fn usage_bucket_prefix(tenant_id: u64, db_id: u64) -> Vec<u8> {
  let mut out = table_prefix(SYS_USAGE_BUCKET);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  out
}

/// Key of one node's hourly bucket, where `bucket_hour` is Unix epoch hours.
pub fn usage_bucket_key(tenant_id: u64, db_id: u64, bucket_hour: u64, node_id: u32) -> Vec<u8> {
  let mut out = usage_bucket_prefix(tenant_id, db_id);
  push_u64(&mut out, bucket_hour);
  push_u32(&mut out, node_id);
  out
}

/// Prefix of the per-table byte counters of one relation.
pub fn usage_table_prefix(tenant_id: u64, db_id: u64, table_id: u64) -> Vec<u8> {
  let mut out = table_prefix(SYS_USAGE_TABLE);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  push_u64(&mut out, table_id);
  out
}

/// Key of one node's per-table byte counters.
pub fn usage_table_key(tenant_id: u64, db_id: u64, table_id: u64, node_id: u32) -> Vec<u8> {
  let mut out = usage_table_prefix(tenant_id, db_id, table_id);
  push_u32(&mut out, node_id);
  out
}

/// Prefix of the usage compaction leases of one database.
pub fn usage_lease_prefix(tenant_id: u64, db_id: u64) -> Vec<u8> {
  let mut out = table_prefix(SYS_USAGE_LEASE);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  out
}

/// Key of one node's usage compaction lease.
pub fn usage_lease_key(tenant_id: u64, db_id: u64, node_id: u32) -> Vec<u8> {
  let mut out = usage_lease_prefix(tenant_id, db_id);
  push_u32(&mut out, node_id);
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
/// The last tenant falls back to the start of the next reserved table, which
/// is still a strict upper bound for every `SYS_AUTOID` row.
pub fn autoid_tenant_end(tenant_id: u64) -> Vec<u8> {
  match tenant_id.checked_add(1) {
    Some(next) => autoid_tenant_prefix(next),
    None => table_prefix(SYS_AUTOID + 1),
  }
}

/// Prefix of every replication slot of one database.
pub fn repl_slot_prefix(tenant_id: u64, db_id: u64) -> Vec<u8> {
  let mut out = table_prefix(SYS_REPL_SLOT);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  out
}

/// Key of one replication slot.
pub fn repl_slot_key(tenant_id: u64, db_id: u64, slot_id: u64) -> Vec<u8> {
  let mut out = repl_slot_prefix(tenant_id, db_id);
  push_u64(&mut out, slot_id);
  out
}

/// Prefix of every exported replication snapshot of one database.
pub fn repl_snapshot_prefix(tenant_id: u64, db_id: u64) -> Vec<u8> {
  let mut out = table_prefix(SYS_REPL_SNAPSHOT);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  out
}

/// Key of one exported replication snapshot.
pub fn repl_snapshot_key(tenant_id: u64, db_id: u64, snapshot_id: u64) -> Vec<u8> {
  let mut out = repl_snapshot_prefix(tenant_id, db_id);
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

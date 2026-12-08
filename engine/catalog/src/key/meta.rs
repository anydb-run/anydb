//! Metadata directory keys observed by the CDC meta stream.

use core::str::from_utf8;

use super::*;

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

/// Parses one database row key into `(tenant_id, db_id)`.
pub fn parse_db_key(key: &[u8]) -> Option<(u64, u64)> {
  let raw = strip_table_prefix(key, SYS_META_DB)?;
  if raw.len() != 1 + ID_LEN * 2 || raw.first() != Some(&DB_ROW_TAG) {
    return None;
  }
  Some((
    read_u64(raw.get(1..1 + ID_LEN)?)?,
    read_u64(raw.get(1 + ID_LEN..)?)?,
  ))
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

/// Parses one reverse-OID key into its owning `(tenant_id, db_id)`.
pub fn parse_oid_db_key(key: &[u8]) -> Option<(u64, u64)> {
  let raw = strip_table_prefix(key, SYS_META_OID)?;
  if raw.len() != ID_LEN * 2 + 4 {
    return None;
  }
  Some((read_u64(raw.get(..8)?)?, read_u64(raw.get(8..16)?)?))
}

/// Value of a reverse-OID row, which is the exact object key.
#[inline]
pub fn oid_value(tenant_id: u64, db_id: u64, schema_id: u64, table_id: u64) -> Vec<u8> {
  obj_key(tenant_id, db_id, schema_id, table_id)
}

/// Key of one per-database monotonic schema version fence.
///
/// A database owns its own counter, so dropping or altering one database never
/// forces an unrelated database to advance its version and every node can prove
/// freshness for exactly the database it touches.
pub fn schema_ver_key(tenant_id: u64, db_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_SCHEMA_VER, ID_LEN * 2);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  out
}

/// Prefix covering every per-database schema version row of one tenant.
pub fn schema_ver_prefix(tenant_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_SCHEMA_VER, ID_LEN);
  push_u64(&mut out, tenant_id);
  out
}

/// Prefix covering every per-database schema version row of one database.
pub fn schema_ver_db_prefix(tenant_id: u64, db_id: u64) -> Vec<u8> {
  schema_ver_key(tenant_id, db_id)
}

/// Parses one per-database schema version key into `(tenant, database)`.
pub fn parse_schema_ver_key(key: &[u8]) -> Option<(u64, u64)> {
  let raw = strip_table_prefix(key, SYS_SCHEMA_VER)?;
  if raw.len() != ID_LEN * 2 {
    return None;
  }
  Some((read_u64(raw.get(..8)?)?, read_u64(raw.get(8..16)?)?))
}

/// Key of one incremental schema diff record.
///
/// Every database owns its schema version counter, so two databases can
/// publish the same version number without colliding. The key therefore carries
/// the tenant, database and version.
pub fn schema_diff_key(tenant_id: u64, db_id: u64, version: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_SCHEMA_DIFF, ID_LEN * 3);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  push_u64(&mut out, version);
  out
}

/// Prefix covering every schema diff record of one database.
pub fn schema_diff_db_prefix(tenant_id: u64, db_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_SCHEMA_DIFF, ID_LEN * 2);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  out
}

/// Prefix covering every schema diff record.
pub fn schema_diff_prefix() -> Vec<u8> {
  table_prefix(SYS_SCHEMA_DIFF)
}

/// Half-open range covering every metadata row the CDC stream observes.
///
/// The window ends at [`META_STREAM_END`], so the per-database version fence and
/// its incremental diff journal reach every core while the coordination tables,
/// replication slots and statistics counters stay out. The bounds are nine-byte
/// table prefixes, so the window covers both the `_r` row space and the `_i`
/// index space.
pub fn meta_stream_range() -> KeyRange {
  KeyRange::with_bound(
    KeyBound::Included(table_boundary(SYS_META_DB)),
    KeyBound::Excluded(table_boundary(META_STREAM_END)),
  )
}

/// Whether `table_id` is a metadata table the CDC stream observes.
#[inline]
pub fn is_meta_table(table_id: i64) -> bool {
  (SYS_META_DB..META_STREAM_END).contains(&table_id)
}

/// Whether `key` belongs to the CDC-observed metadata range.
pub fn is_meta_key(key: &[u8]) -> bool {
  table_id_of(key).is_some_and(is_meta_table)
}

/// Whether `key` belongs to any reserved system table below user tables.
pub fn is_system_key(key: &[u8]) -> bool {
  let Some(table_id) = table_id_of(key) else {
    return false;
  };
  (SYS_META_DB..SYSTEM_TABLE_END).contains(&table_id)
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

/// Prefix covering every object-level row of one database in `table_id`.
pub fn meta_object_db_prefix(table_id: i64, tenant_id: u64, db_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(table_id, ID_LEN * 2);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  out
}

/// Prefix covering every object-level row of one schema in `table_id`.
pub fn meta_object_schema_prefix(
  table_id: i64,
  tenant_id: u64,
  db_id: u64,
  schema_id: u64,
) -> Vec<u8> {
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
  meta_object_schema_prefix(SYS_META_VIEW, tenant_id, db_id, schema_id)
}

/// Key of one sequence descriptor.
pub fn seq_key(tenant_id: u64, db_id: u64, schema_id: u64, seq_id: u64) -> Vec<u8> {
  meta_object_key(SYS_META_SEQ, tenant_id, db_id, schema_id, seq_id)
}

/// Prefix covering every sequence of one schema.
pub fn seq_prefix(tenant_id: u64, db_id: u64, schema_id: u64) -> Vec<u8> {
  meta_object_schema_prefix(SYS_META_SEQ, tenant_id, db_id, schema_id)
}

/// Key of one user-defined type descriptor.
pub fn enum_key(tenant_id: u64, db_id: u64, schema_id: u64, enum_id: u64) -> Vec<u8> {
  meta_object_key(SYS_META_ENUM, tenant_id, db_id, schema_id, enum_id)
}

/// Prefix covering every user-defined type of one schema.
pub fn enum_prefix(tenant_id: u64, db_id: u64, schema_id: u64) -> Vec<u8> {
  meta_object_schema_prefix(SYS_META_ENUM, tenant_id, db_id, schema_id)
}

/// Key of one row-level security policy.
pub fn policy_key(tenant_id: u64, db_id: u64, schema_id: u64, policy_id: u64) -> Vec<u8> {
  meta_object_key(SYS_META_POLICY, tenant_id, db_id, schema_id, policy_id)
}

/// Prefix covering every policy of one schema.
pub fn policy_prefix(tenant_id: u64, db_id: u64, schema_id: u64) -> Vec<u8> {
  meta_object_schema_prefix(SYS_META_POLICY, tenant_id, db_id, schema_id)
}

/// Key of one trigger descriptor.
pub fn trigger_key(tenant_id: u64, db_id: u64, schema_id: u64, trigger_id: u64) -> Vec<u8> {
  meta_object_key(SYS_META_TRIGGER, tenant_id, db_id, schema_id, trigger_id)
}

/// Prefix covering every trigger of one schema.
pub fn trigger_prefix(tenant_id: u64, db_id: u64, schema_id: u64) -> Vec<u8> {
  meta_object_schema_prefix(SYS_META_TRIGGER, tenant_id, db_id, schema_id)
}

/// Key of one logical replication publication.
pub fn pub_key(tenant_id: u64, db_id: u64, schema_id: u64, pub_id: u64) -> Vec<u8> {
  meta_object_key(SYS_META_PUB, tenant_id, db_id, schema_id, pub_id)
}

/// Prefix covering every publication of one schema.
pub fn pub_prefix(tenant_id: u64, db_id: u64, schema_id: u64) -> Vec<u8> {
  meta_object_schema_prefix(SYS_META_PUB, tenant_id, db_id, schema_id)
}

/// Key of one logical replication subscription.
pub fn sub_key(tenant_id: u64, db_id: u64, schema_id: u64, sub_id: u64) -> Vec<u8> {
  meta_object_key(SYS_META_SUB, tenant_id, db_id, schema_id, sub_id)
}

/// Prefix covering every subscription of one schema.
pub fn sub_prefix(tenant_id: u64, db_id: u64, schema_id: u64) -> Vec<u8> {
  meta_object_schema_prefix(SYS_META_SUB, tenant_id, db_id, schema_id)
}

/// Key of one installed extension descriptor.
pub fn ext_key(tenant_id: u64, db_id: u64, schema_id: u64, ext_id: u64) -> Vec<u8> {
  meta_object_key(SYS_META_EXT, tenant_id, db_id, schema_id, ext_id)
}

/// Prefix covering every extension of one schema.
pub fn ext_prefix(tenant_id: u64, db_id: u64, schema_id: u64) -> Vec<u8> {
  meta_object_schema_prefix(SYS_META_EXT, tenant_id, db_id, schema_id)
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

/// Whether a user object may own `oid`.
///
/// Bootstrap objects occupy `1..=DATABASE_LAST_SYSTEM_OID`; user objects start
/// strictly above it so the two ranges can never collide.
#[inline]
pub fn is_user_oid(oid: u32) -> bool {
  oid >= FIRST_USER_OID
}

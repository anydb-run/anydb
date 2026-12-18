//! Metadata directory keys observed by the CDC meta stream.

use super::*;

/// Key of one database row: `SYS_META_DB('D', org, db)`.
///
/// Database id zero is rejected by `Catalog`; the separate row markers make the
/// reserved value unrepresentable instead of silently colliding with an org.
pub fn db_key(org_id: u64, db_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_META_DB, 1 + ID_LEN * 2);
  out.push(DB_ROW_TAG);
  push_u64(&mut out, org_id);
  push_u64(&mut out, db_id);
  out
}

/// Prefix covering every database of one org.
pub fn db_org_prefix(org_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_META_DB, 1 + ID_LEN);
  out.push(DB_ROW_TAG);
  push_u64(&mut out, org_id);
  out
}

/// Parses one database row key into `(org_id, db_id)`.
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

/// Key of one unique database-name index row:
/// `SYS_META_DB('N', org, normalized_name)`.
///
/// Encodes the full dialect-normalized byte string without hashing so two
/// distinct database names can never collide on a hash digest.
pub fn db_name_key(org_id: u64, normalized_name: &str) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_META_DB, 1 + ID_LEN + normalized_name.len());
  out.push(DB_NAME_TAG);
  push_u64(&mut out, org_id);
  out.extend_from_slice(normalized_name.as_bytes());
  out
}

/// Prefix covering every database-name index row of one org.
pub fn db_name_org_prefix(org_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_META_DB, 1 + ID_LEN);
  out.push(DB_NAME_TAG);
  push_u64(&mut out, org_id);
  out
}

/// Parses one database-name index key into `(org_id, normalized_name)`.
pub fn parse_db_name_key(key: &[u8]) -> Option<(u64, &str)> {
  let raw = strip_table_prefix(key, SYS_META_DB)?;
  if raw.len() < 1 + ID_LEN || raw.first() != Some(&DB_NAME_TAG) {
    return None;
  }
  let org_id = read_u64(raw.get(1..1 + ID_LEN)?)?;
  let name = str::from_utf8(raw.get(1 + ID_LEN..)?).ok()?;
  Some((org_id, name))
}

/// Key of one reverse normalized-name row: `SYS_META_DB('M', org, db)`.
///
/// Written only when a dialect stores a display name that differs from its
/// normalized uniqueness key, allowing `delete_database_ts` and
/// `rename_database` to locate the exact `db_name_key` from `(org, db)`.
pub fn db_norm_key(org_id: u64, db_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_META_DB, 1 + ID_LEN * 2);
  out.push(DB_NORM_TAG);
  push_u64(&mut out, org_id);
  push_u64(&mut out, db_id);
  out
}

/// Key of one schema row: `SYS_META_SCHEMA(org, db, schema)`.
pub fn schema_key(org_id: u64, db_id: u64, schema_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_META_SCHEMA, ID_LEN * 3);
  push_u64(&mut out, org_id);
  push_u64(&mut out, db_id);
  push_u64(&mut out, schema_id);
  out
}

/// Prefix covering every schema of one database.
pub fn schema_db_prefix(org_id: u64, db_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_META_SCHEMA, ID_LEN * 2);
  push_u64(&mut out, org_id);
  push_u64(&mut out, db_id);
  out
}

/// Key of one logical object: `SYS_META_OBJ(org, db, schema, table)`.
pub fn obj_key(org_id: u64, db_id: u64, schema_id: u64, table_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_META_OBJ, ID_LEN * 4);
  push_u64(&mut out, org_id);
  push_u64(&mut out, db_id);
  push_u64(&mut out, schema_id);
  push_u64(&mut out, table_id);
  out
}

/// Prefix covering every object of one database.
pub fn obj_db_prefix(org_id: u64, db_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_META_OBJ, ID_LEN * 2);
  push_u64(&mut out, org_id);
  push_u64(&mut out, db_id);
  out
}

/// Prefix covering every object of one schema.
pub fn obj_schema_prefix(org_id: u64, db_id: u64, schema_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_META_OBJ, ID_LEN * 3);
  push_u64(&mut out, org_id);
  push_u64(&mut out, db_id);
  push_u64(&mut out, schema_id);
  out
}

/// Key of one reverse-OID row: `SYS_META_OID(org, db, oid)`.
pub fn oid_key(org_id: u64, db_id: u64, oid: u32) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_META_OID, ID_LEN * 2 + 4);
  push_u64(&mut out, org_id);
  push_u64(&mut out, db_id);
  push_u32(&mut out, oid);
  out
}

/// Prefix covering every OID row of one database.
pub fn oid_db_prefix(org_id: u64, db_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_META_OID, ID_LEN * 2);
  push_u64(&mut out, org_id);
  push_u64(&mut out, db_id);
  out
}

/// Parses one reverse-OID key into its owning `(org_id, db_id)`.
pub fn parse_oid_db_key(key: &[u8]) -> Option<(u64, u64)> {
  let raw = strip_table_prefix(key, SYS_META_OID)?;
  if raw.len() != ID_LEN * 2 + 4 {
    return None;
  }
  Some((read_u64(raw.get(..8)?)?, read_u64(raw.get(8..16)?)?))
}

/// Value of a reverse-OID row, which is the exact object key.
#[inline]
pub fn oid_value(org_id: u64, db_id: u64, schema_id: u64, table_id: u64) -> Vec<u8> {
  obj_key(org_id, db_id, schema_id, table_id)
}

/// Key of one per-database monotonic schema version fence.
///
/// The per-database row mirrors the cluster epoch that published the change, so
/// a reader of one database always sees a monotonic number without knowing the
/// database identity of every other writer.
pub fn schema_ver_key(org_id: u64, db_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_SCHEMA_VER, ID_LEN * 2);
  push_u64(&mut out, org_id);
  push_u64(&mut out, db_id);
  out
}

/// Marker byte of the cluster-global schema epoch row.
///
/// Per-database rows carry a sixteen-byte tail, so a one-byte tag can never
/// collide with a database identifier.
const SCHEMA_EPOCH_ROW_TAG: u8 = b'G';

/// Key of the cluster-global schema epoch row.
///
/// The row carries no org or database dimension: one monotonic sequence
/// orders every descriptor change of the cluster, so two writers can never
/// publish the same epoch number even when they touch different orgs.
pub fn schema_epoch_key() -> Vec<u8> {
  let mut out = table_prefix_with(SYS_SCHEMA_VER, 1);
  out.push(SCHEMA_EPOCH_ROW_TAG);
  out
}

/// Prefix covering every per-database schema version row of one org.
pub fn schema_ver_prefix(org_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_SCHEMA_VER, ID_LEN);
  push_u64(&mut out, org_id);
  out
}

/// Prefix covering every per-database schema version row of one database.
pub fn schema_ver_db_prefix(org_id: u64, db_id: u64) -> Vec<u8> {
  schema_ver_key(org_id, db_id)
}

/// Parses one per-database schema version key into `(org, database)`.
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
/// the org, database and version.
pub fn schema_diff_key(org_id: u64, db_id: u64, version: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_SCHEMA_DIFF, ID_LEN * 3);
  push_u64(&mut out, org_id);
  push_u64(&mut out, db_id);
  push_u64(&mut out, version);
  out
}

/// Prefix covering every schema diff record of one database.
pub fn schema_diff_db_prefix(org_id: u64, db_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_SCHEMA_DIFF, ID_LEN * 2);
  push_u64(&mut out, org_id);
  push_u64(&mut out, db_id);
  out
}

/// Parses one schema diff key into `(org_id, db_id, version)`.
pub fn parse_schema_diff_key(key: &[u8]) -> Option<(u64, u64, u64)> {
  let raw = strip_table_prefix(key, SYS_SCHEMA_DIFF)?;
  if raw.len() != ID_LEN * 3 {
    return None;
  }
  Some((
    read_u64(raw.get(..8)?)?,
    read_u64(raw.get(8..16)?)?,
    read_u64(raw.get(16..24)?)?,
  ))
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

/// Whether `key` addresses one cross-node advisory-lock lease row.
///
/// The table sits above [`META_STREAM_END`] because lock churn must not clear
/// any cached descriptor, but every committed lease change still has to reach
/// the blocking waiters of every node.
#[inline]
pub fn is_advisory_key(key: &[u8]) -> bool {
  table_id_of(key) == Some(SYS_ADVISORY_LOCK)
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
  org_id: u64,
  db_id: u64,
  schema_id: u64,
  object_id: u64,
) -> Vec<u8> {
  let mut out = table_prefix_with(table_id, ID_LEN * 4);
  push_u64(&mut out, org_id);
  push_u64(&mut out, db_id);
  push_u64(&mut out, schema_id);
  push_u64(&mut out, object_id);
  out
}

/// Prefix covering every object-level row of one database in `table_id`.
pub fn meta_object_db_prefix(table_id: i64, org_id: u64, db_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(table_id, ID_LEN * 2);
  push_u64(&mut out, org_id);
  push_u64(&mut out, db_id);
  out
}

/// Prefix covering every object-level row of one schema in `table_id`.
pub fn meta_object_schema_prefix(
  table_id: i64,
  org_id: u64,
  db_id: u64,
  schema_id: u64,
) -> Vec<u8> {
  let mut out = table_prefix_with(table_id, ID_LEN * 3);
  push_u64(&mut out, org_id);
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
pub fn view_key(org_id: u64, db_id: u64, schema_id: u64, view_id: u64) -> Vec<u8> {
  meta_object_key(SYS_META_VIEW, org_id, db_id, schema_id, view_id)
}

/// Prefix covering every view of one schema.
pub fn view_prefix(org_id: u64, db_id: u64, schema_id: u64) -> Vec<u8> {
  meta_object_schema_prefix(SYS_META_VIEW, org_id, db_id, schema_id)
}

/// Key of one sequence descriptor.
pub fn seq_key(org_id: u64, db_id: u64, schema_id: u64, seq_id: u64) -> Vec<u8> {
  meta_object_key(SYS_META_SEQ, org_id, db_id, schema_id, seq_id)
}

/// Prefix covering every sequence of one schema.
pub fn seq_prefix(org_id: u64, db_id: u64, schema_id: u64) -> Vec<u8> {
  meta_object_schema_prefix(SYS_META_SEQ, org_id, db_id, schema_id)
}

/// Key of one user-defined type descriptor.
pub fn enum_key(org_id: u64, db_id: u64, schema_id: u64, enum_id: u64) -> Vec<u8> {
  meta_object_key(SYS_META_ENUM, org_id, db_id, schema_id, enum_id)
}

/// Prefix covering every user-defined type of one schema.
pub fn enum_prefix(org_id: u64, db_id: u64, schema_id: u64) -> Vec<u8> {
  meta_object_schema_prefix(SYS_META_ENUM, org_id, db_id, schema_id)
}

/// Key of one row-level security policy.
pub fn policy_key(org_id: u64, db_id: u64, schema_id: u64, policy_id: u64) -> Vec<u8> {
  meta_object_key(SYS_META_POLICY, org_id, db_id, schema_id, policy_id)
}

/// Prefix covering every policy of one schema.
pub fn policy_prefix(org_id: u64, db_id: u64, schema_id: u64) -> Vec<u8> {
  meta_object_schema_prefix(SYS_META_POLICY, org_id, db_id, schema_id)
}

/// Key of one trigger descriptor.
pub fn trigger_key(org_id: u64, db_id: u64, schema_id: u64, trigger_id: u64) -> Vec<u8> {
  meta_object_key(SYS_META_TRIGGER, org_id, db_id, schema_id, trigger_id)
}

/// Prefix covering every trigger of one schema.
pub fn trigger_prefix(org_id: u64, db_id: u64, schema_id: u64) -> Vec<u8> {
  meta_object_schema_prefix(SYS_META_TRIGGER, org_id, db_id, schema_id)
}

/// Key of one logical replication publication.
pub fn pub_key(org_id: u64, db_id: u64, schema_id: u64, pub_id: u64) -> Vec<u8> {
  meta_object_key(SYS_META_PUB, org_id, db_id, schema_id, pub_id)
}

/// Prefix covering every publication of one schema.
pub fn pub_prefix(org_id: u64, db_id: u64, schema_id: u64) -> Vec<u8> {
  meta_object_schema_prefix(SYS_META_PUB, org_id, db_id, schema_id)
}

/// Key of one logical replication subscription.
pub fn sub_key(org_id: u64, db_id: u64, schema_id: u64, sub_id: u64) -> Vec<u8> {
  meta_object_key(SYS_META_SUB, org_id, db_id, schema_id, sub_id)
}

/// Prefix covering every subscription of one schema.
pub fn sub_prefix(org_id: u64, db_id: u64, schema_id: u64) -> Vec<u8> {
  meta_object_schema_prefix(SYS_META_SUB, org_id, db_id, schema_id)
}

/// Key of one installed extension descriptor.
pub fn ext_key(org_id: u64, db_id: u64, schema_id: u64, ext_id: u64) -> Vec<u8> {
  meta_object_key(SYS_META_EXT, org_id, db_id, schema_id, ext_id)
}

/// Prefix covering every extension of one schema.
pub fn ext_prefix(org_id: u64, db_id: u64, schema_id: u64) -> Vec<u8> {
  meta_object_schema_prefix(SYS_META_EXT, org_id, db_id, schema_id)
}

/// Parses a `SYS_META_SCHEMA` key into `(org, database, schema)`.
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

/// Discriminator stored inside [`SYS_META_NAME`] so each namespace shares one
/// prefix-ordered name directory without scanning object rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CatalogNameKind {
  /// Schema descriptor (`SYS_META_SCHEMA`, stored under `schema_id = 0`).
  Schema,
  /// Table descriptor (`SYS_META_OBJ`).
  Table,
  /// View or materialized view (`SYS_META_VIEW`).
  View,
  /// Sequence (`SYS_META_SEQ`).
  Sequence,
  /// Enum or composite type (`SYS_META_ENUM`).
  Enum,
  /// Logical publication (`SYS_META_PUB`).
  Publication,
  /// Logical subscription (`SYS_META_SUB`).
  Subscription,
  /// Installed extension (`SYS_META_EXT`, database-scoped under `schema_id = 0`).
  Extension,
  /// Stored function or procedure (`SYS_META_EXT`, keyed by signature).
  Routine,
  /// C function entry (`SYS_META_EXT`).
  CFunc,
  /// Row-level security policy (`SYS_META_POLICY`, table-scoped name).
  Policy,
  /// User trigger (`SYS_META_TRIGGER`, table-scoped name).
  Trigger,
}

impl CatalogNameKind {
  /// Stable byte tag encoded in every [`SYS_META_NAME`] key.
  #[inline]
  pub const fn tag(self) -> u8 {
    match self {
      Self::Schema => b'S',
      Self::Table => b'T',
      Self::View => b'V',
      Self::Sequence => b'Q',
      Self::Enum => b'E',
      Self::Publication => b'P',
      Self::Subscription => b'B',
      Self::Extension => b'X',
      Self::Routine => b'R',
      Self::CFunc => b'C',
      Self::Policy => b'L',
      Self::Trigger => b'G',
    }
  }

  /// Decodes a byte tag from a [`SYS_META_NAME`] key.
  #[inline]
  pub const fn from_tag(tag: u8) -> Option<Self> {
    match tag {
      b'S' => Some(Self::Schema),
      b'T' => Some(Self::Table),
      b'V' => Some(Self::View),
      b'Q' => Some(Self::Sequence),
      b'E' => Some(Self::Enum),
      b'P' => Some(Self::Publication),
      b'B' => Some(Self::Subscription),
      b'X' => Some(Self::Extension),
      b'R' => Some(Self::Routine),
      b'C' => Some(Self::CFunc),
      b'L' => Some(Self::Policy),
      b'G' => Some(Self::Trigger),
      _ => None,
    }
  }
}

/// Formats one table-scoped name lookup key for policies and triggers.
pub fn table_scoped_name(table_id: u64, name: &str) -> String {
  format!("{table_id}:{name}")
}

/// Key of one case-folded object name lookup row inside [`SYS_META_NAME`].
///
/// Layout: `t || encode_i64(SYS_META_NAME) || b"_r" || org(8) || db(8) || schema(8) || tag(1) || name_lower_utf8`.
/// Database-scoped entries (`Schema`, `Extension`) pass `schema_id = 0`.
pub fn meta_name_key(
  org_id: u64,
  db_id: u64,
  schema_id: u64,
  kind: CatalogNameKind,
  name: &str,
) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_META_NAME, ID_LEN * 3 + 1 + name.len());
  push_u64(&mut out, org_id);
  push_u64(&mut out, db_id);
  push_u64(&mut out, schema_id);
  out.push(kind.tag());
  for byte in name.bytes() {
    out.push(byte.to_ascii_lowercase());
  }
  out
}

/// Prefix covering every [`SYS_META_NAME`] row of one schema.
pub fn meta_name_schema_prefix(org_id: u64, db_id: u64, schema_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_META_NAME, ID_LEN * 3);
  push_u64(&mut out, org_id);
  push_u64(&mut out, db_id);
  push_u64(&mut out, schema_id);
  out
}

/// Prefix covering every [`SYS_META_NAME`] row of one database.
pub fn meta_name_db_prefix(org_id: u64, db_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_META_NAME, ID_LEN * 2);
  push_u64(&mut out, org_id);
  push_u64(&mut out, db_id);
  out
}

/// Decoded components of one [`SYS_META_NAME`] key.
pub type MetaNameKeyParts<'a> = (u64, u64, u64, CatalogNameKind, &'a str);

/// Parses one [`SYS_META_NAME`] key into `(org, db, schema, kind, normalized_name)`.
pub fn parse_meta_name_key(key: &[u8]) -> Option<MetaNameKeyParts<'_>> {
  let raw = strip_table_prefix(key, SYS_META_NAME)?;
  if raw.len() < ID_LEN * 3 + 1 {
    return None;
  }
  let org_id = read_u64(raw.get(..8)?)?;
  let db_id = read_u64(raw.get(8..16)?)?;
  let schema_id = read_u64(raw.get(16..24)?)?;
  let kind = CatalogNameKind::from_tag(*raw.get(24)?)?;
  let name = str::from_utf8(raw.get(25..)?).ok()?;
  Some((org_id, db_id, schema_id, kind, name))
}

/// A provisioned ID is never recycled. This fence outlives the descriptor,
/// so a delayed worker cannot recreate a dropped generation.
pub(crate) fn db_generation_key(org_id: u64, db_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_META_DB, 1 + ID_LEN * 2);
  out.push(b'G');
  push_u64(&mut out, org_id);
  push_u64(&mut out, db_id);
  out
}

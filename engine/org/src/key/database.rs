//! Database request, install, directory and retirement key layout.

use anydb_base::{DatabaseId, EngineKind, OrgId};
use anydb_catalog::table_prefix_with;
use anydb_tuple::{ID_LEN, PREFIX_LEN};

use super::{
  DB_INSTALL_TAG, DB_NAME_TAG, DB_ORG_INDEX_TAG, DB_REQUEST_TAG, SYS_ORG, SYS_ORG_DB,
  SYS_ORG_DB_RETIRE, fixed_org_id, org_tag_prefix, read_u64, record_table_id_of,
};

/// A request is scoped to the trusted source, resolved organization and namespace.
/// The engine is part of the immutable value, never part of the deduplication key.
pub(crate) fn db_request_key(org: OrgId, source: u64, namespace: u64, ticket: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ORG, 1 + ID_LEN * 4);
  out.push(DB_REQUEST_TAG);
  out.extend_from_slice(&org.get().to_be_bytes());
  out.extend_from_slice(&source.to_be_bytes());
  out.extend_from_slice(&namespace.to_be_bytes());
  out.extend_from_slice(&ticket.to_be_bytes());
  out
}

/// Prefix covering every ticket request row of one org.
pub(crate) fn db_request_org_prefix(org: OrgId) -> Vec<u8> {
  org_tag_prefix(DB_REQUEST_TAG, org)
}

/// Parses one ticket request key into `(org, source, namespace, ticket)`.
pub(crate) fn parse_db_request_key(key: &[u8]) -> Option<(OrgId, u64, u64, u64)> {
  if record_table_id_of(key)? != SYS_ORG
    || *key.get(PREFIX_LEN)? != DB_REQUEST_TAG
    || key.len() != PREFIX_LEN + 1 + ID_LEN * 4
  {
    return None;
  }
  let org = fixed_org_id(key, PREFIX_LEN + 1)?;
  let source = read_u64(key, PREFIX_LEN + 1 + ID_LEN)?;
  let namespace = read_u64(key, PREFIX_LEN + 1 + ID_LEN * 2)?;
  let ticket = read_u64(key, PREFIX_LEN + 1 + ID_LEN * 3)?;
  Some((org, source, namespace, ticket))
}

/// Durable engine handoff for an immutable reservation token.
pub(crate) fn db_install_key(org: OrgId, token: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ORG, 1 + ID_LEN * 2);
  out.push(DB_INSTALL_TAG);
  out.extend_from_slice(&org.get().to_be_bytes());
  out.extend_from_slice(&token.to_be_bytes());
  out
}

/// Prefix covering every install handoff row of one org.
pub(crate) fn db_install_org_prefix(org: OrgId) -> Vec<u8> {
  org_tag_prefix(DB_INSTALL_TAG, org)
}

/// An alias belongs to one namespace. It never identifies storage or a login.
pub(crate) fn db_name_key(org: OrgId, namespace: u64, engine: EngineKind, name: &str) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ORG, 2 + ID_LEN * 2 + name.len());
  out.push(DB_NAME_TAG);
  out.extend_from_slice(&org.get().to_be_bytes());
  out.extend_from_slice(&namespace.to_be_bytes());
  out.push(engine as u8);
  out.extend_from_slice(name.as_bytes());
  out
}

/// Prefix covering every display-name index row of one org.
pub(crate) fn db_name_org_prefix(org: OrgId) -> Vec<u8> {
  org_tag_prefix(DB_NAME_TAG, org)
}

/// Key of one database resource record indexed by `(org, db_id)`.
pub fn db_resource_key(org: OrgId, db_id: DatabaseId) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ORG_DB, ID_LEN * 2);
  out.extend_from_slice(&org.get().to_be_bytes());
  out.extend_from_slice(&db_id.get().to_be_bytes());
  out
}

/// Key of one reverse `db_id -> org_id` lookup row in `SYS_ORG`.
pub fn db_org_index_key(db_id: DatabaseId) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ORG, 1 + ID_LEN);
  out.push(DB_ORG_INDEX_TAG);
  out.extend_from_slice(&db_id.get().to_be_bytes());
  out
}

/// Prefix covering every database resource record of one org.
pub fn db_resource_prefix(org: OrgId) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ORG_DB, ID_LEN);
  out.extend_from_slice(&org.get().to_be_bytes());
  out
}

/// Prefix covering every database resource record in the directory.
pub fn db_resource_all_prefix() -> Vec<u8> {
  table_prefix_with(SYS_ORG_DB, 0)
}

/// Parses a database resource key into `(org, db_id)`.
pub fn parse_db_resource_key(key: &[u8]) -> Option<(OrgId, DatabaseId)> {
  if record_table_id_of(key)? != SYS_ORG_DB || key.len() != PREFIX_LEN + ID_LEN * 2 {
    return None;
  }
  let org = fixed_org_id(key, PREFIX_LEN)?;
  let db_id = DatabaseId::new(read_u64(key, PREFIX_LEN + ID_LEN)?);
  Some((org, db_id))
}

/// Key of one per-database retirement task.
pub fn db_retire_key(
  org: OrgId,
  engine: EngineKind,
  db_id: DatabaseId,
  generation: u64,
) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ORG_DB_RETIRE, ID_LEN * 3 + 1);
  out.extend_from_slice(&org.get().to_be_bytes());
  out.push(engine as u8);
  out.extend_from_slice(&db_id.get().to_be_bytes());
  out.extend_from_slice(&generation.to_be_bytes());
  out
}

/// Prefix covering every database retirement task of one org.
pub fn db_retire_prefix(org: OrgId) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ORG_DB_RETIRE, ID_LEN);
  out.extend_from_slice(&org.get().to_be_bytes());
  out
}

/// Prefix covering every database retirement task.
pub fn db_retire_all_prefix() -> Vec<u8> {
  table_prefix_with(SYS_ORG_DB_RETIRE, 0)
}

/// Parses one retirement task key into `(org, engine, db_id, generation)`.
pub fn parse_db_retire_key(key: &[u8]) -> Option<(OrgId, EngineKind, DatabaseId, u64)> {
  if record_table_id_of(key)? != SYS_ORG_DB_RETIRE || key.len() != PREFIX_LEN + ID_LEN * 3 + 1 {
    return None;
  }
  let org = fixed_org_id(key, PREFIX_LEN)?;
  let engine = EngineKind::from_tag(*key.get(PREFIX_LEN + ID_LEN)?)?;
  let db_id = DatabaseId::new(read_u64(key, PREFIX_LEN + ID_LEN + 1)?);
  let generation = read_u64(key, PREFIX_LEN + ID_LEN + 1 + ID_LEN)?;
  Some((org, engine, db_id, generation))
}

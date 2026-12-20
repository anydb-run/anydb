//! Org directory, allocation and destroy key layout.

use core::str;

use anydb_base::{EngineKind, OrgId};
use anydb_catalog::table_prefix_with;
use anydb_tuple::{ID_LEN, PREFIX_LEN};

use super::{
  ORG_BINDING_ORG_TAG, ORG_MAIN_TAG, ORG_NAME_TAG, ORG_RBAC_FENCE_TAG, SYS_ORG, SYS_ORG_ALLOC,
  SYS_ORG_DESTROY, fixed_org_id, read_u64, record_table_id_of,
};

/// Restrict directory scans to primary rows, excluding names and bindings.
pub(crate) fn org_main_prefix() -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ORG, 1 + ID_LEN);
  out.push(ORG_MAIN_TAG);
  out
}

/// Key of one primary org row.
pub fn org_key(org_id: OrgId) -> Vec<u8> {
  let mut out = org_main_prefix();
  out.extend_from_slice(&org_id.get().to_be_bytes());
  out
}

/// Org-scoped serialization fence key bumped by RBAC and admin transitions.
pub(crate) fn org_rbac_fence_key(org_id: OrgId) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ORG, 1 + ID_LEN);
  out.push(ORG_RBAC_FENCE_TAG);
  out.extend_from_slice(&org_id.get().to_be_bytes());
  out
}

/// The trusted platform assigns each upstream site a distinct namespace.
pub(crate) fn org_binding_key(source: u64, binding: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ORG, 1 + ID_LEN * 2);
  out.push(b'b');
  out.extend_from_slice(&source.to_be_bytes());
  out.extend_from_slice(&binding.to_be_bytes());
  out
}

/// Org-owned reverse index of one source binding, so deleting an org removes
/// every binding that could otherwise keep pointing at the removed id.
pub(crate) fn org_binding_org_key(org: OrgId, source: u64, binding: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ORG, 1 + ID_LEN * 3);
  out.push(ORG_BINDING_ORG_TAG);
  out.extend_from_slice(&org.get().to_be_bytes());
  out.extend_from_slice(&source.to_be_bytes());
  out.extend_from_slice(&binding.to_be_bytes());
  out
}

/// Prefix covering every source-binding ownership row of one org.
pub(crate) fn org_binding_org_prefix(org: OrgId) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ORG, 1 + ID_LEN);
  out.push(ORG_BINDING_ORG_TAG);
  out.extend_from_slice(&org.get().to_be_bytes());
  out
}

/// Parses one source-binding ownership row into `(org, source, binding)`.
pub(crate) fn parse_org_binding_org_key(key: &[u8]) -> Option<(OrgId, u64, u64)> {
  if record_table_id_of(key)? != SYS_ORG || *key.get(PREFIX_LEN)? != ORG_BINDING_ORG_TAG {
    return None;
  }
  if key.len() != PREFIX_LEN + 1 + ID_LEN * 3 {
    return None;
  }
  let org = fixed_org_id(key, PREFIX_LEN + 1)?;
  let source = read_u64(key, PREFIX_LEN + 1 + ID_LEN)?;
  let binding = read_u64(key, PREFIX_LEN + 1 + ID_LEN * 2)?;
  Some((org, source, binding))
}

/// Key of the unique org routing-name index row.
pub fn org_name_key(name: &str) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ORG, 1 + name.len());
  out.push(ORG_NAME_TAG);
  out.extend_from_slice(name.as_bytes());
  out
}

/// Prefix covering every org row.
pub fn org_prefix() -> Vec<u8> {
  table_prefix_with(SYS_ORG, 0)
}

/// Key of the durable org-destroy task of one org.
pub fn org_destroy_key(org_id: OrgId) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ORG_DESTROY, ID_LEN);
  out.extend_from_slice(&org_id.get().to_be_bytes());
  out
}

/// Prefix covering every pending org-destroy record.
pub fn org_destroy_all_prefix() -> Vec<u8> {
  table_prefix_with(SYS_ORG_DESTROY, 0)
}

/// Parses one org-destroy key into its org id.
pub fn parse_org_destroy_key(key: &[u8]) -> Option<OrgId> {
  if record_table_id_of(key)? != SYS_ORG_DESTROY || key.len() != PREFIX_LEN + ID_LEN {
    return None;
  }
  fixed_org_id(key, PREFIX_LEN)
}

/// Key of one engine allocation row.
pub fn engine_alloc_key(org_id: OrgId, engine: EngineKind) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ORG_ALLOC, ID_LEN + 1);
  out.extend_from_slice(&org_id.get().to_be_bytes());
  out.push(engine as u8);
  out
}

/// Prefix covering the engine allocations of one org.
pub fn engine_alloc_prefix(org_id: OrgId) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ORG_ALLOC, ID_LEN);
  out.extend_from_slice(&org_id.get().to_be_bytes());
  out
}

/// Parses the engine allocation identity of one allocation row.
pub(crate) fn parse_alloc_key(key: &[u8]) -> Option<(OrgId, EngineKind)> {
  if record_table_id_of(key)? != SYS_ORG_ALLOC || key.len() != PREFIX_LEN + ID_LEN + 1 {
    return None;
  }
  let org_id = fixed_org_id(key, PREFIX_LEN)?;
  let engine = EngineKind::from_tag(*key.get(PREFIX_LEN + ID_LEN)?)?;
  Some((org_id, engine))
}

/// Parses the routing name of one org-name index row.
pub(crate) fn parse_org_name_key(key: &[u8]) -> Option<&str> {
  if record_table_id_of(key)? != SYS_ORG || *key.get(PREFIX_LEN)? != ORG_NAME_TAG {
    return None;
  }
  str::from_utf8(key.get(PREFIX_LEN + 1..)?).ok()
}

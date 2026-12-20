//! Org role, membership, ACL, binding and ACL-document key layout.

use core::str;

use anydb_base::{EngineKind, OrgId, RoleId};
use anydb_catalog::table_prefix_with;
use anydb_tuple::{ID_LEN, PREFIX_LEN};

use super::{
  ROLE_MAIN_TAG, ROLE_MEMBER_REV_TAG, ROLE_MEMBER_TAG, ROLE_NAME_TAG, SYS_ORG_ACL, SYS_ORG_ACL_DOC,
  SYS_ORG_BINDING, SYS_ORG_ROLE, fixed_org_id, fixed_role_id, record_table_id_of,
};

/// Key of one primary org role row: `(org, 'r', engine, role_id)`.
pub fn org_role_key(org_id: OrgId, engine: EngineKind, role_id: RoleId) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ORG_ROLE, ID_LEN + 1 + 1 + ID_LEN);
  out.extend_from_slice(&org_id.get().to_be_bytes());
  out.push(ROLE_MAIN_TAG);
  out.push(engine as u8);
  out.extend_from_slice(&role_id.get().to_be_bytes());
  out
}

/// Key of the unique engine-local role-name index row: `(org, 'n', engine, name)`.
pub fn org_role_name_key(org_id: OrgId, engine: EngineKind, name: &str) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ORG_ROLE, ID_LEN + 1 + 1 + name.len());
  out.extend_from_slice(&org_id.get().to_be_bytes());
  out.push(ROLE_NAME_TAG);
  out.push(engine as u8);
  out.extend_from_slice(name.as_bytes());
  out
}

/// Prefix covering the roles of one org.
pub fn org_role_prefix(org_id: OrgId) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ORG_ROLE, ID_LEN);
  out.extend_from_slice(&org_id.get().to_be_bytes());
  out
}

/// Prefix covering only the primary role rows of one engine inside an org.
pub fn org_role_main_prefix(org_id: OrgId, engine: EngineKind) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ORG_ROLE, ID_LEN + 1 + 1);
  out.extend_from_slice(&org_id.get().to_be_bytes());
  out.push(ROLE_MAIN_TAG);
  out.push(engine as u8);
  out
}

/// Builds one forward membership edge key `(org, 'm', engine, role, member)`.
pub fn org_role_member_key(
  org_id: OrgId,
  engine: EngineKind,
  role_id: RoleId,
  member_id: RoleId,
) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ORG_ROLE, ID_LEN + 1 + 1 + ID_LEN + ID_LEN);
  out.extend_from_slice(&org_id.get().to_be_bytes());
  out.push(ROLE_MEMBER_TAG);
  out.push(engine as u8);
  out.extend_from_slice(&role_id.get().to_be_bytes());
  out.extend_from_slice(&member_id.get().to_be_bytes());
  out
}

/// Builds one reverse membership edge key `(org, 'x', engine, member, role)`.
pub fn org_role_member_rev_key(
  org_id: OrgId,
  engine: EngineKind,
  member_id: RoleId,
  role_id: RoleId,
) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ORG_ROLE, ID_LEN + 1 + 1 + ID_LEN + ID_LEN);
  out.extend_from_slice(&org_id.get().to_be_bytes());
  out.push(ROLE_MEMBER_REV_TAG);
  out.push(engine as u8);
  out.extend_from_slice(&member_id.get().to_be_bytes());
  out.extend_from_slice(&role_id.get().to_be_bytes());
  out
}

/// Prefix covering every forward membership edge of one org.
pub fn org_role_member_org_prefix(org_id: OrgId) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ORG_ROLE, ID_LEN + 1);
  out.extend_from_slice(&org_id.get().to_be_bytes());
  out.push(ROLE_MEMBER_TAG);
  out
}

/// Prefix covering every member granted one role.
pub fn org_role_member_prefix(org_id: OrgId, engine: EngineKind, role_id: RoleId) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ORG_ROLE, ID_LEN + 1 + 1 + ID_LEN);
  out.extend_from_slice(&org_id.get().to_be_bytes());
  out.push(ROLE_MEMBER_TAG);
  out.push(engine as u8);
  out.extend_from_slice(&role_id.get().to_be_bytes());
  out
}

/// Prefix covering every role granted to one member.
pub fn org_role_member_rev_prefix(org_id: OrgId, engine: EngineKind, member_id: RoleId) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ORG_ROLE, ID_LEN + 1 + 1 + ID_LEN);
  out.extend_from_slice(&org_id.get().to_be_bytes());
  out.push(ROLE_MEMBER_REV_TAG);
  out.push(engine as u8);
  out.extend_from_slice(&member_id.get().to_be_bytes());
  out
}

/// Parsed identity of one membership edge.
///
/// The boolean is `true` for the reverse (`member -> role`) edge.
pub(crate) type RoleMemberKeyTuple = (OrgId, EngineKind, RoleId, RoleId, bool);

/// Parses one forward or reverse membership edge key.
pub(crate) fn parse_role_member_key(key: &[u8]) -> Option<RoleMemberKeyTuple> {
  if record_table_id_of(key)? != SYS_ORG_ROLE {
    return None;
  }
  let org_id = fixed_org_id(key, PREFIX_LEN)?;
  let tag = *key.get(PREFIX_LEN + ID_LEN)?;
  let rev = match tag {
    ROLE_MEMBER_TAG => false,
    ROLE_MEMBER_REV_TAG => true,
    _ => return None,
  };
  let engine = EngineKind::from_tag(*key.get(PREFIX_LEN + ID_LEN + 1)?)?;
  let first = fixed_role_id(key, PREFIX_LEN + ID_LEN + 2)?;
  let second = fixed_role_id(key, PREFIX_LEN + ID_LEN + 2 + ID_LEN)?;
  if key.len() != PREFIX_LEN + ID_LEN + 2 + 2 * ID_LEN {
    return None;
  }
  Some(if rev {
    (org_id, engine, second, first, true)
  } else {
    (org_id, engine, first, second, false)
  })
}

/// Key of one ACL row.
pub fn acl_key(org_id: OrgId, engine: EngineKind, role_id: RoleId, pattern: &str) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ORG_ACL, ID_LEN + 1 + ID_LEN + pattern.len());
  out.extend_from_slice(&org_id.get().to_be_bytes());
  out.push(engine as u8);
  out.extend_from_slice(&role_id.get().to_be_bytes());
  out.extend_from_slice(pattern.as_bytes());
  out
}

/// Prefix covering the ACL rows of one org.
pub fn acl_prefix(org_id: OrgId) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ORG_ACL, ID_LEN);
  out.extend_from_slice(&org_id.get().to_be_bytes());
  out
}

/// Key of one platform role binding row.
pub fn platform_binding_key(org_id: OrgId, engine: EngineKind, role_id: RoleId) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ORG_BINDING, ID_LEN + 1 + ID_LEN);
  out.extend_from_slice(&org_id.get().to_be_bytes());
  out.push(engine as u8);
  out.extend_from_slice(&role_id.get().to_be_bytes());
  out
}

/// Prefix covering the platform role bindings of one org.
pub fn platform_binding_prefix(org_id: OrgId) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ORG_BINDING, ID_LEN);
  out.extend_from_slice(&org_id.get().to_be_bytes());
  out
}

/// Key of one generic ACL document: `(org, engine, kind, name)`.
pub fn acl_doc_key(org_id: OrgId, engine: EngineKind, kind: u8, name: &str) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ORG_ACL_DOC, ID_LEN + 1 + 1 + name.len());
  out.extend_from_slice(&org_id.get().to_be_bytes());
  out.push(engine as u8);
  out.push(kind);
  out.extend_from_slice(name.as_bytes());
  out
}

/// Prefix covering every ACL document of one org across all engines.
pub fn acl_doc_org_prefix(org_id: OrgId) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ORG_ACL_DOC, ID_LEN);
  out.extend_from_slice(&org_id.get().to_be_bytes());
  out
}

/// Prefix covering every ACL document of one engine inside an org.
pub fn acl_doc_prefix(org_id: OrgId, engine: EngineKind) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ORG_ACL_DOC, ID_LEN + 1);
  out.extend_from_slice(&org_id.get().to_be_bytes());
  out.push(engine as u8);
  out
}

/// Parsed identity of one generic ACL document key.
pub type AclDocKeyTuple<'a> = (OrgId, EngineKind, u8, &'a str);

/// Parses one ACL document key into `(org, engine, kind, name)`.
pub fn parse_acl_doc_key(key: &[u8]) -> Option<AclDocKeyTuple<'_>> {
  if record_table_id_of(key)? != SYS_ORG_ACL_DOC {
    return None;
  }
  let org_id = fixed_org_id(key, PREFIX_LEN)?;
  let engine = EngineKind::from_tag(*key.get(PREFIX_LEN + ID_LEN)?)?;
  let kind = *key.get(PREFIX_LEN + ID_LEN + 1)?;
  let name = str::from_utf8(key.get(PREFIX_LEN + ID_LEN + 2..)?).ok()?;
  Some((org_id, engine, kind, name))
}

/// Parsed identity of one ACL row key.
pub(crate) type AclKeyTuple<'a> = (OrgId, EngineKind, RoleId, &'a str);

/// Parses the role identity of one primary role row.
pub fn parse_role_key(key: &[u8]) -> Option<(OrgId, EngineKind, RoleId)> {
  if record_table_id_of(key)? != SYS_ORG_ROLE
    || key.len() != PREFIX_LEN + ID_LEN + 2 + ID_LEN
    || *key.get(PREFIX_LEN + ID_LEN)? != ROLE_MAIN_TAG
  {
    return None;
  }
  let org_id = fixed_org_id(key, PREFIX_LEN)?;
  let engine = EngineKind::from_tag(*key.get(PREFIX_LEN + ID_LEN + 1)?)?;
  let role_id = fixed_role_id(key, PREFIX_LEN + ID_LEN + 2)?;
  Some((org_id, engine, role_id))
}

/// Parses the engine-local role name of one role-name index row.
pub(crate) fn parse_role_name_key(key: &[u8]) -> Option<(OrgId, EngineKind, &str)> {
  if record_table_id_of(key)? != SYS_ORG_ROLE || *key.get(PREFIX_LEN + ID_LEN)? != ROLE_NAME_TAG {
    return None;
  }
  let org_id = fixed_org_id(key, PREFIX_LEN)?;
  let engine = EngineKind::from_tag(*key.get(PREFIX_LEN + ID_LEN + 1)?)?;
  let name = str::from_utf8(key.get(PREFIX_LEN + ID_LEN + 2..)?).ok()?;
  Some((org_id, engine, name))
}

/// Parses the ACL identity of one ACL row.
pub(crate) fn parse_acl_key(key: &[u8]) -> Option<AclKeyTuple<'_>> {
  if record_table_id_of(key)? != SYS_ORG_ACL {
    return None;
  }
  let org_id = fixed_org_id(key, PREFIX_LEN)?;
  let engine = EngineKind::from_tag(*key.get(PREFIX_LEN + ID_LEN)?)?;
  let role_id = fixed_role_id(key, PREFIX_LEN + ID_LEN + 1)?;
  let pattern = str::from_utf8(key.get(PREFIX_LEN + ID_LEN + 1 + ID_LEN..)?).ok()?;
  Some((org_id, engine, role_id, pattern))
}

/// Parses the binding identity of one platform binding row.
pub(crate) fn parse_binding_key(key: &[u8]) -> Option<(OrgId, EngineKind, RoleId)> {
  if record_table_id_of(key)? != SYS_ORG_BINDING
    || key.len() != PREFIX_LEN + ID_LEN + 1 + ID_LEN
  {
    return None;
  }
  let org_id = fixed_org_id(key, PREFIX_LEN)?;
  let engine = EngineKind::from_tag(*key.get(PREFIX_LEN + ID_LEN)?)?;
  let role_id = fixed_role_id(key, PREFIX_LEN + ID_LEN + 1)?;
  Some((org_id, engine, role_id))
}

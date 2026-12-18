//! Org user and database-grant key layout.

use core::str;

use anydb_base::{DatabaseId, OrgId, UserId};
use anydb_catalog::table_prefix_with;
use anydb_tuple::{ID_LEN, PREFIX_LEN};

use super::{
  GRANT_FWD_TAG, GRANT_REV_TAG, SYS_ORG, USER_MAIN_TAG, USER_NAME_TAG, USER_ORG_INDEX_TAG,
  fixed_org_id, org_tag_prefix, read_u64, record_table_id_of,
};

pub fn user_key(org: OrgId, user: UserId) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ORG, 1 + ID_LEN * 2);
  out.push(USER_MAIN_TAG);
  out.extend_from_slice(&org.get().to_be_bytes());
  out.extend_from_slice(&user.get().to_be_bytes());
  out
}

/// Prefix covering every user primary row of one org.
pub fn user_org_prefix(org: OrgId) -> Vec<u8> {
  org_tag_prefix(USER_MAIN_TAG, org)
}

/// Key of one reverse `user_id -> org_id` lookup row in `SYS_ORG`.
pub fn user_org_index_key(user_id: UserId) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ORG, 1 + ID_LEN);
  out.push(USER_ORG_INDEX_TAG);
  out.extend_from_slice(&user_id.get().to_be_bytes());
  out
}

pub fn user_name_key(org: OrgId, name: &str) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ORG, 1 + ID_LEN + name.len());
  out.push(USER_NAME_TAG);
  out.extend_from_slice(&org.get().to_be_bytes());
  out.extend_from_slice(name.as_bytes());
  out
}

/// Prefix covering every user-name index row of one org.
pub fn user_name_org_prefix(org: OrgId) -> Vec<u8> {
  org_tag_prefix(USER_NAME_TAG, org)
}

/// Parses one user primary key into `(org, user_id)`.
pub fn parse_user_key(key: &[u8]) -> Option<(OrgId, UserId)> {
  if record_table_id_of(key)? != SYS_ORG || *key.get(PREFIX_LEN)? != USER_MAIN_TAG {
    return None;
  }
  let org = fixed_org_id(key, PREFIX_LEN + 1)?;
  let raw: [u8; ID_LEN] = key.get(PREFIX_LEN + 1 + ID_LEN..)?.try_into().ok()?;
  (key.len() == PREFIX_LEN + 1 + ID_LEN * 2).then_some((org, UserId::new(u64::from_be_bytes(raw))))
}

/// Parses one user-name index key into `(org, name)`.
pub fn parse_user_name_key(key: &[u8]) -> Option<(OrgId, &str)> {
  if record_table_id_of(key)? != SYS_ORG || *key.get(PREFIX_LEN)? != USER_NAME_TAG {
    return None;
  }
  let org = fixed_org_id(key, PREFIX_LEN + 1)?;
  let name = str::from_utf8(key.get(PREFIX_LEN + 1 + ID_LEN..)?).ok()?;
  Some((org, name))
}

/// Key of one forward database grant `(org, db, user)`.
pub fn grant_key(org: OrgId, db_id: DatabaseId, user_id: UserId) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ORG, 1 + ID_LEN * 3);
  out.push(GRANT_FWD_TAG);
  out.extend_from_slice(&org.get().to_be_bytes());
  out.extend_from_slice(&db_id.get().to_be_bytes());
  out.extend_from_slice(&user_id.get().to_be_bytes());
  out
}

/// Key of one reverse grant index row `(org, user, db)`.
pub fn grant_rev_key(org: OrgId, user_id: UserId, db_id: DatabaseId) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ORG, 1 + ID_LEN * 3);
  out.push(GRANT_REV_TAG);
  out.extend_from_slice(&org.get().to_be_bytes());
  out.extend_from_slice(&user_id.get().to_be_bytes());
  out.extend_from_slice(&db_id.get().to_be_bytes());
  out
}

/// Prefix covering every grant of one database inside one org.
pub fn grant_db_prefix(org: OrgId, db_id: DatabaseId) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ORG, 1 + ID_LEN * 2);
  out.push(GRANT_FWD_TAG);
  out.extend_from_slice(&org.get().to_be_bytes());
  out.extend_from_slice(&db_id.get().to_be_bytes());
  out
}

/// Prefix covering every forward grant entry of one org.
pub fn grant_org_prefix(org: OrgId) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ORG, 1 + ID_LEN);
  out.push(GRANT_FWD_TAG);
  out.extend_from_slice(&org.get().to_be_bytes());
  out
}

/// Prefix covering every reverse grant entry of one org.
pub fn grant_rev_org_prefix(org: OrgId) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ORG, 1 + ID_LEN);
  out.push(GRANT_REV_TAG);
  out.extend_from_slice(&org.get().to_be_bytes());
  out
}

/// Prefix covering every reverse grant entry of one user.
pub fn grant_user_prefix(org: OrgId, user_id: UserId) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ORG, 1 + ID_LEN * 2);
  out.push(GRANT_REV_TAG);
  out.extend_from_slice(&org.get().to_be_bytes());
  out.extend_from_slice(&user_id.get().to_be_bytes());
  out
}

/// Parses one forward grant key into `(org, db_id, user_id)`.
pub fn parse_grant_key(key: &[u8]) -> Option<(OrgId, DatabaseId, UserId)> {
  if record_table_id_of(key)? != SYS_ORG
    || *key.get(PREFIX_LEN)? != GRANT_FWD_TAG
    || key.len() != PREFIX_LEN + 1 + ID_LEN * 3
  {
    return None;
  }
  let org = fixed_org_id(key, PREFIX_LEN + 1)?;
  let db_id = DatabaseId::new(read_u64(key, PREFIX_LEN + 1 + ID_LEN)?);
  let user_id = UserId::new(read_u64(key, PREFIX_LEN + 1 + ID_LEN * 2)?);
  Some((org, db_id, user_id))
}

/// Parses one reverse grant key into `(org, user_id, db_id)`.
pub fn parse_grant_rev_key(key: &[u8]) -> Option<(OrgId, UserId, DatabaseId)> {
  if record_table_id_of(key)? != SYS_ORG
    || *key.get(PREFIX_LEN)? != GRANT_REV_TAG
    || key.len() != PREFIX_LEN + 1 + ID_LEN * 3
  {
    return None;
  }
  let org = fixed_org_id(key, PREFIX_LEN + 1)?;
  let user_id = UserId::new(read_u64(key, PREFIX_LEN + 1 + ID_LEN)?);
  let db_id = DatabaseId::new(read_u64(key, PREFIX_LEN + 1 + ID_LEN * 2)?);
  Some((org, user_id, db_id))
}

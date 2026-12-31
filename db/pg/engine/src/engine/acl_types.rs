//! Shared constants and persisted payload types for PG ACLs and owners.

use anydb_base::{ColId, DatabaseId, OrgId, RoleId, SchemaId, TableId};
pub(crate) use anydb_base::{
  ObjAclKind, PRIV_ALL_TABLE, PRIV_COLUMN_ALL, PRIV_DB_ALL, PRIV_DB_CONNECT, PRIV_DB_CREATE,
  PRIV_DB_TEMP, PRIV_DELETE, PRIV_INSERT, PRIV_REFERENCES, PRIV_SCHEMA_ALL, PRIV_SCHEMA_CREATE,
  PRIV_SCHEMA_USAGE, PRIV_SELECT, PRIV_SEQ_ALL, PRIV_SEQ_SELECT, PRIV_SEQ_UPDATE, PRIV_SEQ_USAGE,
  PRIV_TRIGGER, PRIV_TRUNCATE, PRIV_TYPE_ALL, PRIV_TYPE_USAGE, PRIV_UPDATE, PUBLIC_ROLE_ID,
};
use hipstr::LocalHipStr;

/// One grantee privilege bitmap of a persisted ACL record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TableAclGrant {
  pub role_id: RoleId,
  pub bits: u16,
  pub grant_option_bits: u16,
  pub grantor: RoleId,
}

/// Persisted table ACL record loaded from `SYS_META_EXT`.
///
/// Every grantee of one table lives in a single record addressed by the table
/// identifier, so dropping the table removes its whole ACL with one key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TableAclPayload {
  pub table_id: TableId,
  pub grant_li: Vec<TableAclGrant>,
}

/// Persisted column ACL record loaded from `SYS_META_EXT`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ColAclPayload {
  pub table_id: TableId,
  pub col_id: ColId,
  pub grant_li: Vec<TableAclGrant>,
}

/// Persisted non-table object ACL record loaded from `SYS_META_EXT`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ObjAclPayload {
  pub kind: ObjAclKind,
  pub obj_id: u64,
  pub grant_li: Vec<TableAclGrant>,
}

/// Persisted non-table object owner record loaded from `SYS_META_EXT`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ObjOwnerPayload {
  pub kind: ObjAclKind,
  pub obj_id: u64,
  pub owner_role_id: RoleId,
}

/// Persisted `ALTER DEFAULT PRIVILEGES` record loaded from `SYS_META_EXT`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DefaultAclPayload {
  pub owner_id: RoleId,
  pub schema_id: SchemaId,
  pub obj_kind: u8,
  pub grantee_id: RoleId,
  pub bits: u16,
}

/// Settings for one login, optionally scoped to a database.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct RoleSetting {
  pub target: Option<(RoleId, LocalHipStr<'static>)>,
  pub search_path: Option<LocalHipStr<'static>>,
}

impl RoleSetting {
  pub fn is_empty(&self) -> bool {
    self.target.is_none() && self.search_path.is_none()
  }

  /// A database setting overrides only the corresponding role-wide setting.
  pub fn fallback(self, global: &Self) -> Self {
    Self {
      target: self.target.or_else(|| global.target.clone()),
      search_path: self.search_path.or_else(|| global.search_path.clone()),
    }
  }
}

/// Persisted role defaults loaded from `SYS_META_EXT`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RoleDefaultPayload {
  pub role_id: RoleId,
  pub db_id: Option<DatabaseId>,
  pub setting: RoleSetting,
}

/// Decoded ACL snapshot entries assembled during catalog reload.
#[derive(Debug, Default)]
pub(crate) struct LoadedAclState {
  pub strict_db_li: Vec<(OrgId, DatabaseId)>,
  pub table_acl_li: Vec<(OrgId, DatabaseId, TableAclPayload)>,
  pub col_acl_li: Vec<(OrgId, DatabaseId, ColAclPayload)>,
  pub obj_acl_li: Vec<(OrgId, DatabaseId, ObjAclPayload)>,
  pub obj_owner_li: Vec<(OrgId, DatabaseId, ObjOwnerPayload)>,
  pub default_acl_li: Vec<(OrgId, DatabaseId, DefaultAclPayload)>,
  pub role_default_li: Vec<(OrgId, RoleDefaultPayload)>,
}

/// Scope and identity of one non-table object ACL record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ObjAclTarget {
  pub org_id: OrgId,
  pub db_id: DatabaseId,
  pub kind: ObjAclKind,
  pub obj_id: u64,
}

/// Key identifying one `ALTER DEFAULT PRIVILEGES` entry.
#[derive(Debug, Clone, Copy)]
pub(crate) struct DefaultAclKey {
  pub org_id: OrgId,
  pub db_id: DatabaseId,
  pub owner_id: RoleId,
  pub schema_id: SchemaId,
  pub obj_kind: u8,
  pub grantee_id: RoleId,
}

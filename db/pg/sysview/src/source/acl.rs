//! Table privilege bits and ACL object kinds exposed by the metadata source.

pub use anydb_base::{
  OBJ_ACL_DB, OBJ_ACL_SCHEMA, OBJ_ACL_SEQUENCE, OBJ_ACL_VIEW, PRIV_ALL, PRIV_COLUMN_ALL,
  PRIV_DB_ALL, PRIV_DB_CONNECT, PRIV_DB_CREATE, PRIV_DB_TEMP, PRIV_DELETE, PRIV_INSERT,
  PRIV_REFERENCES, PRIV_SCHEMA_ALL, PRIV_SCHEMA_CREATE, PRIV_SCHEMA_USAGE, PRIV_SELECT,
  PRIV_SEQ_ALL, PRIV_SEQ_SELECT, PRIV_SEQ_UPDATE, PRIV_SEQ_USAGE, PRIV_TRIGGER, PRIV_TRUNCATE,
  PRIV_UPDATE,
};

/// One `(grantee role, granted privilege bits)` ACL entry.
pub type TableAclEntry = (anydb_base::RoleId, u16);

/// One `(grantee role, granted privilege bits, grant-option bits, grantor role)` ACL entry.
pub type TableAclGrantEntry = (anydb_base::RoleId, u16, u16, anydb_base::RoleId);

/// One persisted `ALTER DEFAULT PRIVILEGES` entry exposed to `pg_default_acl`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DefaultAclMeta {
  /// Role whose future objects inherit this default ACL.
  pub owner_id: anydb_base::RoleId,
  /// Schema scope (`DEFAULT_SCHEMA_ID` when omitted).
  pub schema_id: anydb_base::SchemaId,
  /// Object class (`0` = table, `1` = sequence, `2` = routine).
  pub obj_kind: u8,
  /// Grantee role (`RoleId::new(0)` for `PUBLIC`).
  pub grantee_id: anydb_base::RoleId,
  /// Granted privilege bitmask.
  pub bits: u16,
}

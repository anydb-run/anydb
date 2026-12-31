//! PostgreSQL-compatible privilege bit masks and non-table ACL object kinds.
//!
//! The engine persists these masks directly in ACL rows and the sysview layer
//! renders them as `pg_catalog` privileges, so both sides share one definition.

use crate::id::RoleId;

/// Sentinel grantee identifier representing the built-in `PUBLIC` pseudo-role.
pub const PUBLIC_ROLE_ID: RoleId = RoleId::new(0);

/// Table/view privilege bits.
pub const PRIV_SELECT: u16 = 1 << 0;
/// `INSERT` on a table or view.
pub const PRIV_INSERT: u16 = 1 << 1;
/// `UPDATE` on a table or view.
pub const PRIV_UPDATE: u16 = 1 << 2;
/// `DELETE` on a table or view.
pub const PRIV_DELETE: u16 = 1 << 3;
/// `TRUNCATE` on a table.
pub const PRIV_TRUNCATE: u16 = 1 << 4;
/// `REFERENCES` on a table or column.
pub const PRIV_REFERENCES: u16 = 1 << 5;
/// `TRIGGER` on a table.
pub const PRIV_TRIGGER: u16 = 1 << 6;
/// Every privilege PostgreSQL defines for a table.
pub const PRIV_ALL_TABLE: u16 = 0x7F;
/// Alias of [`PRIV_ALL_TABLE`] exposed by the system-view surface.
pub const PRIV_ALL: u16 = PRIV_ALL_TABLE;
/// Privileges a column-level check accepts.
pub const PRIV_COLUMN_ALL: u16 = PRIV_SELECT | PRIV_INSERT | PRIV_UPDATE | PRIV_REFERENCES;

/// Database privilege bits.
pub const PRIV_DB_CREATE: u16 = 1 << 0;
/// `TEMP` on a database.
pub const PRIV_DB_TEMP: u16 = 1 << 1;
/// `CONNECT` on a database.
pub const PRIV_DB_CONNECT: u16 = 1 << 2;
/// Every database privilege bit.
pub const PRIV_DB_ALL: u16 = PRIV_DB_CREATE | PRIV_DB_TEMP | PRIV_DB_CONNECT;

/// Schema privilege bits.
pub const PRIV_SCHEMA_USAGE: u16 = 1 << 0;
/// `CREATE` on a schema.
pub const PRIV_SCHEMA_CREATE: u16 = 1 << 1;
/// Every schema privilege bit.
pub const PRIV_SCHEMA_ALL: u16 = PRIV_SCHEMA_USAGE | PRIV_SCHEMA_CREATE;

/// Sequence privilege bits.
pub const PRIV_SEQ_USAGE: u16 = 1 << 0;
/// `SELECT` on a sequence.
pub const PRIV_SEQ_SELECT: u16 = 1 << 1;
/// `UPDATE` on a sequence.
pub const PRIV_SEQ_UPDATE: u16 = 1 << 2;
/// Every sequence privilege bit.
pub const PRIV_SEQ_ALL: u16 = PRIV_SEQ_USAGE | PRIV_SEQ_SELECT | PRIV_SEQ_UPDATE;

/// Type privilege bits.
pub const PRIV_TYPE_USAGE: u16 = 1 << 0;
/// Every type privilege bit.
pub const PRIV_TYPE_ALL: u16 = PRIV_TYPE_USAGE;

/// Object class stored in the non-table ACL and owner maps.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum ObjAclKind {
  /// Database-scoped ACL.
  Database = 1,
  /// Schema-scoped ACL.
  Schema = 2,
  /// View-scoped ACL.
  View = 3,
  /// Sequence-scoped ACL.
  Sequence = 4,
  /// User-defined type ACL.
  Type = 5,
}

impl ObjAclKind {
  /// Decodes one persisted object kind byte.
  pub const fn from_tag(tag: u8) -> Option<Self> {
    match tag {
      1 => Some(Self::Database),
      2 => Some(Self::Schema),
      3 => Some(Self::View),
      4 => Some(Self::Sequence),
      5 => Some(Self::Type),
      _ => None,
    }
  }

  /// Persisted tag byte of this object kind.
  pub const fn tag(self) -> u8 {
    self as u8
  }
}

/// Persisted object-kind tag for a database ACL record.
pub const OBJ_ACL_DB: u8 = ObjAclKind::Database.tag();
/// Persisted object-kind tag for a schema ACL record.
pub const OBJ_ACL_SCHEMA: u8 = ObjAclKind::Schema.tag();
/// Persisted object-kind tag for a view ACL record.
pub const OBJ_ACL_VIEW: u8 = ObjAclKind::View.tag();
/// Persisted object-kind tag for a sequence ACL record.
pub const OBJ_ACL_SEQUENCE: u8 = ObjAclKind::Sequence.tag();
/// Persisted object-kind tag for a type ACL record.
pub const OBJ_ACL_TYPE: u8 = ObjAclKind::Type.tag();

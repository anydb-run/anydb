//! Table privilege bits exposed by the metadata source.

/// `SELECT` on a table or view.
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
pub const PRIV_ALL: u16 = PRIV_SELECT
  | PRIV_INSERT
  | PRIV_UPDATE
  | PRIV_DELETE
  | PRIV_TRUNCATE
  | PRIV_REFERENCES
  | PRIV_TRIGGER;

/// One `(grantee role, granted privilege bits)` ACL entry.
pub type TableAclEntry = (anydb_base::RoleId, u16);

/// Privileges a column-level check accepts.
pub const PRIV_COLUMN_ALL: u16 = PRIV_SELECT | PRIV_INSERT | PRIV_UPDATE | PRIV_REFERENCES;

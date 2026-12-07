use hipstr::LocalHipStr;

use crate::{
  expr::{IrExpr, TypeName},
  ident::{Ident, ObjectName},
  shared::{NullOrder, SortDir},
  stmt::QueryStmt,
};

/// Referential action of a foreign key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ReferentialAction {
  /// Reject the operation.
  NoAction,
  /// Reject the operation immediately.
  Restrict,
  /// Propagate the change.
  Cascade,
  /// Set the referencing columns to `NULL`.
  SetNull,
  /// Set the referencing columns to their default.
  SetDefault,
}

/// One column definition.
#[derive(Debug, Clone, PartialEq)]
pub struct ColumnDef {
  /// Column name.
  pub name: Ident,
  /// Declared type.
  pub type_name: TypeName,
  /// Whether the column admits `NULL`.
  pub nullable: bool,
  /// Optional default expression.
  pub default: Option<IrExpr>,
  /// Optional column comment.
  pub comment: Option<LocalHipStr<'static>>,
}

/// Kind-specific payload of a table constraint.
#[derive(Debug, Clone, PartialEq)]
pub enum ConstraintKind {
  /// Primary key over one or more columns.
  PrimaryKey(Vec<Ident>),
  /// Unique constraint over one or more columns.
  Unique(Vec<Ident>),
  /// Foreign key.
  ForeignKey {
    /// Referencing columns.
    column_li: Vec<Ident>,
    /// Referenced table.
    table: ObjectName,
    /// Referenced columns.
    ref_column_li: Vec<Ident>,
    /// Optional `ON DELETE` action.
    on_delete: Option<ReferentialAction>,
    /// Optional `ON UPDATE` action.
    on_update: Option<ReferentialAction>,
  },
  /// `CHECK` predicate.
  Check(IrExpr),
}

/// One table-level constraint with an optional name.
#[derive(Debug, Clone, PartialEq)]
pub struct TableConstraint {
  /// Constraint name, when the statement declares one.
  pub name: Option<Ident>,
  /// Constraint payload.
  pub kind: ConstraintKind,
}

/// Definition of a table created by `CREATE TABLE`.
#[derive(Debug, Clone, PartialEq)]
pub struct TableDef {
  /// Column definitions.
  pub column_li: Vec<ColumnDef>,
  /// Table constraints.
  pub constraint_li: Vec<TableConstraint>,
  /// Whether the table is temporary.
  pub temporary: bool,
}

/// One column of an index.
#[derive(Debug, Clone, PartialEq)]
pub struct IndexColumn {
  /// Indexed expression.
  pub expr: IrExpr,
  /// Sort direction.
  pub direction: SortDir,
  /// Explicit or engine-default null placement.
  pub null_order: NullOrder,
}

/// Definition of an index created by `CREATE INDEX`.
#[derive(Debug, Clone, PartialEq)]
pub struct IndexDef {
  /// Optional index name.
  pub name: Option<Ident>,
  /// Indexed table.
  pub table: ObjectName,
  /// Indexed columns.
  pub column_li: Vec<IndexColumn>,
  /// Whether the index enforces uniqueness.
  pub unique: bool,
  /// Optional access method such as `btree` or `gin`.
  pub method: Option<LocalHipStr<'static>>,
}

/// Definition of a view created by `CREATE VIEW`.
#[derive(Debug, Clone, PartialEq)]
pub struct ViewDef {
  /// View body.
  pub query: Box<QueryStmt>,
  /// Optional output column names.
  pub column_li: Vec<Ident>,
  /// Whether `OR REPLACE` was present.
  pub or_replace: bool,
}

/// Definition of a sequence created by `CREATE SEQUENCE`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SequenceDef {
  /// First value.
  pub start: i64,
  /// Increment between values.
  pub increment: i64,
  /// Optional minimum value.
  pub min_value: Option<i64>,
  /// Optional maximum value.
  pub max_value: Option<i64>,
  /// Whether the sequence wraps around.
  pub cycle: bool,
}

impl Default for SequenceDef {
  fn default() -> Self {
    Self {
      start: 1,
      increment: 1,
      min_value: None,
      max_value: None,
      cycle: false,
    }
  }
}

/// One `'user'@'host'` account reference.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UserIdent {
  /// Account name.
  pub user: Ident,
  /// Account host; `None` means the wildcard `%`.
  pub host: Option<String>,
}

/// One account created or altered by `CREATE USER` / `ALTER USER`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UserSpec {
  /// Account name.
  pub user: Ident,
  /// Account host; `None` means the wildcard `%`.
  pub host: Option<String>,
  /// Optional plaintext password carried by `IDENTIFIED BY`.
  pub password: Option<String>,
}

/// Object scope of one `GRANT` or `REVOKE` statement.
#[derive(Debug, Clone, PartialEq)]
pub enum GrantScope {
  /// `ON *.*`.
  Global,
  /// `ON db.*`.
  Database(Ident),
  /// `ON db.table`.
  Table(ObjectName),
}

/// One `ALTER TABLE` action.
#[derive(Debug, Clone, PartialEq)]
pub enum AlterTableAction {
  /// Add a column.
  AddColumn(Box<ColumnDef>),
  /// Drop a column.
  DropColumn {
    /// Column name.
    name: Ident,
    /// Whether `IF EXISTS` was present.
    if_exists: bool,
  },
  /// Rename a column.
  RenameColumn {
    /// Current name.
    from: Ident,
    /// New name.
    to: Ident,
  },
  /// Change a column type.
  AlterColumnType {
    /// Column name.
    name: Ident,
    /// New type.
    type_name: TypeName,
  },
  /// Set a column default.
  SetDefault {
    /// Column name.
    name: Ident,
    /// Default expression.
    value: IrExpr,
  },
  /// Drop a column default.
  DropDefault {
    /// Column name.
    name: Ident,
  },
  /// Add a table constraint.
  AddConstraint(TableConstraint),
  /// Drop a table constraint.
  DropConstraint {
    /// Constraint name.
    name: Ident,
    /// Whether `IF EXISTS` was present.
    if_exists: bool,
  },
  /// Mark a column `NOT NULL`.
  SetNotNull {
    /// Column name.
    name: Ident,
  },
  /// Drop `NOT NULL` from a column.
  DropNotNull {
    /// Column name.
    name: Ident,
  },
  /// Rename the table itself.
  RenameTable {
    /// New table name.
    to: ObjectName,
  },
}

/// Kind-specific body of a DDL statement.
///
/// Flags live on the variants they apply to, so `CREATE ... CASCADE` or
/// `DROP ... IF NOT EXISTS` are unrepresentable.
#[derive(Debug, Clone, PartialEq)]
pub enum DdlAction {
  /// `CREATE TABLE`.
  CreateTable {
    /// Table being created.
    table: ObjectName,
    /// Table definition.
    def: Box<TableDef>,
    /// Whether `IF NOT EXISTS` was present.
    if_not_exists: bool,
  },
  /// `ALTER TABLE`.
  AlterTable {
    /// Altered table.
    table: ObjectName,
    /// Actions in source order.
    action_li: Vec<AlterTableAction>,
  },
  /// `DROP TABLE`.
  DropTable {
    /// Tables being dropped.
    table_li: Vec<ObjectName>,
    /// Whether `IF EXISTS` was present.
    if_exists: bool,
    /// Whether `CASCADE` was present.
    cascade: bool,
  },
  /// `CREATE INDEX`.
  CreateIndex {
    /// Index definition carrying its table.
    def: Box<IndexDef>,
    /// Whether `IF NOT EXISTS` was present.
    if_not_exists: bool,
  },
  /// `DROP INDEX`.
  DropIndex {
    /// Indexes being dropped.
    index_li: Vec<ObjectName>,
    /// Whether `IF EXISTS` was present.
    if_exists: bool,
    /// Whether `CASCADE` was present.
    cascade: bool,
  },
  /// `CREATE VIEW`.
  CreateView {
    /// View being created.
    name: ObjectName,
    /// View definition.
    def: Box<ViewDef>,
    /// Whether `IF NOT EXISTS` was present.
    if_not_exists: bool,
  },
  /// `DROP VIEW`.
  DropView {
    /// Views being dropped.
    view_li: Vec<ObjectName>,
    /// Whether `IF EXISTS` was present.
    if_exists: bool,
    /// Whether `CASCADE` was present.
    cascade: bool,
  },
  /// `CREATE SCHEMA`.
  CreateSchema {
    /// Schema being created.
    name: ObjectName,
    /// Whether `IF NOT EXISTS` was present.
    if_not_exists: bool,
  },
  /// `DROP SCHEMA`.
  DropSchema {
    /// Schema being dropped.
    name: ObjectName,
    /// Whether `IF EXISTS` was present.
    if_exists: bool,
    /// Whether `CASCADE` was present.
    cascade: bool,
  },
  /// `CREATE SEQUENCE`.
  CreateSequence {
    /// Sequence being created.
    name: ObjectName,
    /// Sequence definition.
    def: Box<SequenceDef>,
    /// Whether `IF NOT EXISTS` was present.
    if_not_exists: bool,
  },
  /// `DROP SEQUENCE`.
  DropSequence {
    /// Sequences being dropped.
    sequence_li: Vec<ObjectName>,
    /// Whether `IF EXISTS` was present.
    if_exists: bool,
    /// Whether `CASCADE` was present.
    cascade: bool,
  },
  /// `TRUNCATE`.
  Truncate {
    /// Truncated tables.
    table_li: Vec<ObjectName>,
    /// Whether identity columns restart from their seed.
    restart_identity: bool,
  },
  /// `CREATE USER`.
  CreateUser {
    /// Whether `IF NOT EXISTS` was present.
    if_not_exists: bool,
    /// Created accounts.
    user_li: Vec<UserSpec>,
  },
  /// `ALTER USER`.
  AlterUser {
    /// Altered accounts.
    user_li: Vec<UserSpec>,
  },
  /// `DROP USER`.
  DropUser {
    /// Whether `IF EXISTS` was present.
    if_exists: bool,
    /// Dropped accounts.
    user_li: Vec<UserIdent>,
  },
  /// `GRANT <privs> ON <scope> TO <user>`.
  Grant {
    /// Granted privilege names.
    priv_li: Vec<String>,
    /// Object scope.
    scope: GrantScope,
    /// Granted accounts.
    user_li: Vec<UserIdent>,
    /// Whether `WITH GRANT OPTION` was present.
    with_grant_option: bool,
  },
  /// `REVOKE <privs> ON <scope> FROM <user>`.
  Revoke {
    /// Revoked privilege names.
    priv_li: Vec<String>,
    /// Object scope.
    scope: GrantScope,
    /// Revoked accounts.
    user_li: Vec<UserIdent>,
  },
  /// `FLUSH PRIVILEGES`.
  FlushPrivileges,
}

/// Dialect-neutral DDL statement.
#[derive(Debug, Clone, PartialEq)]
pub struct DdlStmt {
  /// Kind-specific body.
  pub action: DdlAction,
}

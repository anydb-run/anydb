use crate::{
  expr::{IrExpr, TypeName},
  ident::{Ident, ObjectName},
  stmt::{NullOrder, SelectStmt, SortDirection},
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
  pub comment: Option<String>,
}

/// One table-level constraint.
#[derive(Debug, Clone, PartialEq)]
pub enum TableConstraint {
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
  pub direction: SortDirection,
  /// Optional null placement.
  pub nulls: Option<NullOrder>,
}

/// Definition of an index created by `CREATE INDEX`.
#[derive(Debug, Clone, PartialEq)]
pub struct IndexDef {
  /// Optional index name.
  pub name: Option<Ident>,
  /// Indexed columns.
  pub column_li: Vec<IndexColumn>,
  /// Whether the index enforces uniqueness.
  pub unique: bool,
  /// Optional access method such as `btree` or `gin`.
  pub method: Option<String>,
}

/// Definition of a view created by `CREATE VIEW`.
#[derive(Debug, Clone, PartialEq)]
pub struct ViewDef {
  /// View body.
  pub query: Box<SelectStmt>,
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

/// One `ALTER TABLE` action.
#[derive(Debug, Clone, PartialEq)]
pub enum AlterTableAction {
  /// Add a column.
  AddColumn(ColumnDef),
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
}

/// Kind-specific body of a DDL statement.
#[derive(Debug, Clone, PartialEq)]
pub enum DdlAction {
  /// `CREATE TABLE`.
  CreateTable(Box<TableDef>),
  /// `ALTER TABLE`.
  AlterTable(Vec<AlterTableAction>),
  /// `DROP TABLE`.
  DropTable,
  /// `CREATE INDEX`.
  CreateIndex(Box<IndexDef>),
  /// `DROP INDEX`.
  DropIndex,
  /// `CREATE VIEW`.
  CreateView(Box<ViewDef>),
  /// `DROP VIEW`.
  DropView,
  /// `CREATE SCHEMA`.
  CreateSchema,
  /// `DROP SCHEMA`.
  DropSchema,
  /// `CREATE SEQUENCE`.
  CreateSequence(Box<SequenceDef>),
  /// `DROP SEQUENCE`.
  DropSequence,
  /// `TRUNCATE`.
  Truncate {
    /// Whether identity columns restart from their seed.
    restart_identity: bool,
  },
}

/// Dialect-neutral DDL statement.
#[derive(Debug, Clone, PartialEq)]
pub struct DdlStmt {
  /// Kind-specific body.
  pub action: DdlAction,
  /// Object acted on; for `CREATE INDEX` this is the indexed table.
  pub object: ObjectName,
  /// Whether `IF EXISTS` was present.
  pub if_exists: bool,
  /// Whether `IF NOT EXISTS` was present.
  pub if_not_exists: bool,
  /// Whether `CASCADE` was present.
  pub cascade: bool,
}

impl DdlStmt {
  /// Creates a DDL statement with all optional flags disabled.
  pub fn new(action: DdlAction, object: ObjectName) -> Self {
    Self {
      action,
      object,
      if_exists: false,
      if_not_exists: false,
      cascade: false,
    }
  }

  /// Marks the statement with `IF EXISTS`.
  pub fn with_if_exists(mut self) -> Self {
    self.if_exists = true;
    self
  }

  /// Marks the statement with `IF NOT EXISTS`.
  pub fn with_if_not_exists(mut self) -> Self {
    self.if_not_exists = true;
    self
  }

  /// Marks the statement with `CASCADE`.
  pub fn with_cascade(mut self) -> Self {
    self.cascade = true;
    self
  }
}

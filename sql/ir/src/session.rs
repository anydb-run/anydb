//! Typed session and catalog statements.
//!
//! `SET`, `USE`, `COMMENT ON` and `CREATE SYNONYM` previously left the front
//! ends as validated-but-discarded text or as a pass-through view. These
//! typed nodes keep the variable name, the target object and the comment text
//! available to the session store and the catalog without a second text pass.

use crate::{Ident, IrExpr, ObjectName};

/// Layer a `SET` assignment writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum SetScope {
  /// Session layer (the default `SET name = value`).
  #[default]
  Session,
  /// Server-wide layer (`SET GLOBAL name = value`).
  Global,
  /// Transaction-local layer (`SET LOCAL name = value`).
  Local,
}

/// One `SET name = value` assignment.
#[derive(Debug, Clone, PartialEq)]
pub struct VarAssignment {
  /// Variable name, possibly schema-qualified such as `myext.option`.
  pub name: ObjectName,
  /// New value.
  pub value: IrExpr,
}

/// Dialect-neutral `SET` statement.
#[derive(Debug, Clone, PartialEq)]
pub struct SetStmt {
  /// Layer every assignment writes.
  pub scope: SetScope,
  /// Assignments in source order.
  pub assignment_li: Vec<VarAssignment>,
}

/// `USE database`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UseStmt {
  /// Database the session switches to.
  pub database: Ident,
}

/// Object a `COMMENT ON` statement annotates.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommentTarget {
  /// `COMMENT ON TABLE table`.
  Table(ObjectName),
  /// `COMMENT ON COLUMN table.column`.
  Column {
    /// Owning relation.
    table: ObjectName,
    /// Annotated column.
    column: Ident,
  },
}

/// `COMMENT ON ... IS 'text'`; `text == None` clears the comment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommentStmt {
  /// Annotated object.
  pub target: CommentTarget,
  /// New comment; `None` is the SQL `IS NULL` clearing form.
  pub text: Option<String>,
}

/// `CREATE [OR REPLACE] [PUBLIC] SYNONYM name FOR target`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SynonymStmt {
  /// Synonym being created.
  pub name: ObjectName,
  /// Object the synonym resolves to.
  pub target: ObjectName,
  /// Whether the synonym lives in the shared `PUBLIC` namespace.
  pub public: bool,
  /// Whether `OR REPLACE` was present.
  pub or_replace: bool,
}

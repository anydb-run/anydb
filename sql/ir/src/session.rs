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

/// Value one `SET` assignment writes.
///
/// `Default` and `Reset` are explicit because a dialect must distinguish
/// `SET x = DEFAULT` from `SET x = ''`; the session store uses the kind to
/// clear a layer instead of storing a literal.
#[derive(Debug, Clone, PartialEq)]
pub enum SetValue {
  /// Ordinary expression value.
  Expr(IrExpr),
  /// `SET x = DEFAULT`, or `set_config('x', NULL, ...)`.
  Default,
  /// `RESET x`, restoring the server default.
  Reset,
}

impl From<IrExpr> for SetValue {
  fn from(expr: IrExpr) -> Self {
    Self::Expr(expr)
  }
}

/// One `SET name = value` assignment.
#[derive(Debug, Clone, PartialEq)]
pub struct VarAssignment {
  /// Variable name, possibly schema-qualified such as `myext.option`.
  pub name: ObjectName,
  /// New value or an explicit reset form.
  pub value: SetValue,
}

impl VarAssignment {
  /// Builds an assignment of an ordinary expression.
  pub fn new(name: ObjectName, value: impl Into<SetValue>) -> Self {
    Self {
      name,
      value: value.into(),
    }
  }

  /// Builds `SET name = DEFAULT`.
  pub fn default_of(name: ObjectName) -> Self {
    Self {
      name,
      value: SetValue::Default,
    }
  }

  /// Builds `RESET name`.
  pub fn reset_of(name: ObjectName) -> Self {
    Self {
      name,
      value: SetValue::Reset,
    }
  }
}

/// Dialect-neutral `SET` statement.
#[derive(Debug, Clone, PartialEq)]
pub struct SetStmt {
  /// Layer every assignment writes.
  pub scope: SetScope,
  /// Assignments in source order.
  pub assignment_li: Vec<VarAssignment>,
  /// Whether the statement is `RESET ALL` rather than a list of assignments.
  pub reset_all: bool,
}

impl SetStmt {
  /// Builds one `SET` statement from its assignments.
  pub fn assign(scope: SetScope, assignment_li: Vec<VarAssignment>) -> Self {
    Self {
      scope,
      assignment_li,
      reset_all: false,
    }
  }

  /// Builds `RESET ALL` for one layer.
  pub fn reset_all(scope: SetScope) -> Self {
    Self {
      scope,
      assignment_li: Vec::new(),
      reset_all: true,
    }
  }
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
  /// `COMMENT ON VIEW view`.
  View(ObjectName),
  /// `COMMENT ON INDEX index`.
  Index(ObjectName),
  /// `COMMENT ON SCHEMA schema`.
  Schema(ObjectName),
  /// `COMMENT ON SEQUENCE sequence`.
  Sequence(ObjectName),
}

/// `COMMENT ON ... IS 'text'`; `text == None` clears the comment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommentStmt {
  /// Annotated object.
  pub target: CommentTarget,
  /// New comment; `None` is the SQL `IS NULL` clearing form.
  pub text: Option<String>,
}

/// `CREATE [OR REPLACE] [PUBLIC] SYNONYM` and `DROP [PUBLIC] SYNONYM`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SynonymStmt {
  /// `CREATE [OR REPLACE] [PUBLIC] SYNONYM name FOR target`.
  Create {
    /// Synonym being created.
    name: ObjectName,
    /// Object the synonym resolves to.
    target: ObjectName,
    /// Whether the synonym lives in the shared `PUBLIC` namespace.
    public: bool,
    /// Whether `OR REPLACE` was present.
    or_replace: bool,
  },
  /// `DROP [PUBLIC] SYNONYM [IF EXISTS] name`.
  DropSynonym {
    /// Synonym being dropped.
    name: ObjectName,
    /// Whether the synonym lives in the shared `PUBLIC` namespace.
    public: bool,
    /// Whether `IF EXISTS` was present.
    if_exists: bool,
  },
}

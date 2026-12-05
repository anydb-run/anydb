//! Binding, planning and optimizer failures with PostgreSQL SQLSTATE codes.

use core::result::Result as CoreResult;

use anydb_base::{
  SQLSTATE_DUPLICATE_ALIAS, SQLSTATE_DUPLICATE_OBJECT, SQLSTATE_INSUFFICIENT_PRIVILEGE,
  SQLSTATE_WRONG_OBJECT_TYPE, SqlDiag,
};
use anydb_sql_ir::Error as AnydbSqlIrError;
use hipstr::LocalHipStr;
use thiserror::Error;

/// `ambiguous_column`.
pub const SQLSTATE_AMBIGUOUS_COLUMN: &str = "42702";
/// `undefined_column`.
pub const SQLSTATE_UNDEFINED_COLUMN: &str = "42703";
/// `grouping_error`.
pub const SQLSTATE_GROUPING_ERROR: &str = "42803";
/// `invalid_column_reference`.
pub const SQLSTATE_INVALID_COLUMN_REFERENCE: &str = "42P10";
/// `undefined_function`.
pub const SQLSTATE_UNDEFINED_FUNCTION: &str = "42883";
/// `undefined_schema`.
pub const SQLSTATE_UNDEFINED_SCHEMA: &str = "3F000";
/// `undefined_object`.
pub const SQLSTATE_UNDEFINED_OBJECT: &str = "42704";
/// `undefined_table`.
pub const SQLSTATE_UNDEFINED_TABLE: &str = "42P01";
/// `datatype_mismatch`.
pub const SQLSTATE_DATATYPE_MISMATCH: &str = "42804";
/// `feature_not_supported`.
pub const SQLSTATE_FEATURE_NOT_SUPPORTED: &str = "0A000";
/// `invalid_parameter_value`.
pub const SQLSTATE_INVALID_PARAMETER_VALUE: &str = "22023";
/// `syntax_error`.
pub const SQLSTATE_SYNTAX_ERROR: &str = "42601";
/// `invalid_catalog_name`, raised for an unknown database name.
pub const SQLSTATE_UNDEFINED_DATABASE: &str = "3D000";
/// `internal_error`.
pub const SQLSTATE_INTERNAL_ERROR: &str = "XX000";
/// `program_limit_exceeded`.
pub const SQLSTATE_PROGRAM_LIMIT_EXCEEDED: &str = "54001";

/// Result alias carrying [`enum@Error`].
pub type Result<T> = CoreResult<T, Error>;

/// One binding or planning failure.
#[derive(Debug, Error)]
pub enum Error {
  /// A dialect front end rejected the statement.
  #[error("parse error: {}", .0.message)]
  Parse(Box<SqlDiag>),

  /// The shared IR rejected a statement before binding.
  #[error(transparent)]
  Ir(#[from] anydb_sql_ir::Error),

  /// The catalog rejected a descriptor.
  #[error(transparent)]
  Catalog(#[from] anydb_catalog::Error),

  /// A type or other catalog object is not defined.
  #[error("object \"{name}\" does not exist")]
  UndefinedObject {
    /// Requested object name.
    name: String,
  },

  /// A schema name is not present in the catalog.
  #[error("schema \"{schema}\" does not exist")]
  UndefinedSchema {
    /// Requested schema name.
    schema: String,
  },

  /// A relation name is not present in the catalog or the query scope.
  #[error("relation \"{name}\" does not exist")]
  UndefinedTable {
    /// Requested relation name.
    name: String,
  },

  /// A column name is not present in the query scope.
  #[error("column \"{name}\" does not exist")]
  UndefinedColumn {
    /// Requested column name.
    name: String,
  },

  /// A qualified column reference names a relation absent from the FROM list.
  #[error("missing FROM-clause entry for table \"{table}\"")]
  MissingFromEntry {
    /// Relation alias or table name.
    table: String,
  },

  /// An unqualified column name matches more than one relation.
  #[error("column reference \"{name}\" is ambiguous")]
  AmbiguousColumn {
    /// Ambiguous column name.
    name: String,
  },

  /// A select expression uses a column that is not grouped.
  #[error(
    "column \"{name}\" must appear in the GROUP BY clause or be used in an aggregate function"
  )]
  Grouping {
    /// Offending column name.
    name: String,
  },

  /// Two types cannot be connected by an allowed cast.
  #[error("cannot cast type {from} to {to}")]
  TypeMismatch {
    /// Source type name.
    from: &'static str,
    /// Target type name.
    to: &'static str,
  },

  /// No built-in function matches the call.
  #[error("function {name}({arg_li}) does not exist")]
  UndefinedFunction {
    /// Function name.
    name: String,
    /// Comma-separated argument type names.
    arg_li: String,
  },

  /// An ordinal reference is outside the select list.
  #[error("invalid ordinal reference: {0}")]
  InvalidOrdinal(i64),

  /// An `ORDER BY` position is outside the select list.
  #[error("ORDER BY position {0} is not in select list")]
  InvalidSortOrdinal(i64),

  /// `SELECT DISTINCT` requires every sort key in the select list.
  #[error("for SELECT DISTINCT, ORDER BY expressions must appear in select list")]
  DistinctOrder,

  /// Source and target column counts differ.
  #[error("column count mismatch: expected {expected}, found {found}")]
  ColumnCount {
    /// Required count.
    expected: usize,
    /// Supplied count.
    found: usize,
  },

  /// A qualified name reads another database without opt-in.
  #[error("cross-database references are not implemented: \"{name}\"")]
  CrossDatabase {
    /// Offending qualified name.
    name: String,
  },

  /// A cross-database reference names a database the catalog does not hold.
  #[error("database \"{name}\" does not exist")]
  UndefinedDatabase {
    /// Requested database name.
    name: String,
  },

  /// The construct is valid SQL but outside this binder's scope.
  #[error("feature not supported: {0}")]
  Unsupported(&'static str),

  /// A statement targets a relation the current role may not modify.
  #[error("permission denied for relation \"{relation}\": {reason}")]
  InsufficientPrivilege {
    /// Relation that rejected the write.
    relation: LocalHipStr<'static>,
    /// Why the write is disallowed.
    reason: &'static str,
  },

  /// A parameter or literal violates a binder constraint.
  #[error("invalid parameter: {0}")]
  InvalidParameter(&'static str),

  /// `ON CONFLICT DO UPDATE/SELECT` names no arbiter.
  #[error("ON CONFLICT DO {action} requires inference specification or constraint name")]
  OnConflictMissingArbiter {
    /// `UPDATE` or `SELECT`.
    action: &'static str,
  },

  /// No unique or exclusion index matches the inferred arbiter columns.
  #[error("there is no unique or exclusion constraint matching the ON CONFLICT specification")]
  OnConflictNoMatchingConstraint,

  /// `ASC` or `DESC` appeared in an `ON CONFLICT` arbiter element.
  #[error("ASC/DESC is not allowed in ON CONFLICT clause")]
  OnConflictOrderNotAllowed,

  /// `NULLS FIRST` or `NULLS LAST` appeared in an `ON CONFLICT` arbiter element.
  #[error("NULLS FIRST/LAST is not allowed in ON CONFLICT clause")]
  OnConflictNullsNotAllowed,

  /// The arbiter resolves to an exclusion constraint.
  #[error("ON CONFLICT DO {action} not supported with exclusion constraints")]
  OnConflictExclusion {
    /// `UPDATE` or `SELECT`.
    action: &'static str,
  },

  /// `ON CONFLICT DO SELECT` requires a `RETURNING` list in PostgreSQL 19.
  #[error("ON CONFLICT DO SELECT requires a RETURNING clause")]
  OnConflictSelectWithoutReturning,

  /// A `RETURNING` list references the `excluded` pseudo-relation.
  #[error("invalid reference to FROM-clause entry for table \"excluded\"")]
  ExcludedInReturning,

  /// An `ON CONFLICT ON CONSTRAINT` name is not present.
  #[error("constraint \"{name}\" for table \"{table}\" does not exist")]
  ConstraintNotFound {
    /// Requested constraint name.
    name: String,
    /// Target table name.
    table: String,
  },

  /// A `RETURNING WITH` alias collides with a visible relation.
  #[error("table name \"{name}\" specified more than once")]
  DuplicateAlias {
    /// Colliding alias.
    name: String,
  },

  /// An optimizer invariant was violated.
  #[error("invalid plan: {0}")]
  InvalidPlan(&'static str),

  /// A binder invariant was violated.
  #[error("internal binder invariant: {0}")]
  Internal(&'static str),

  /// Recursive binding exceeded the stack budget reserved for the session.
  #[error("stack depth limit exceeded")]
  StackDepthExceeded,
}

impl Error {
  /// PostgreSQL SQLSTATE code for this failure.
  pub const fn sqlstate(&self) -> &'static str {
    match self {
      Self::Parse(diag) => diag.sqlstate,
      Self::Ir(error) => match error {
        AnydbSqlIrError::EmptyInput
        | AnydbSqlIrError::Unsupported(_)
        | AnydbSqlIrError::Syntax { .. }
        | AnydbSqlIrError::InvalidIdent(_)
        | AnydbSqlIrError::InvalidLiteral(_)
        | AnydbSqlIrError::DepthLimitExceeded => SQLSTATE_SYNTAX_ERROR,
      },
      Self::Catalog(error) => catalog_sqlstate(error),
      Self::UndefinedObject { .. } => SQLSTATE_UNDEFINED_OBJECT,
      Self::UndefinedSchema { .. } => SQLSTATE_UNDEFINED_SCHEMA,
      Self::UndefinedTable { .. } => SQLSTATE_UNDEFINED_TABLE,
      Self::UndefinedColumn { .. } | Self::MissingFromEntry { .. } => SQLSTATE_UNDEFINED_COLUMN,
      Self::AmbiguousColumn { .. } => SQLSTATE_AMBIGUOUS_COLUMN,
      Self::Grouping { .. } => SQLSTATE_GROUPING_ERROR,
      Self::TypeMismatch { .. } => SQLSTATE_DATATYPE_MISMATCH,
      Self::UndefinedFunction { .. } => SQLSTATE_UNDEFINED_FUNCTION,
      Self::InvalidOrdinal(_) | Self::InvalidSortOrdinal(_) | Self::DistinctOrder => {
        SQLSTATE_INVALID_COLUMN_REFERENCE
      }
      Self::ColumnCount { .. } => SQLSTATE_DATATYPE_MISMATCH,
      Self::CrossDatabase { .. } => SQLSTATE_FEATURE_NOT_SUPPORTED,
      Self::UndefinedDatabase { .. } => SQLSTATE_UNDEFINED_DATABASE,
      Self::Unsupported(_) => SQLSTATE_FEATURE_NOT_SUPPORTED,
      Self::InsufficientPrivilege { .. } => SQLSTATE_INSUFFICIENT_PRIVILEGE,
      Self::InvalidParameter(_) => SQLSTATE_INVALID_PARAMETER_VALUE,
      Self::OnConflictMissingArbiter { .. } => SQLSTATE_SYNTAX_ERROR,
      Self::OnConflictNoMatchingConstraint
      | Self::OnConflictOrderNotAllowed
      | Self::OnConflictNullsNotAllowed => SQLSTATE_INVALID_COLUMN_REFERENCE,
      Self::OnConflictExclusion { .. } => SQLSTATE_WRONG_OBJECT_TYPE,
      Self::OnConflictSelectWithoutReturning => SQLSTATE_SYNTAX_ERROR,
      Self::ExcludedInReturning => SQLSTATE_UNDEFINED_TABLE,
      Self::ConstraintNotFound { .. } => SQLSTATE_UNDEFINED_OBJECT,
      Self::DuplicateAlias { .. } => SQLSTATE_DUPLICATE_ALIAS,
      Self::InvalidPlan(_) | Self::Internal(_) => SQLSTATE_INTERNAL_ERROR,
      Self::StackDepthExceeded => SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
    }
  }

  /// Protocol-neutral diagnostic carrying detail, hint and object fields.
  pub fn to_diag(&self) -> SqlDiag {
    match self {
      Self::Parse(diag) => diag.as_ref().clone(),
      Self::OnConflictMissingArbiter { action } => SqlDiag::new(
        self.sqlstate(),
        format!("ON CONFLICT DO {action} requires inference specification or constraint name"),
      )
      .with_hint("For example, ON CONFLICT (column_name)."),
      Self::OnConflictNoMatchingConstraint => SqlDiag::new(
        self.sqlstate(),
        "there is no unique or exclusion constraint matching the ON CONFLICT specification",
      ),
      Self::OnConflictExclusion { action } => SqlDiag::new(
        self.sqlstate(),
        format!("ON CONFLICT DO {action} not supported with exclusion constraints"),
      ),
      Self::ExcludedInReturning => SqlDiag::new(
        self.sqlstate(),
        "invalid reference to FROM-clause entry for table \"excluded\"",
      )
      .with_detail(
        "There is an entry for table \"excluded\", but it cannot be referenced from this part of the query.",
      )
      .with_table("excluded"),
      Self::UndefinedTable { name } => SqlDiag::new(
        self.sqlstate(),
        format!("relation \"{name}\" does not exist"),
      )
      .with_table(name.as_str()),
      Self::UndefinedColumn { name } => SqlDiag::new(
        self.sqlstate(),
        format!("column \"{name}\" does not exist"),
      )
      .with_column(name.as_str()),
      Self::MissingFromEntry { table } => SqlDiag::new(
        self.sqlstate(),
        format!("missing FROM-clause entry for table \"{table}\""),
      )
      .with_table(table.as_str()),
      Self::ConstraintNotFound { name, table } => SqlDiag::new(
        self.sqlstate(),
        format!("constraint \"{name}\" for table \"{table}\" does not exist"),
      )
      .with_constraint(name.as_str())
      .with_table(table.as_str()),
      Self::DuplicateAlias { name } => SqlDiag::new(
        self.sqlstate(),
        format!("table name \"{name}\" specified more than once"),
      )
      .with_table(name.as_str()),
      Self::InsufficientPrivilege { relation, reason } => SqlDiag::new(
        self.sqlstate(),
        format!("permission denied for relation \"{relation}\": {reason}"),
      )
      .with_table(relation.as_str()),
      _ => SqlDiag::new(self.sqlstate(), self.to_string()),
    }
  }
}

/// SQLSTATE of one catalog-layer failure.
const fn catalog_sqlstate(error: &anydb_catalog::Error) -> &'static str {
  use anydb_catalog::Error as CatalogError;
  match error {
    CatalogError::ReservedOid { .. } => SQLSTATE_UNDEFINED_OBJECT,
    CatalogError::InvalidTable { .. } => SQLSTATE_UNDEFINED_TABLE,
    CatalogError::Capacity { .. }
    | CatalogError::BadShard { .. }
    | CatalogError::Exhausted { .. } => SQLSTATE_INVALID_PARAMETER_VALUE,
    CatalogError::LimitExceedsTenant { .. } | CatalogError::ConnLimitExceedsTenant { .. } => {
      SQLSTATE_INSUFFICIENT_PRIVILEGE
    }
    CatalogError::RoleExists { .. } => SQLSTATE_DUPLICATE_OBJECT,
    CatalogError::RoleNotFound { .. } => SQLSTATE_UNDEFINED_OBJECT,
    CatalogError::CorruptKey
    | CatalogError::CorruptValue
    | CatalogError::CorruptWatermark
    | CatalogError::Kv(_) => SQLSTATE_INTERNAL_ERROR,
  }
}

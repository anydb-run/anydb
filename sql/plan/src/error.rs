//! Binding, planning and optimizer failures with PostgreSQL SQLSTATE codes.

use core::result::Result as CoreResult;

use anydb_base::{
  SQLSTATE_AMBIGUOUS_COLUMN, SQLSTATE_CARDINALITY_VIOLATION, SQLSTATE_DATATYPE_MISMATCH,
  SQLSTATE_DUPLICATE_ALIAS, SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_GROUPING_ERROR,
  SQLSTATE_INSUFFICIENT_PRIVILEGE, SQLSTATE_INTERNAL_ERROR, SQLSTATE_INVALID_COLUMN_REFERENCE,
  SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_SYNTAX_ERROR, SQLSTATE_UNDEFINED_COLUMN,
  SQLSTATE_UNDEFINED_DATABASE, SQLSTATE_UNDEFINED_FUNCTION, SQLSTATE_UNDEFINED_OBJECT,
  SQLSTATE_UNDEFINED_SCHEMA, SQLSTATE_UNDEFINED_TABLE, SQLSTATE_WRONG_OBJECT_TYPE, SqlDiag,
  TimeoutKind,
};
use anydb_sql_ir::Error as AnydbSqlIrError;
use hipstr::LocalHipStr;
use thiserror::Error;

/// `program_limit_exceeded` raised when binding nests deeper than the limit.
const SQLSTATE_STACK_DEPTH_EXCEEDED: &str = "54001";
/// `invalid_row_count_in_limit_clause` for a null `WITH TIES` row count.
const SQLSTATE_INVALID_ROW_COUNT_IN_LIMIT_CLAUSE: &str = "2201W";

/// Result alias carrying [`enum@Error`].
pub type Result<T> = CoreResult<T, Error>;

/// Payload of [`Error::TypeMismatch`].
#[derive(Debug, Clone, Copy)]
pub struct TypeMismatchError {
  /// Source type name.
  pub from: &'static str,
  /// Target type name.
  pub to: &'static str,
}

/// Payload of [`Error::UndefinedFunction`].
#[derive(Debug)]
pub struct UndefinedFunctionError {
  /// Function name.
  pub name: Box<str>,
  /// Comma-separated argument type names.
  pub arg_li: Box<str>,
}

/// Payload of [`Error::InsufficientPrivilege`].
#[derive(Debug)]
pub struct InsufficientPrivilegeError {
  /// Relation that rejected the write.
  pub relation: LocalHipStr<'static>,
  /// Why the write is disallowed.
  pub reason: &'static str,
}

/// Payload of [`Error::ConstraintNotFound`].
#[derive(Debug)]
pub struct ConstraintNotFoundError {
  /// Requested constraint name.
  pub name: Box<str>,
  /// Target table name.
  pub table: Box<str>,
}

/// Payload of [`Error::CorruptIndexMeta`].
#[derive(Debug)]
pub struct CorruptIndexMetaError {
  /// Name of the index whose persisted expression or predicate is malformed.
  pub index: Box<str>,
  /// Failure reason from expression decoding or parsing.
  pub reason: Box<str>,
}

/// One binding or planning failure.
#[derive(Debug, Error)]
pub enum Error {
  /// A dialect front end rejected the statement.
  #[error("parse error: {}", .0.message)]
  Parse(Box<SqlDiag>),

  /// The shared IR rejected a statement before binding.
  #[error(transparent)]
  Ir(Box<AnydbSqlIrError>),

  /// The catalog rejected a descriptor.
  #[error(transparent)]
  Catalog(Box<anydb_catalog::Error>),

  /// A type or other catalog object is not defined.
  #[error("object \"{name}\" does not exist")]
  UndefinedObject {
    /// Requested object name.
    name: Box<str>,
  },

  /// A schema name is not present in the catalog.
  #[error("schema \"{schema}\" does not exist")]
  UndefinedSchema {
    /// Requested schema name.
    schema: Box<str>,
  },

  /// A relation name is not present in the catalog or the query scope.
  #[error("relation \"{name}\" does not exist")]
  UndefinedTable {
    /// Requested relation name.
    name: Box<str>,
  },

  /// A column name is not present in the query scope.
  #[error("column \"{name}\" does not exist")]
  UndefinedColumn {
    /// Requested column name.
    name: Box<str>,
  },

  /// A qualified column reference names a relation absent from the FROM list.
  #[error("missing FROM-clause entry for table \"{table}\"")]
  MissingFromEntry {
    /// Relation alias or table name.
    table: Box<str>,
  },

  /// An unqualified column name matches more than one relation.
  #[error("column reference \"{name}\" is ambiguous")]
  AmbiguousColumn {
    /// Ambiguous column name.
    name: Box<str>,
  },

  /// A select expression uses a column that is not grouped.
  #[error(
    "column \"{name}\" must appear in the GROUP BY clause or be used in an aggregate function"
  )]
  Grouping {
    /// Offending column name.
    name: Box<str>,
  },

  /// Two types cannot be connected by an allowed cast.
  #[error("cannot cast type {} to {}", .0.from, .0.to)]
  TypeMismatch(Box<TypeMismatchError>),

  /// No built-in function matches the call.
  #[error("function {}({}) does not exist", .0.name, .0.arg_li)]
  UndefinedFunction(Box<UndefinedFunctionError>),

  /// An ordinal reference is outside the select list.
  #[error("invalid ordinal reference: {0}")]
  InvalidOrdinal(i64),

  /// An `ORDER BY` position is outside the select list.
  #[error("ORDER BY position {0} is not in select list")]
  InvalidSortOrdinal(i64),

  /// `SELECT DISTINCT` requires every sort key in the select list.
  #[error("for SELECT DISTINCT, ORDER BY expressions must appear in select list")]
  DistinctOrder,

  /// `WITH TIES` requires an outer `ORDER BY`.
  #[error("WITH TIES cannot be specified without ORDER BY clause")]
  WithTiesWithoutOrder,

  /// `FETCH FIRST ... WITH TIES` requires a non-null row count.
  #[error("row count cannot be null in FETCH FIRST ... WITH TIES clause")]
  WithTiesNullCount,

  /// Source and target column counts differ.
  #[error("column count mismatch: expected {expected}, found {found}")]
  ColumnCount {
    /// Required count.
    expected: usize,
    /// Supplied count.
    found: usize,
  },

  /// `RETURNING` items and `INTO` bind targets differ in number.
  #[error("RETURNING INTO count mismatch: {items} returned items, {binds} bind targets")]
  ReturningIntoCount {
    /// Number of `RETURNING` expressions.
    items: usize,
    /// Number of `INTO` bind targets.
    binds: usize,
  },

  /// A qualified name reads another database without opt-in.
  #[error("cross-database references are not implemented: \"{name}\"")]
  CrossDatabase {
    /// Offending qualified name.
    name: Box<str>,
  },

  /// A cross-database reference names a database the catalog does not hold.
  #[error("database \"{name}\" does not exist")]
  UndefinedDatabase {
    /// Requested database name.
    name: Box<str>,
  },

  /// The construct is valid SQL but outside this binder's scope.
  #[error("feature not supported: {0}")]
  Unsupported(&'static str),

  /// A statement targets a relation the current role may not modify.
  #[error("permission denied for relation \"{}\": {}", .0.relation, .0.reason)]
  InsufficientPrivilege(Box<InsufficientPrivilegeError>),

  /// A parameter or literal violates a binder constraint.
  #[error("invalid parameter: {0}")]
  InvalidParameter(&'static str),

  /// A named function argument is unknown, repeated or out of order.
  #[error("{message}")]
  NamedArgument {
    /// PostgreSQL-style diagnostic message.
    message: Box<str>,
  },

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
  #[error("constraint \"{}\" for table \"{}\" does not exist", .0.name, .0.table)]
  ConstraintNotFound(Box<ConstraintNotFoundError>),

  /// A `RETURNING WITH` alias collides with a visible relation.
  #[error("table name \"{name}\" specified more than once")]
  DuplicateAlias {
    /// Colliding alias.
    name: Box<str>,
  },

  /// An optimizer invariant was violated.
  #[error("invalid plan: {0}")]
  InvalidPlan(&'static str),

  /// A persisted index expression or partial-index predicate failed to decode.
  #[error("corrupt index metadata for \"{}\": {}", .0.index, .0.reason)]
  CorruptIndexMeta(Box<CorruptIndexMetaError>),

  /// A binder invariant was violated.
  #[error("internal binder invariant: {0}")]
  Internal(&'static str),

  /// Recursive binding exceeded the stack budget reserved for the session.
  #[error("stack depth limit exceeded")]
  StackDepthExceeded,
}

impl From<AnydbSqlIrError> for Error {
  fn from(error: AnydbSqlIrError) -> Self {
    Self::Ir(Box::new(error))
  }
}

impl From<anydb_catalog::Error> for Error {
  fn from(error: anydb_catalog::Error) -> Self {
    Self::Catalog(Box::new(error))
  }
}

impl Error {
  /// PostgreSQL SQLSTATE code for this failure.
  pub fn sqlstate(&self) -> &'static str {
    match self {
      Self::Parse(diag) => diag.sqlstate,
      Self::Ir(error) => match error.as_ref() {
        AnydbSqlIrError::EmptyInput
        | AnydbSqlIrError::Syntax { .. }
        | AnydbSqlIrError::InvalidIdent(_)
        | AnydbSqlIrError::InvalidLiteral(_) => SQLSTATE_SYNTAX_ERROR,
        AnydbSqlIrError::Unsupported(_) => SQLSTATE_FEATURE_NOT_SUPPORTED,
        AnydbSqlIrError::DepthLimitExceeded => SQLSTATE_STACK_DEPTH_EXCEEDED,
      },
      Self::Catalog(error) => error.sqlstate(),
      Self::UndefinedObject { .. } => SQLSTATE_UNDEFINED_OBJECT,
      Self::UndefinedSchema { .. } => SQLSTATE_UNDEFINED_SCHEMA,
      Self::UndefinedTable { .. } => SQLSTATE_UNDEFINED_TABLE,
      Self::UndefinedColumn { .. } | Self::MissingFromEntry { .. } => SQLSTATE_UNDEFINED_COLUMN,
      Self::AmbiguousColumn { .. } => SQLSTATE_AMBIGUOUS_COLUMN,
      Self::Grouping { .. } => SQLSTATE_GROUPING_ERROR,
      Self::TypeMismatch(_) => SQLSTATE_DATATYPE_MISMATCH,
      Self::UndefinedFunction(_) => SQLSTATE_UNDEFINED_FUNCTION,
      Self::InvalidOrdinal(_) | Self::InvalidSortOrdinal(_) | Self::DistinctOrder => {
        SQLSTATE_INVALID_COLUMN_REFERENCE
      }
      Self::WithTiesWithoutOrder => SQLSTATE_SYNTAX_ERROR,
      Self::WithTiesNullCount => SQLSTATE_INVALID_ROW_COUNT_IN_LIMIT_CLAUSE,
      Self::ColumnCount { .. } => SQLSTATE_DATATYPE_MISMATCH,
      Self::ReturningIntoCount { .. } => SQLSTATE_CARDINALITY_VIOLATION,
      Self::CrossDatabase { .. } => SQLSTATE_FEATURE_NOT_SUPPORTED,
      Self::UndefinedDatabase { .. } => SQLSTATE_UNDEFINED_DATABASE,
      Self::Unsupported(_) => SQLSTATE_FEATURE_NOT_SUPPORTED,
      Self::InsufficientPrivilege(_) => SQLSTATE_INSUFFICIENT_PRIVILEGE,
      Self::InvalidParameter(_) => SQLSTATE_INVALID_PARAMETER_VALUE,
      Self::NamedArgument { .. } => SQLSTATE_UNDEFINED_FUNCTION,
      Self::OnConflictMissingArbiter { .. } => SQLSTATE_SYNTAX_ERROR,
      Self::OnConflictNoMatchingConstraint
      | Self::OnConflictOrderNotAllowed
      | Self::OnConflictNullsNotAllowed => SQLSTATE_INVALID_COLUMN_REFERENCE,
      Self::OnConflictExclusion { .. } => SQLSTATE_WRONG_OBJECT_TYPE,
      Self::OnConflictSelectWithoutReturning => SQLSTATE_SYNTAX_ERROR,
      Self::ExcludedInReturning => SQLSTATE_UNDEFINED_TABLE,
      Self::ConstraintNotFound(_) => SQLSTATE_UNDEFINED_OBJECT,
      Self::DuplicateAlias { .. } => SQLSTATE_DUPLICATE_ALIAS,
      Self::InvalidPlan(_) | Self::CorruptIndexMeta(_) | Self::Internal(_) => {
        SQLSTATE_INTERNAL_ERROR
      }
      Self::StackDepthExceeded => SQLSTATE_STACK_DEPTH_EXCEEDED,
    }
  }

  /// Whether retrying the whole statement may succeed.
  pub fn is_retryable(&self) -> bool {
    match self {
      Self::Catalog(error) => error.is_retryable(),
      _ => false,
    }
  }

  /// Timeout kind carried by the wrapped catalog failure, if any.
  pub fn timeout_kind(&self) -> Option<TimeoutKind> {
    match self {
      Self::Catalog(error) => error.timeout_kind(),
      _ => None,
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
      .with_table(name.as_ref()),
      Self::UndefinedColumn { name } => SqlDiag::new(
        self.sqlstate(),
        format!("column \"{name}\" does not exist"),
      )
      .with_column(name.as_ref()),
      Self::MissingFromEntry { table } => SqlDiag::new(
        self.sqlstate(),
        format!("missing FROM-clause entry for table \"{table}\""),
      )
      .with_table(table.as_ref()),
      Self::ConstraintNotFound(payload) => SqlDiag::new(
        self.sqlstate(),
        format!(
          "constraint \"{}\" for table \"{}\" does not exist",
          payload.name, payload.table
        ),
      )
      .with_constraint(payload.name.as_ref())
      .with_table(payload.table.as_ref()),
      Self::DuplicateAlias { name } => SqlDiag::new(
        self.sqlstate(),
        format!("table name \"{name}\" specified more than once"),
      )
      .with_table(name.as_ref()),
      Self::InsufficientPrivilege(payload) => SqlDiag::new(
        self.sqlstate(),
        format!(
          "permission denied for relation \"{}\": {}",
          payload.relation, payload.reason
        ),
      )
      .with_table(payload.relation.as_str()),
      _ => SqlDiag::new(self.sqlstate(), self.to_string()),
    }
  }
}

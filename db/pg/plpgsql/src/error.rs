//! PL/pgSQL diagnostics and PostgreSQL SQLSTATE mapping.
//!
//! Runtime failures carry the same fields PostgreSQL puts on the wire, so an
//! `EXCEPTION` handler can rebuild `GET STACKED DIAGNOSTICS` without knowing
//! which layer raised the error.

use core::{fmt, result};

use anydb_base::{
  SQLSTATE_DATATYPE_MISMATCH, SQLSTATE_DIVISION_BY_ZERO, SQLSTATE_FEATURE_NOT_SUPPORTED,
  SQLSTATE_IN_FAILED_TXN, SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
  SQLSTATE_SYNTAX_ERROR, SQLSTATE_UNDEFINED_TABLE,
};
use anydb_parser::Error as ParseError;
use anydb_pg_err::SQLSTATE_INVALID_TRANSACTION_TERMINATION;
use thiserror::Error;

/// `raise_exception`, the default class of a bare `RAISE`.
pub const SQLSTATE_RAISE_EXCEPTION: &str = "P0001";
/// `no_data_found`.
pub const SQLSTATE_NO_DATA_FOUND: &str = "P0002";
/// `too_many_rows`.
pub const SQLSTATE_TOO_MANY_ROWS: &str = "P0003";
/// `assert_failure`.
pub const SQLSTATE_ASSERT_FAILURE: &str = "P0004";
/// `null_value_not_allowed`.
pub const SQLSTATE_NULL_VALUE_NOT_ALLOWED: &str = "22004";
/// `string_data_right_truncation`.
pub const SQLSTATE_STRING_DATA_RIGHT_TRUNCATION: &str = "22001";
/// `case_not_found`.
pub const SQLSTATE_CASE_NOT_FOUND: &str = "20000";
/// `undefined_function`.
pub const SQLSTATE_UNDEFINED_FUNCTION: &str = "42883";
/// `undefined_column`.
pub const SQLSTATE_UNDEFINED_COLUMN: &str = "42703";
/// `duplicate_cursor`.
pub const SQLSTATE_DUPLICATE_CURSOR: &str = "42P03";
/// `invalid_cursor_name`.
pub const SQLSTATE_INVALID_CURSOR_NAME: &str = "34000";

/// Result alias carrying [`enum@Error`].
pub type Result<T> = result::Result<T, Error>;

/// One PostgreSQL-style diagnostic payload.
///
/// The strings are owned because `RAISE` may build a message from runtime
/// values and `USING ERRCODE` may carry a checked runtime SQLSTATE.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Diag {
  /// Five-character SQLSTATE.
  pub sqlstate: String,
  /// Primary message (`MESSAGE_TEXT`).
  pub message: String,
  /// Detail line (`PG_EXCEPTION_DETAIL`).
  pub detail: Option<String>,
  /// Hint line (`PG_EXCEPTION_HINT`).
  pub hint: Option<String>,
  /// Context line (`PG_EXCEPTION_CONTEXT`).
  pub context: Option<String>,
  /// Schema name (`SCHEMA_NAME`).
  pub schema: Option<String>,
  /// Table name (`TABLE_NAME`).
  pub table: Option<String>,
  /// Column name (`COLUMN_NAME`).
  pub column: Option<String>,
  /// Datatype name (`PG_DATATYPE_NAME`).
  pub datatype: Option<String>,
  /// Constraint name (`CONSTRAINT_NAME`).
  pub constraint: Option<String>,
}

impl Diag {
  /// Builds a diagnostic from a SQLSTATE and primary message.
  pub fn new(sqlstate: impl Into<String>, message: impl Into<String>) -> Self {
    Self {
      sqlstate: sqlstate.into(),
      message: message.into(),
      ..Self::default()
    }
  }

  /// Attaches a detail line.
  #[must_use]
  pub fn with_detail(mut self, detail: impl Into<String>) -> Self {
    self.detail = Some(detail.into());
    self
  }

  /// Attaches a hint line.
  #[must_use]
  pub fn with_hint(mut self, hint: impl Into<String>) -> Self {
    self.hint = Some(hint.into());
    self
  }

  /// Attaches a context line.
  #[must_use]
  pub fn with_context(mut self, context: impl Into<String>) -> Self {
    self.context = Some(context.into());
    self
  }
}

impl fmt::Display for Diag {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(&self.message)
  }
}

/// One failure crossing the interpreter boundary.
#[derive(Debug, Error)]
pub enum Error {
  /// Lexical or syntactic failure from the shared SQL scanner.
  #[error(transparent)]
  Parse(#[from] ParseError),

  /// A raised condition or host error carrying PostgreSQL diagnostics.
  #[error("{}", .0.message)]
  Diag(Box<Diag>),

  /// `COMMIT` or `ROLLBACK` was reached where PostgreSQL forbids it.
  #[error("invalid transaction termination")]
  InvalidTxnTermination,

  /// The compiler reached a construct this crate does not implement.
  #[error("feature not supported: {0}")]
  Unsupported(&'static str),

  /// The compiler or interpreter found an inconsistent internal state.
  #[error("internal error: {0}")]
  Internal(&'static str),

  /// A variable name did not resolve in the current scope.
  #[error("variable \"{0}\" does not exist")]
  UndefinedVar(String),

  /// Two variables with the same name were declared in one scope.
  #[error("duplicate declaration of variable \"{0}\"")]
  DuplicateVar(String),

  /// An `EXIT` or `CONTINUE` label has no target.
  #[error("label \"{0}\" does not exist")]
  UndefinedLabel(String),

  /// A value did not have the shape the statement required.
  #[error("datatype mismatch: {0}")]
  TypeMismatch(String),

  /// An argument list or parameter mode is invalid.
  #[error("invalid parameter value: {0}")]
  InvalidParam(String),

  /// Integer division or modulo by zero.
  #[error("division by zero")]
  DivisionByZero,

  /// A nested block or call exceeded the configured recursion limit.
  #[error("stack depth limit exceeded")]
  DepthLimit,
}

impl Error {
  /// Builds a raised condition with no extra fields.
  pub fn raise(sqlstate: impl Into<String>, message: impl Into<String>) -> Self {
    Self::Diag(Box::new(Diag::new(sqlstate, message)))
  }

  /// Builds an error carrying a complete diagnostic.
  pub fn from_diag(diag: Diag) -> Self {
    Self::Diag(Box::new(diag))
  }

  /// PostgreSQL SQLSTATE for this failure.
  pub fn sqlstate(&self) -> &str {
    match self {
      Self::Parse(error) => error.sqlstate(),
      Self::Diag(diag) => &diag.sqlstate,
      Self::InvalidTxnTermination => SQLSTATE_INVALID_TRANSACTION_TERMINATION,
      Self::Unsupported(_) => SQLSTATE_FEATURE_NOT_SUPPORTED,
      Self::Internal(_) => SQLSTATE_IN_FAILED_TXN,
      Self::UndefinedVar(_) | Self::DuplicateVar(_) => SQLSTATE_UNDEFINED_TABLE,
      Self::UndefinedLabel(_) => SQLSTATE_SYNTAX_ERROR,
      Self::TypeMismatch(_) => SQLSTATE_DATATYPE_MISMATCH,
      Self::InvalidParam(_) => SQLSTATE_INVALID_PARAMETER_VALUE,
      Self::DivisionByZero => SQLSTATE_DIVISION_BY_ZERO,
      Self::DepthLimit => SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
    }
  }

  /// Copies this failure into the diagnostic shape handlers inspect.
  pub fn to_diag(&self) -> Diag {
    match self {
      Self::Diag(diag) => diag.as_ref().clone(),
      other => Diag::new(
        other.sqlstate(),
        match other {
          Self::Parse(error) => error.message.clone(),
          Self::InvalidTxnTermination => "invalid transaction termination".to_owned(),
          Self::TypeMismatch(message) => message.clone(),
          Self::Unsupported(message) => format!("feature not supported: {message}"),
          Self::Internal(message) => format!("internal error: {message}"),
          Self::UndefinedVar(name) => format!("variable \"{name}\" does not exist"),
          Self::DuplicateVar(name) => format!("duplicate declaration of variable \"{name}\""),
          Self::UndefinedLabel(name) => format!("label \"{name}\" does not exist"),
          Self::InvalidParam(message) => format!("invalid parameter value: {message}"),
          Self::DivisionByZero => "division by zero".to_owned(),
          Self::DepthLimit => "stack depth limit exceeded".to_owned(),
          Self::Diag(_) => return Diag::default(),
        },
      ),
    }
  }
}

/// Whether a SQLSTATE is a transaction-failure class (`25xxx`).
///
/// `EXCEPTION` handling must clear `25P02` before the handler runs; the host
/// uses this predicate to decide whether a savepoint rollback is required.
#[inline]
pub fn is_txn_failure(sqlstate: &str) -> bool {
  sqlstate.starts_with("25")
}

/// Maps a PL/pgSQL condition name to its SQLSTATE.
///
/// `None` means the name is not a known condition; `OTHERS` is handled by the
/// caller because it matches every class.
pub fn condition_sqlstate(name: &str) -> Option<&'static str> {
  const CONDITION_LI: &[(&str, &str)] = &[
    ("raise_exception", SQLSTATE_RAISE_EXCEPTION),
    ("no_data_found", SQLSTATE_NO_DATA_FOUND),
    ("too_many_rows", SQLSTATE_TOO_MANY_ROWS),
    ("assert_failure", SQLSTATE_ASSERT_FAILURE),
    ("query_canceled", "57014"),
    ("null_value_not_allowed", SQLSTATE_NULL_VALUE_NOT_ALLOWED),
    (
      "string_data_right_truncation",
      SQLSTATE_STRING_DATA_RIGHT_TRUNCATION,
    ),
    ("case_not_found", SQLSTATE_CASE_NOT_FOUND),
    ("undefined_table", SQLSTATE_UNDEFINED_TABLE),
    ("undefined_function", SQLSTATE_UNDEFINED_FUNCTION),
    ("undefined_column", SQLSTATE_UNDEFINED_COLUMN),
    ("datatype_mismatch", SQLSTATE_DATATYPE_MISMATCH),
    ("division_by_zero", SQLSTATE_DIVISION_BY_ZERO),
    ("invalid_parameter_value", SQLSTATE_INVALID_PARAMETER_VALUE),
    (
      "invalid_transaction_termination",
      SQLSTATE_INVALID_TRANSACTION_TERMINATION,
    ),
    ("unique_violation", "23505"),
    ("foreign_key_violation", "23503"),
    ("not_null_violation", "23502"),
    ("check_violation", "23514"),
    ("exclusion_violation", "23P01"),
    ("invalid_text_representation", "22P02"),
    ("numeric_value_out_of_range", "22003"),
    ("object_not_in_prerequisite_state", "55000"),
    ("lock_not_available", "55P03"),
    ("deadlock_detected", "40P01"),
    ("serialization_failure", "40001"),
    ("duplicate_cursor", SQLSTATE_DUPLICATE_CURSOR),
    ("invalid_cursor_name", SQLSTATE_INVALID_CURSOR_NAME),
    ("in_failed_sql_transaction", SQLSTATE_IN_FAILED_TXN),
  ];
  CONDITION_LI
    .iter()
    .find(|(condition, _)| name.eq_ignore_ascii_case(condition))
    .map(|(_, sqlstate)| *sqlstate)
}

/// Whether a handled condition matches a raised SQLSTATE.
///
/// A condition may name a full SQLSTATE or a two-character class prefix.
#[inline]
pub fn sqlstate_match(condition: &str, raised: &str) -> bool {
  condition == raised || (condition.len() == 2 && raised.starts_with(condition))
}

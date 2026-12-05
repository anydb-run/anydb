//! Structured expression errors with SQLSTATE classification.

use core::result;

use anydb_base::{
  SQLSTATE_DATA_EXCEPTION, SQLSTATE_DATATYPE_MISMATCH, SQLSTATE_DIVISION_BY_ZERO,
  SQLSTATE_INVALID_DATETIME_FORMAT, SQLSTATE_INVALID_PARAMETER_VALUE,
  SQLSTATE_INVALID_REGULAR_EXPRESSION, SQLSTATE_INVALID_TEXT_REPRESENTATION,
  SQLSTATE_NUMERIC_OUT_OF_RANGE, SQLSTATE_UNDEFINED_FUNCTION,
};
use anydb_fts_core::TsError;
use thiserror::Error;

/// Result alias carrying [`enum@Error`].
pub type Result<T> = result::Result<T, Error>;

/// Failure raised while compiling or evaluating an expression.
#[derive(Debug, Error)]
pub enum Error {
  /// A numeric result does not fit the declared integer width.
  #[error("numeric value out of range: {0}")]
  NumericOutOfRange(&'static str),

  /// A divisor or modulus evaluated to zero.
  #[error("division by zero")]
  DivisionByZero,

  /// A numeric literal or operation produced no valid value.
  #[error("invalid numeric value: {0}")]
  NumericInvalid(&'static str),

  /// Text does not parse as the requested SQL type.
  #[error("invalid text representation for type {ty}: \"{value}\"")]
  InvalidText {
    /// Target SQL type name.
    ty: &'static str,
    /// Rejected input text.
    value: String,
  },

  /// No operator overload accepts the two operand types.
  #[error("no operator matches the given operand types: {left} {op} {right}")]
  MissingOperator {
    /// Left operand type name.
    left: &'static str,
    /// Operator spelling.
    op: &'static str,
    /// Right operand type name.
    right: &'static str,
  },

  /// Two operands carry incompatible types.
  #[error("datatype mismatch: expected {expected}, got {actual}")]
  TypeMismatch {
    /// Type required by the operator.
    expected: &'static str,
    /// Type produced by the operand.
    actual: &'static str,
  },

  /// A cast is not allowed at the requested context.
  #[error("cannot cast {from} to {to}")]
  InvalidCast {
    /// Source type name.
    from: &'static str,
    /// Target type name.
    to: &'static str,
  },

  /// An expression index does not point at a node.
  #[error("expression node out of range: {0}")]
  BadExprId(u32),

  /// A column slot does not exist in the evaluation context.
  #[error("column index out of range: {0}")]
  BadColumn(u32),

  /// A parameter slot does not exist in the evaluation context.
  #[error("parameter index out of range: {0}")]
  BadParam(u32),

  /// A function received the wrong number of arguments.
  #[error("function {name} expects {expected} arguments, got {actual}")]
  ArgLen {
    /// SQL function name.
    name: &'static str,
    /// Required argument count.
    expected: usize,
    /// Supplied argument count.
    actual: usize,
  },

  /// An argument value violates the function contract.
  #[error("invalid argument: {0}")]
  InvalidArgument(&'static str),

  /// The evaluator stack exceeded its fixed depth.
  #[error("expression nesting exceeds {0} frames")]
  StackOverflow(usize),

  /// A user-supplied regular expression failed to compile or match.
  #[error("invalid regular expression: {0}")]
  Regex(#[from] regex::Error),

  /// A user-supplied advanced regular expression failed.
  #[error("invalid regular expression: {0}")]
  FancyRegex(#[from] fancy_regex::Error),

  /// A JSON document is malformed or has the wrong shape.
  #[error("invalid json: {0}")]
  Json(&'static str),

  /// A calendar or time-zone conversion failed.
  #[error("datetime: {0}")]
  Time(#[from] jiff::Error),

  /// A shared batch or datum contract was violated.
  #[error(transparent)]
  Base(#[from] anydb_base::Error),

  /// A full-text search vector or query literal was invalid.
  #[error(transparent)]
  Ts(#[from] TsError),

  /// A tuple codec or vector kernel contract was violated.
  #[error(transparent)]
  Tuple(#[from] anydb_tuple::Error),
}

impl Error {
  /// SQLSTATE code exposed to the server layer, which maps it to the active
  /// dialect's message text.
  pub const fn sqlstate(&self) -> &'static str {
    match self {
      Self::NumericOutOfRange(_) => SQLSTATE_NUMERIC_OUT_OF_RANGE,
      Self::DivisionByZero => SQLSTATE_DIVISION_BY_ZERO,
      Self::NumericInvalid(_) | Self::InvalidText { .. } => SQLSTATE_INVALID_TEXT_REPRESENTATION,
      Self::MissingOperator { .. } => SQLSTATE_UNDEFINED_FUNCTION,
      Self::TypeMismatch { .. } | Self::InvalidCast { .. } => SQLSTATE_DATATYPE_MISMATCH,
      Self::BadExprId(_) | Self::BadColumn(_) | Self::BadParam(_) | Self::ArgLen { .. } => {
        SQLSTATE_INVALID_PARAMETER_VALUE
      }
      Self::InvalidArgument(_) | Self::StackOverflow(_) => SQLSTATE_INVALID_PARAMETER_VALUE,
      Self::Regex(_) | Self::FancyRegex(_) => SQLSTATE_INVALID_REGULAR_EXPRESSION,
      Self::Json(_) | Self::Ts(_) => SQLSTATE_INVALID_TEXT_REPRESENTATION,
      Self::Time(_) => SQLSTATE_INVALID_DATETIME_FORMAT,
      Self::Tuple(_) => SQLSTATE_DATA_EXCEPTION,
      Self::Base(error) => error.sqlstate(),
    }
  }
}

impl From<anydb_int::ExtIntError> for Error {
  fn from(error: anydb_int::ExtIntError) -> Self {
    use anydb_int::ExtIntError;
    match error {
      ExtIntError::DivisionByZero => Self::DivisionByZero,
      ExtIntError::InvalidInput => Self::NumericInvalid("invalid integer text"),
      ExtIntError::OutOfRange | ExtIntError::BufferTooSmall => {
        Self::NumericOutOfRange("integer operation")
      }
    }
  }
}

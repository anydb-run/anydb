//! Structured expression errors with SQLSTATE classification.

use core::{fmt, mem::size_of, result};

use anydb_base::{
  SQLSTATE_DATA_EXCEPTION, SQLSTATE_DATATYPE_MISMATCH, SQLSTATE_DIVISION_BY_ZERO,
  SQLSTATE_INVALID_DATETIME_FORMAT, SQLSTATE_INVALID_PARAMETER_VALUE,
  SQLSTATE_INVALID_REGULAR_EXPRESSION, SQLSTATE_INVALID_TEXT_REPRESENTATION,
  SQLSTATE_NUMERIC_OUT_OF_RANGE, SQLSTATE_SUBSTRING_ERROR, SQLSTATE_UNDEFINED_FUNCTION,
};
use anydb_int::ExtIntError;
use fts_kernel::TsError;
use thiserror::Error;

/// Result alias carrying [`enum@Error`].
pub type Result<T> = result::Result<T, Error>;

/// Detail of an operand type mismatch.
#[derive(Debug)]
pub struct TypeMismatchData {
  /// Type required by the operator.
  pub expected: &'static str,
  /// Type produced by the operand.
  pub actual: &'static str,
}

impl fmt::Display for TypeMismatchData {
  fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(out, "expected {}, got {}", self.expected, self.actual)
  }
}

/// Detail of one rejected cast.
#[derive(Debug)]
pub struct CastPairData {
  /// Source type name.
  pub from: &'static str,
  /// Target type name.
  pub to: &'static str,
}

impl fmt::Display for CastPairData {
  fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(out, "{} to {}", self.from, self.to)
  }
}

/// Detail of a function argument-count failure.
#[derive(Debug)]
pub struct ArgLenData {
  /// SQL function name.
  pub name: &'static str,
  /// Required argument count.
  pub expected: usize,
  /// Supplied argument count.
  pub actual: usize,
}

impl fmt::Display for ArgLenData {
  fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(
      out,
      "{} expects {} arguments, got {}",
      self.name, self.expected, self.actual
    )
  }
}

/// Detail of a text-to-type conversion failure.
#[derive(Debug)]
pub struct InvalidTextData {
  /// Target SQL type name.
  pub ty: &'static str,
  /// Rejected input text.
  pub value: String,
}

impl fmt::Display for InvalidTextData {
  fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(out, "{}: \"{}\"", self.ty, self.value)
  }
}

/// Detail of an operator overload failure.
#[derive(Debug)]
pub struct MissingOperatorData {
  /// Left operand type name.
  pub left: &'static str,
  /// Operator spelling.
  pub op: &'static str,
  /// Right operand type name.
  pub right: &'static str,
}

impl fmt::Display for MissingOperatorData {
  fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(out, "{} {} {}", self.left, self.op, self.right)
  }
}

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
  #[error("invalid input syntax for type {0}")]
  InvalidText(Box<InvalidTextData>),

  /// No operator overload accepts the two operand types.
  #[error("no operator matches the given operand types: {0}")]
  MissingOperator(Box<MissingOperatorData>),

  /// Two operands carry incompatible types.
  #[error("datatype mismatch: {0}")]
  TypeMismatch(Box<TypeMismatchData>),

  /// A cast is not allowed at the requested context.
  #[error("cannot cast {0}")]
  InvalidCast(Box<CastPairData>),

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
  #[error("function {0}")]
  ArgLen(Box<ArgLenData>),

  /// A substring request carried a negative length.
  #[error("negative substring length not allowed")]
  NegativeSubstringLen,

  /// An argument value violates the function contract.
  #[error("invalid argument: {0}")]
  InvalidArgument(&'static str),

  /// The evaluator stack exceeded its fixed depth.
  #[error("expression nesting exceeds {0} frames")]
  StackOverflow(usize),

  /// A user-supplied regular expression failed to compile or match.
  #[error("invalid regular expression: {0}")]
  Regex(Box<regex::Error>),

  /// A user-supplied advanced regular expression failed.
  #[error("invalid regular expression: {0}")]
  FancyRegex(Box<fancy_regex::Error>),

  /// A JSON document is malformed or has the wrong shape.
  #[error("invalid json: {0}")]
  Json(&'static str),

  /// A calendar or time-zone conversion failed.
  #[error("datetime: {0}")]
  Time(Box<jiff::Error>),

  /// A shared batch or datum contract was violated.
  #[error(transparent)]
  Base(Box<anydb_base::Error>),

  /// A full-text search vector or query literal was invalid.
  #[error(transparent)]
  Ts(Box<TsError>),

  /// A tuple codec or vector kernel contract was violated.
  #[error(transparent)]
  Tuple(Box<anydb_tuple::Error>),
}

impl From<regex::Error> for Error {
  fn from(error: regex::Error) -> Self {
    Self::Regex(Box::new(error))
  }
}

impl From<fancy_regex::Error> for Error {
  fn from(error: fancy_regex::Error) -> Self {
    Self::FancyRegex(Box::new(error))
  }
}

impl From<jiff::Error> for Error {
  fn from(error: jiff::Error) -> Self {
    Self::Time(Box::new(error))
  }
}

impl From<anydb_base::Error> for Error {
  fn from(error: anydb_base::Error) -> Self {
    Self::Base(Box::new(error))
  }
}

impl From<TsError> for Error {
  fn from(error: TsError) -> Self {
    Self::Ts(Box::new(error))
  }
}

impl From<anydb_tuple::Error> for Error {
  fn from(error: anydb_tuple::Error) -> Self {
    Self::Tuple(Box::new(error))
  }
}

// Keep the hot error value within 32 bytes (half a 64-byte cache line): cold
// external errors and large report payloads are boxed above.
const _: () = assert!(size_of::<Error>() <= 32);

impl Error {
  /// SQLSTATE code exposed to the server layer, which maps it to the active
  /// dialect's message text.
  pub const fn sqlstate(&self) -> &'static str {
    match self {
      Self::NumericOutOfRange(_) => SQLSTATE_NUMERIC_OUT_OF_RANGE,
      Self::DivisionByZero => SQLSTATE_DIVISION_BY_ZERO,
      Self::NumericInvalid(_) | Self::InvalidText(_) => SQLSTATE_INVALID_TEXT_REPRESENTATION,
      Self::MissingOperator(_) => SQLSTATE_UNDEFINED_FUNCTION,
      Self::TypeMismatch(_) | Self::InvalidCast(_) => SQLSTATE_DATATYPE_MISMATCH,
      Self::BadExprId(_) | Self::BadColumn(_) | Self::BadParam(_) | Self::ArgLen(_) => {
        SQLSTATE_INVALID_PARAMETER_VALUE
      }
      Self::NegativeSubstringLen => SQLSTATE_SUBSTRING_ERROR,
      Self::InvalidArgument(_) | Self::StackOverflow(_) => SQLSTATE_INVALID_PARAMETER_VALUE,
      Self::Regex(_) | Self::FancyRegex(_) => SQLSTATE_INVALID_REGULAR_EXPRESSION,
      Self::Json(_) | Self::Ts(_) => SQLSTATE_INVALID_TEXT_REPRESENTATION,
      Self::Time(_) => SQLSTATE_INVALID_DATETIME_FORMAT,
      Self::Tuple(_) => SQLSTATE_DATA_EXCEPTION,
      Self::Base(error) => error.sqlstate(),
    }
  }
}

impl From<ExtIntError> for Error {
  fn from(error: ExtIntError) -> Self {
    match error {
      ExtIntError::DivisionByZero => Self::DivisionByZero,
      ExtIntError::InvalidInput => Self::NumericInvalid("invalid integer text"),
      ExtIntError::OutOfRange | ExtIntError::BufferTooSmall => {
        Self::NumericOutOfRange("integer operation")
      }
    }
  }
}

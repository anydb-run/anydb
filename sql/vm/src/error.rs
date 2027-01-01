use std::result;

use hipstr::LocalHipStr;
use thiserror::Error;

use crate::diagnostic::{Diagnostic, SqlState};

/// Failure of one procedural routine execution.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum Error {
  /// A referenced variable is not declared in any active frame.
  #[error("undefined variable `{0}`")]
  UndefinedVar(LocalHipStr<'static>),
  /// A frame already declares a variable with this name.
  #[error("duplicate variable `{0}`")]
  DuplicateVar(LocalHipStr<'static>),
  /// An assignment targeted a constant variable.
  #[error("cannot assign to constant `{0}`")]
  ConstantVar(LocalHipStr<'static>),
  /// A cursor with the requested name is not open.
  #[error("undefined cursor `{0}`")]
  UndefinedCursor(LocalHipStr<'static>),
  /// A cursor with the requested name is already open.
  #[error("cursor `{0}` is already open")]
  CursorAlreadyOpen(LocalHipStr<'static>),
  /// A fetched row does not match the number of `INTO` targets.
  #[error("cursor row width {got} does not match target width {want}")]
  RowWidth {
    /// Width returned by the host cursor.
    got: usize,
    /// Number of `INTO` targets.
    want: usize,
  },
  /// A labelled control statement names a loop or block that is not active.
  #[error("undefined label `{0}`")]
  UndefinedLabel(LocalHipStr<'static>),
  /// `EXIT` or `CONTINUE` escaped the routine without entering a loop.
  #[error("loop control used outside a loop")]
  ControlOutsideLoop,
  /// A `FOR` bound evaluated to SQL `NULL`.
  #[error("null value not allowed for a loop bound")]
  NullBound,
  /// `RAISE` propagated an application condition.
  #[error("raised exception {0}")]
  Raised(Box<Diagnostic>),
  /// The host reported a database error.
  #[error("host error {0}")]
  Host(Box<Diagnostic>),
  /// A condition expression did not evaluate to `bool` or `NULL`.
  #[error("expected a boolean condition")]
  NotBoolean,
  /// An expression mixed operands of different types.
  #[error("type mismatch")]
  TypeMismatch,
  /// A checked integer operation overflowed its width.
  #[error("integer overflow")]
  Overflow,
  /// The right operand of division or remainder was zero.
  #[error("division by zero")]
  DivisionByZero,
  /// A value cannot be represented by the VM's loop counter.
  #[error("value out of range")]
  ValueOutOfRange,
  /// The routine nests deeper than the configured stack budget.
  #[error("stack depth limit exceeded")]
  DepthLimit,
  /// The routine exhausted its statement budget.
  #[error("instruction budget exceeded")]
  InstructionLimit,
  /// The routine produced more result rows than the output budget allows.
  #[error("output row budget exceeded")]
  OutputLimit,
  /// A cooperating caller cancelled the routine.
  #[error("operation canceled")]
  Canceled,
  /// A composite variable was read where one scalar is required.
  #[error("composite value cannot be used as a scalar")]
  NotScalar,
  /// An addressed routine place does not exist on the current value.
  #[error("invalid assignment target")]
  BadPlace,
  /// A host expression was evaluated without an async host.
  #[error("host expression requires the asynchronous host")]
  HostExprNeedsHost,
  /// A strict `INTO` statement returned no row.
  #[error("INTO clause returned no row")]
  NoDataFound,
  /// A non-strict `INTO` statement returned more than one row.
  #[error("INTO clause returned more than one row")]
  TooManyRows,
  /// A named condition is not declared in the routine.
  #[error("undefined condition `{0}`")]
  UndefinedCondition(LocalHipStr<'static>),
  /// `GET STACKED DIAGNOSTICS` or bare `RAISE` ran outside an active exception handler.
  #[error("stacked diagnostics or bare RAISE cannot be used outside an exception handler")]
  StackedWithoutHandler,
  /// A `NOT NULL` variable was assigned SQL `NULL`.
  #[error("null value not allowed in variable `{0}`")]
  NullValueNotAllowed(LocalHipStr<'static>),
  /// A `RAISE ... USING ERRCODE` value is not a five-character SQLSTATE.
  #[error("invalid SQLSTATE `{0}`")]
  InvalidSqlState(LocalHipStr<'static>),
  /// A `RAISE` format string placeholder count does not match its argument count.
  #[error("RAISE format placeholder count does not match argument count")]
  InvalidRaiseFormat,
  /// An internal VM invariant failed.
  #[error("internal VM error: {0}")]
  Internal(&'static str),
}

impl Error {
  /// Returns the SQLSTATE carried by the condition, if any.
  pub fn sqlstate(&self) -> Option<SqlState> {
    Some(match self {
      Self::UndefinedVar(_) => SqlState::UNDEFINED_COLUMN,
      Self::DuplicateVar(_) => SqlState::DUPLICATE_COLUMN,
      Self::ConstantVar(_) => SqlState::INVALID_OBJECT_DEFINITION,
      Self::UndefinedCursor(_) => SqlState::UNDEFINED_CURSOR,
      Self::CursorAlreadyOpen(_) => SqlState::DUPLICATE_CURSOR,
      Self::RowWidth { .. } | Self::TypeMismatch | Self::NotBoolean => SqlState::DATATYPE_MISMATCH,
      Self::UndefinedLabel(_) | Self::ControlOutsideLoop => SqlState::SYNTAX_ERROR,
      Self::NullBound => SqlState::NULL_VALUE_NOT_ALLOWED,
      Self::DivisionByZero => SqlState::DIVISION_BY_ZERO,
      Self::Overflow | Self::ValueOutOfRange => SqlState::NUMERIC_OUT_OF_RANGE,
      Self::DepthLimit => SqlState::STACK_DEPTH_EXCEEDED,
      Self::InstructionLimit | Self::OutputLimit => SqlState::PROGRAM_LIMIT_EXCEEDED,
      Self::Canceled => SqlState::QUERY_CANCELED,
      Self::Raised(diag) | Self::Host(diag) => diag.sqlstate,
      Self::NotScalar | Self::BadPlace => SqlState::DATATYPE_MISMATCH,
      Self::HostExprNeedsHost => SqlState::FEATURE_NOT_SUPPORTED,
      Self::NoDataFound => SqlState::NO_DATA_FOUND,
      Self::TooManyRows => SqlState::TOO_MANY_ROWS,
      Self::UndefinedCondition(_) => SqlState::UNDEFINED_OBJECT,
      Self::StackedWithoutHandler => SqlState::STACKED_DIAGNOSTICS_ACCESSED_WITHOUT_ACTIVE_HANDLER,
      Self::NullValueNotAllowed(_) => SqlState::NULL_VALUE_NOT_ALLOWED,
      Self::InvalidSqlState(_) => SqlState::INVALID_PARAMETER_VALUE,
      Self::InvalidRaiseFormat => SqlState::SYNTAX_ERROR,
      Self::Internal(_) => SqlState::UNKNOWN,
    })
  }

  /// Creates a host-originated error from a diagnostic.
  pub fn host(diagnostic: Diagnostic) -> Self {
    Self::Host(Box::new(diagnostic))
  }

  /// Creates an application error from a diagnostic.
  pub fn raised(diagnostic: Diagnostic) -> Self {
    Self::Raised(Box::new(diagnostic))
  }
}

pub type Result<T> = result::Result<T, Error>;

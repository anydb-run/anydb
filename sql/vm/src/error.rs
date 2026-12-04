use std::result;

use thiserror::Error;

use crate::diagnostic::Diagnostic;

/// Failure of one procedural routine execution.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum Error {
  /// A referenced variable is not declared in any active frame.
  #[error("undefined variable `{0}`")]
  UndefinedVar(String),
  /// A frame already declares a variable with this name.
  #[error("duplicate variable `{0}`")]
  DuplicateVar(String),
  /// An assignment targeted a constant variable.
  #[error("cannot assign to constant `{0}`")]
  ConstantVar(String),
  /// The scope has no active frame; this indicates a VM bug.
  #[error("variable scope has no active frame")]
  NoScopeFrame,
  /// A cursor with the requested name is not open.
  #[error("undefined cursor `{0}`")]
  UndefinedCursor(String),
  /// A cursor with the requested name is already open.
  #[error("cursor `{0}` is already open")]
  CursorAlreadyOpen(String),
  /// A fetched row does not match the number of `INTO` targets.
  #[error("cursor row width {got} does not match target width {want}")]
  RowWidth {
    /// Width returned by the host cursor.
    got: usize,
    /// Number of `INTO` targets.
    want: usize,
  },
  /// A labelled control statement names a loop that is not active.
  #[error("undefined loop label `{0}`")]
  UndefinedLabel(String),
  /// `EXIT` or `CONTINUE` escaped the routine without entering a loop.
  #[error("loop control used outside a loop")]
  ControlOutsideLoop,
  /// A condition raised by the routine body was not caught by any handler.
  #[error("unhandled exception {sqlstate}: {message}")]
  Unhandled {
    /// SQLSTATE of the condition.
    sqlstate: String,
    /// Message text.
    message: String,
  },
  /// `RAISE` propagated an application condition.
  #[error("raised exception {0}")]
  Raised(Diagnostic),
  /// The host reported a database error.
  #[error("host error {0}")]
  Host(Diagnostic),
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
}

impl Error {
  /// Returns the SQLSTATE carried by the condition, if any.
  pub fn sqlstate(&self) -> Option<&str> {
    match self {
      Self::Unhandled { sqlstate, .. } => Some(sqlstate),
      Self::Raised(diag) | Self::Host(diag) => Some(&diag.sqlstate),
      _ => None,
    }
  }

  /// Creates a host-originated error from a diagnostic.
  pub fn host(diagnostic: Diagnostic) -> Self {
    Self::Host(diagnostic)
  }
}

pub type Result<T> = result::Result<T, Error>;

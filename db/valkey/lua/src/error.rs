use core::result::Result as CoreResult;

use anydb_base::Error as BaseError;
use thiserror::Error;

/// Lua bytecode runtime failures.
#[derive(Debug, Error)]
pub enum Error {
  /// Engine-level cancellation or validation failure.
  #[error(transparent)]
  Base(#[from] BaseError),
  /// A script executed an invalid operation.
  #[error("lua runtime: {0}")]
  Runtime(&'static str),
  /// The instruction quota of one `EVAL` call is exhausted.
  #[error("lua instruction budget exhausted")]
  BudgetExhausted,
  /// The chunk declares more registers than the VM admits.
  #[error("lua stack exceeds the register limit")]
  StackOverflow,
  /// A register index is outside the chunk frame.
  #[error("lua register {0} is out of range")]
  Register(usize),
  /// A constant index is outside the chunk constant table.
  #[error("lua constant {0} is out of range")]
  Constant(usize),
}

/// Result alias for Lua operations.
pub type Result<T> = CoreResult<T, Error>;

//! Structured failures raised by the full-text kernel.

use thiserror::Error;

/// Full-text parsing or codec failure.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum TsError {
  /// Malformed `tsvector` or `tsquery` text literal.
  #[error("full-text syntax error: {0}")]
  Syntax(&'static str),
  /// Corrupt binary `tsvector` payload.
  #[error("corrupt full-text row: {0}")]
  Corrupt(&'static str),
  /// Value cannot be represented in the wire format without truncation.
  #[error("full-text value exceeds wire capacity: {0}")]
  Overflow(&'static str),
  /// Internal evaluator or codec invariant was violated.
  #[error("full-text internal state error: {0}")]
  Internal(&'static str),
}

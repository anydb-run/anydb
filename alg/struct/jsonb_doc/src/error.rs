//! Structured errors returned by binary JSONB validation, encoding, rendering, and mutation.

use thiserror::Error;

/// Error returned when parsing, validating, encoding, rendering, or mutating a JSONB document.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum JsonbError {
  /// Container nesting exceeded the configured depth limit (defaults to [`crate::MAX_JSON_DEPTH`]).
  #[error("jsonb maximum nesting depth exceeded")]
  DepthExceeded,
  /// Container element or entry count exceeded the 30-bit header limit (`COUNT_MASK`).
  #[error("jsonb container entry count exceeds 30-bit limit")]
  CountOverflow,
  /// Container payload offset exceeded the 29-bit `JEntry` limit (`OFF_MASK`).
  #[error("jsonb container payload exceeds 29-bit offset limit")]
  OffsetOverflow,
  /// Input UTF-8 JSON text could not be parsed.
  #[error("invalid json text: {0}")]
  InvalidText(&'static str),
  /// Binary JSONB bytes violated container layout or payload invariants.
  #[error("invalid binary jsonb container: {0}")]
  InvalidBinary(&'static str),
  /// Operation arguments violated path or mutation semantics.
  #[error("invalid jsonb parameter: {0}")]
  InvalidParameter(&'static str),
}

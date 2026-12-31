//! Structured error types returned by the IAM policy compiler.

use thiserror::Error;

/// Errors raised while parsing, validating, or compiling a policy JSON document.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum PolicyErr {
  /// Policy document exceeds the configured `max_bytes` limit.
  #[error("policy document exceeds {max_bytes} byte limit (got {len} bytes)")]
  TooLarge {
    /// Actual byte length of the input document.
    len: usize,
    /// Configured maximum allowed byte length.
    max_bytes: usize,
  },
  /// Policy JSON nesting exceeds the configured `max_depth` limit.
  #[error("policy JSON nesting exceeds limit of {max_depth}")]
  DepthExceeded {
    /// Configured maximum nesting depth.
    max_depth: usize,
  },
  /// Policy JSON syntax is malformed.
  #[error("malformed policy JSON syntax: {0}")]
  JsonSyntax(&'static str),
  /// A JSON object within the policy contains a duplicate key.
  #[error("duplicate key in policy JSON object: {0}")]
  DuplicateKey(String),
  /// Policy document violates required IAM statement structure or field types.
  #[error("invalid policy schema: {0}")]
  InvalidSchema(&'static str),
  /// Policy statement specifies an unsupported `Condition` operator.
  #[error("unsupported policy Condition operator: {0}")]
  UnsupportedCondition(String),
  /// Policy statement references an unsupported `Condition` key.
  #[error("unsupported policy Condition key: {0}")]
  UnsupportedConditionKey(String),
}

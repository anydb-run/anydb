//! Structured errors for trigger rule routing, outbox storage, and dispatch.

use thiserror::Error;

/// Compact structured trigger error (`<= 96` bytes).
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum TriggerErr {
  /// Invalid rule pattern or missing `#event` separator.
  #[error("invalid trigger rule: {0}")]
  InvalidRule(Box<str>),
  /// Underlying KV store error.
  #[error("trigger store error: {0}")]
  Store(Box<str>),
  /// JSON serialization or deserialization failure.
  #[error("trigger codec error: {0}")]
  Codec(Box<str>),
}

/// Convenience result alias for trigger calls.
pub type TriggerResult<T> = Result<T, TriggerErr>;

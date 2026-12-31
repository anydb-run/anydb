//! Structured errors for trigger rule routing, outbox storage, and dispatch.

use core::mem::size_of;

use thiserror::Error;

/// Compact structured trigger error (`<= 24` bytes).
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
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
  /// Outbox claim was superseded by lease takeover or generation mismatch.
  #[error("trigger claim fenced")]
  ClaimFenced,
  /// Operating-system CSPRNG was unavailable to draw a unique lease owner identifier.
  #[error("trigger csprng unavailable: {0}")]
  CsprngUnavailable(Box<str>),
}

/// Convenience result alias for trigger calls.
pub type TriggerResult<T> = Result<T, TriggerErr>;

const _: () = assert!(size_of::<TriggerErr>() <= 24);

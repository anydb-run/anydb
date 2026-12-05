//! Structured errors raised by usage accumulation, persistence and queries.

use core::result;

use anydb_base::Error as BaseError;
use thiserror::Error;

/// Result alias carrying [`Error`].
pub type Result<T> = result::Result<T, Error>;

/// Failure raised by the usage plane.
#[derive(Debug, Error)]
pub enum Error {
  /// A base-layer failure forwarded unchanged.
  #[error(transparent)]
  Base(#[from] BaseError),

  /// The worker-to-Infra usage ring is closed.
  #[error("usage channel is closed")]
  ChannelClosed,

  /// A persisted usage value is malformed.
  #[error("malformed usage value")]
  CorruptValue,

  /// A `/v1/usage` query parameter is present without a value.
  #[error("usage query parameter `{0}` requires a value")]
  MissingQueryValue(&'static str),

  /// A `/v1/usage` integer parameter is malformed.
  #[error("usage query parameter `{0}` is not a valid integer")]
  InvalidQueryInt(&'static str),

  /// A `/v1/usage` engine parameter names no supported engine.
  #[error("unknown usage engine")]
  UnknownEngine,

  /// A `/v1/usage` bucket parameter names no supported resolution.
  #[error("unknown usage bucket")]
  UnknownBucket,
}

impl From<Error> for BaseError {
  #[inline]
  fn from(error: Error) -> Self {
    match error {
      Error::Base(error) => error,
      Error::ChannelClosed => Self::Protocol("usage channel is closed"),
      Error::CorruptValue => Self::Codec("malformed usage value"),
      Error::MissingQueryValue(_)
      | Error::InvalidQueryInt(_)
      | Error::UnknownEngine
      | Error::UnknownBucket => Self::Protocol("invalid usage query"),
    }
  }
}

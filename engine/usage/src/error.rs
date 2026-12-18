//! Structured errors raised by usage accumulation, persistence and queries.

use core::result;

use anydb_base::{
  Error as BaseError, SQLSTATE_DATA_EXCEPTION, SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_IO_ERROR,
  SQLSTATE_PROGRAM_LIMIT_EXCEEDED, SQLSTATE_QUERY_CANCELED, SQLSTATE_SERIALIZATION_FAILURE,
  TimeoutKind,
};
use anydb_kv::KvError;
use thiserror::Error;

use crate::bucket::UsageTarget;

/// Result alias carrying [`Error`].
pub type Result<T> = result::Result<T, Error>;

/// Failure raised by the usage plane.
#[derive(Debug, Error)]
pub enum Error {
  /// A base-layer failure forwarded unchanged.
  #[error(transparent)]
  Base(#[from] BaseError),

  /// A TiKV client failure forwarded without losing its kind.
  #[error(transparent)]
  Kv(#[from] KvError),

  /// The worker-to-Infra usage ring is closed.
  #[error("usage channel is closed")]
  ChannelClosed,

  /// A non-persistent receiver cannot confirm a durable billing flush.
  #[error("usage flush requires a durable collector")]
  NotDurable,

  /// The worker-to-Infra usage ring is momentarily full.
  #[error("usage channel is full")]
  Full,

  /// A newer writer has already committed for this node.
  #[error("usage writer superseded by a newer boot of the same node")]
  StaleWriter,

  /// A source watermark or owner is invalid.
  #[error("invalid usage owner or unconfirmed interval")]
  InvalidUsage,

  /// A persisted usage value is malformed.
  #[error("malformed usage value")]
  CorruptValue,

  /// A deadline expired while draining, scanning or flushing.
  #[error("{0}")]
  Timeout(TimeoutKind),

  /// The caller aborted the operation through its cancellation token.
  #[error("usage operation canceled")]
  Canceled,

  /// The optimistic transaction lost every bounded CAS round.
  #[error("usage transaction conflicted after {attempt} attempts")]
  Conflict {
    /// Number of attempts already spent.
    attempt: u32,
  },

  /// A bounded rollup container reached its configured ceiling.
  #[error("usage capacity of {cap} entries exceeded")]
  Capacity {
    /// Configured capacity in entries.
    cap: usize,
  },

  /// No backend was attached for the requested keyspace.
  #[error("no usage backend for target {0:?}")]
  MissingTarget(UsageTarget),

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

impl Error {
  /// ISO SQLSTATE of this failure.
  #[must_use]
  pub const fn sqlstate(&self) -> &'static str {
    match self {
      Self::Base(inner) => inner.sqlstate(),
      Self::Kv(inner) => inner.sqlstate(),
      Self::Timeout(kind) => kind.sqlstate(),
      Self::Canceled => SQLSTATE_QUERY_CANCELED,
      Self::Conflict { .. } => SQLSTATE_SERIALIZATION_FAILURE,
      Self::Capacity { .. } | Self::Full => SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
      Self::ChannelClosed | Self::NotDurable | Self::StaleWriter => SQLSTATE_IO_ERROR,
      Self::CorruptValue => SQLSTATE_DATA_EXCEPTION,
      Self::InvalidUsage | Self::MissingTarget(_) => SQLSTATE_INVALID_PARAMETER_VALUE,
      Self::MissingQueryValue(_)
      | Self::InvalidQueryInt(_)
      | Self::UnknownEngine
      | Self::UnknownBucket => SQLSTATE_INVALID_PARAMETER_VALUE,
    }
  }

  /// Whether replaying the same operation may make progress.
  #[must_use]
  pub fn is_retryable(&self) -> bool {
    match self {
      Self::Kv(inner) => inner.is_retryable(),
      Self::Conflict { .. } | Self::Full => true,
      Self::Base(BaseError::Conflict | BaseError::Deadlock) => true,
      Self::Base(_)
      | Self::Timeout(_)
      | Self::Canceled
      | Self::Capacity { .. }
      | Self::MissingTarget(_)
      | Self::InvalidUsage
      | Self::ChannelClosed
      | Self::StaleWriter
      | Self::NotDurable
      | Self::CorruptValue
      | Self::MissingQueryValue(_)
      | Self::InvalidQueryInt(_)
      | Self::UnknownEngine
      | Self::UnknownBucket => false,
    }
  }

  /// Timeout kind carried by this failure, if any.
  #[must_use]
  pub fn timeout_kind(&self) -> Option<TimeoutKind> {
    match self {
      Self::Timeout(kind) => Some(*kind),
      Self::Kv(inner) => inner.timeout_kind(),
      Self::Base(BaseError::Timeout(kind)) => Some(*kind),
      _ => None,
    }
  }
}

impl From<Error> for BaseError {
  fn from(error: Error) -> Self {
    match error {
      Error::Base(error) => error,
      Error::Kv(error) => error.into(),
      Error::Timeout(kind) => Self::Timeout(kind),
      Error::Canceled => Self::Canceled,
      Error::Conflict { .. } => Self::Conflict,
      Error::Capacity { .. } | Error::Full => Self::LimitExceeded("usage capacity exceeded"),
      Error::InvalidUsage => Self::InvalidParameter("invalid usage owner or unconfirmed interval"),
      Error::MissingTarget(_) => Self::InvalidParameter("usage target has no backend"),
      Error::ChannelClosed => Self::Protocol("usage channel is closed"),
      Error::StaleWriter => Self::Protocol("usage writer superseded"),
      Error::NotDurable => Self::Protocol("usage flush requires a durable collector"),
      Error::CorruptValue => Self::Codec("malformed usage value"),
      Error::MissingQueryValue(_)
      | Error::InvalidQueryInt(_)
      | Error::UnknownEngine
      | Error::UnknownBucket => Self::Protocol("invalid usage query"),
    }
  }
}

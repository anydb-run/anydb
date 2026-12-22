//! Structured errors raised by raw usage accumulation and persistence.

use core::result;
use std::io;

use anydb_base::{
  Error as BaseError, SQLSTATE_DATA_EXCEPTION, SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_IO_ERROR,
  SQLSTATE_LOCK_NOT_AVAILABLE, SQLSTATE_PROGRAM_LIMIT_EXCEEDED, SQLSTATE_QUERY_CANCELED,
  SQLSTATE_SERIALIZATION_FAILURE, SQLSTATE_UNIQUE_VIOLATION, TimeoutKind,
};
use anydb_spi_kv::KvErr;
use thiserror::Error;

/// Result alias carrying [`Error`].
pub type Result<T> = result::Result<T, Error>;

/// Failure raised by the usage plane.
#[derive(Debug, Error)]
pub enum Error {
  /// A base-layer failure forwarded unchanged.
  #[error(transparent)]
  Base(#[from] BaseError),
  /// A KV storage failure forwarded without losing its kind.
  #[error(transparent)]
  Kv(#[from] KvErr),
  /// The worker-to-Infra usage ring is closed.
  #[error("usage channel is closed")]
  ChannelClosed,
  /// A non-persistent receiver cannot confirm a durable flush.
  #[error("usage flush requires a durable collector")]
  NotDurable,
  /// The worker-to-Infra usage ring is momentarily full.
  #[error("usage channel is full")]
  Full,
  /// A newer writer has already committed for this node.
  #[error("usage writer superseded by a newer boot of the same node")]
  StaleWriter,
  /// A source watermark or counter is invalid.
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
  /// A bounded usage container reached its configured ceiling.
  #[error("usage capacity of {cap} entries exceeded")]
  Capacity {
    /// Configured capacity in entries.
    cap: usize,
  },
  /// No backend was attached for the requested keyspace.
  #[error("no usage backend for target {0:?}")]
  MissingTarget(crate::UsageTarget),
}

impl Error {
  /// ISO SQLSTATE of this failure.
  #[must_use]
  pub const fn sqlstate(&self) -> &'static str {
    match self {
      Self::Base(inner) => inner.sqlstate(),
      Self::Kv(inner) => kv_err_sqlstate(inner),
      Self::Timeout(kind) => kind.sqlstate(),
      Self::Canceled => SQLSTATE_QUERY_CANCELED,
      Self::Conflict { .. } => SQLSTATE_SERIALIZATION_FAILURE,
      Self::Capacity { .. } | Self::Full => SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
      Self::ChannelClosed | Self::NotDurable | Self::StaleWriter => SQLSTATE_IO_ERROR,
      Self::CorruptValue => SQLSTATE_DATA_EXCEPTION,
      Self::InvalidUsage | Self::MissingTarget(_) => SQLSTATE_INVALID_PARAMETER_VALUE,
    }
  }

  /// Whether replaying the same operation may make progress.
  #[must_use]
  pub fn is_retryable(&self) -> bool {
    match self {
      Self::Kv(inner) => kv_err_is_retryable(inner),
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
      | Self::CorruptValue => false,
    }
  }

  /// Timeout kind carried by this failure, if any.
  #[must_use]
  pub fn timeout_kind(&self) -> Option<TimeoutKind> {
    match self {
      Self::Timeout(kind) => Some(*kind),
      Self::Kv(inner) => kv_err_timeout_kind(inner),
      Self::Base(BaseError::Timeout(kind)) => Some(*kind),
      _ => None,
    }
  }
}

const fn kv_err_sqlstate(err: &KvErr) -> &'static str {
  match err {
    KvErr::Conflict | KvErr::KeyNotFound => SQLSTATE_SERIALIZATION_FAILURE,
    KvErr::KeyLocked => SQLSTATE_LOCK_NOT_AVAILABLE,
    KvErr::LockTimeout => TimeoutKind::Lock.sqlstate(),
    KvErr::AlreadyExists => SQLSTATE_UNIQUE_VIOLATION,
    KvErr::KeyTooLarge | KvErr::InvalidRange => SQLSTATE_INVALID_PARAMETER_VALUE,
    KvErr::StaleEpoch { .. } | KvErr::Unavailable(_) | KvErr::Internal(_) | _ => SQLSTATE_IO_ERROR,
  }
}

const fn kv_err_is_retryable(err: &KvErr) -> bool {
  matches!(
    err,
    KvErr::Conflict
      | KvErr::KeyLocked
      | KvErr::KeyNotFound
      | KvErr::StaleEpoch { .. }
      | KvErr::Unavailable(_)
  )
}

const fn kv_err_timeout_kind(err: &KvErr) -> Option<TimeoutKind> {
  match err {
    KvErr::LockTimeout => Some(TimeoutKind::Lock),
    _ => None,
  }
}

fn kv_err_to_base(err: KvErr) -> BaseError {
  match err {
    KvErr::Conflict | KvErr::KeyLocked | KvErr::KeyNotFound | KvErr::AlreadyExists => {
      BaseError::Conflict
    }
    KvErr::LockTimeout => BaseError::Timeout(TimeoutKind::Lock),
    KvErr::KeyTooLarge | KvErr::InvalidRange => BaseError::KeyRange("invalid kv key or range"),
    KvErr::StaleEpoch { .. } => BaseError::Io(io::Error::other("stale storage epoch")),
    KvErr::Unavailable(msg) | KvErr::Internal(msg) => {
      BaseError::Io(io::Error::other(msg.into_string()))
    }
    other => BaseError::Io(io::Error::other(other.to_string())),
  }
}

impl From<Error> for BaseError {
  fn from(error: Error) -> Self {
    match error {
      Error::Base(error) => error,
      Error::Kv(error) => kv_err_to_base(error),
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
    }
  }
}

//! Failures raised by the cooperative flow layer.
//!
//! Lower layers keep their own rich errors; this type only carries what the
//! flow control path must distinguish: which deadline fired, whether the work
//! was cancelled or the peer closed, and whether retrying is still allowed.

use anydb_base::{
  Error as BaseError, SQLSTATE_PROGRAM_LIMIT_EXCEEDED, SQLSTATE_PROTOCOL_VIOLATION,
  SQLSTATE_QUERY_CANCELED, TimeoutKind,
};
use thiserror::Error;

/// Failure of a flow operation.
#[derive(Debug, Error)]
pub enum FlowError {
  /// A statement, transaction or lock deadline expired.
  #[error("{0}")]
  Timeout(TimeoutKind),
  /// Cooperative cancellation fired through [`hio::sync::AbortToken`].
  #[error("flow operation canceled")]
  Canceled,
  /// The peer closed the stream or one-shot channel.
  #[error("flow stream closed")]
  Closed,
  /// Every retry attempt and the configured attempt limit were used up.
  #[error("flow retry attempts exhausted")]
  RetryExhausted,
}

impl FlowError {
  /// Timeout kind carried by this error, if any.
  #[inline]
  pub const fn timeout_kind(&self) -> Option<TimeoutKind> {
    match self {
      Self::Timeout(kind) => Some(*kind),
      _ => None,
    }
  }

  /// PostgreSQL SQLSTATE this failure maps to.
  ///
  /// This is the single authoritative mapping every engine reuses instead of
  /// keeping its own copy.
  #[inline]
  pub const fn sqlstate(&self) -> &'static str {
    match self {
      Self::Timeout(kind) => kind.sqlstate(),
      Self::Canceled => SQLSTATE_QUERY_CANCELED,
      Self::Closed => SQLSTATE_PROTOCOL_VIOLATION,
      Self::RetryExhausted => SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
    }
  }

  /// Whether the same operation may be replayed after this failure.
  ///
  /// A cancellation is final and an exhausted retry budget needs a fresh
  /// policy. A timeout is also final: the deadline already fired, so replaying
  /// the same work under the same budget cannot make progress, matching
  /// [`anydb_base::Error::Timeout`] which callers never retry in place. Only a
  /// transiently closed stream may be reopened.
  #[inline]
  pub const fn is_retryable(&self) -> bool {
    matches!(self, Self::Closed)
  }
}

impl From<FlowError> for BaseError {
  fn from(err: FlowError) -> Self {
    match err {
      FlowError::Timeout(kind) => BaseError::Timeout(kind),
      // A cancellation is not a statement timeout: engines such as MariaDB map
      // the two to different error codes.
      FlowError::Canceled => BaseError::Canceled,
      FlowError::Closed => BaseError::Protocol("flow stream closed"),
      FlowError::RetryExhausted => BaseError::LimitExceeded("flow retry attempts exhausted"),
    }
  }
}

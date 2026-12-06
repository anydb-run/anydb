//! Failures raised by the cooperative flow layer.
//!
//! Lower layers keep their own rich errors; this type only carries what the
//! flow control path must distinguish: which deadline fired, whether the work
//! was cancelled or the peer closed, and whether retrying is still allowed.

use anydb_base::{
  Error as BaseError, SQLSTATE_INTERNAL_ERROR, SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
  SQLSTATE_PROTOCOL_VIOLATION, SQLSTATE_QUERY_CANCELED, TimeoutKind,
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
  /// A non-retryable storage or protocol failure.
  #[error("fatal flow failure: {0}")]
  Fatal(&'static str),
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
      Self::Fatal(_) => SQLSTATE_INTERNAL_ERROR,
    }
  }

  /// Whether the same operation may be replayed after this failure.
  ///
  /// A cancellation is final, an exhausted retry budget needs a fresh policy,
  /// and a fatal failure is an invariant break. Only an expired deadline with a
  /// renewed budget or a transiently closed stream can make progress again.
  #[inline]
  pub const fn is_retryable(&self) -> bool {
    matches!(self, Self::Timeout(_) | Self::Closed)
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
      // A fatal flow failure is an internal invariant break, not a wire
      // protocol violation.
      FlowError::Fatal(msg) => BaseError::Internal(msg),
    }
  }
}

//! Failures raised by the cooperative flow layer.
//!
//! Lower layers keep their own rich errors; this type only carries what the
//! flow control path must distinguish: which deadline fired, whether the work
//! was cancelled or the peer closed, and whether retrying is still allowed.

use std::io;

use anydb_base::{Error as BaseError, TimeoutKind};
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
  /// An error forwarded from the shared base layer.
  #[error(transparent)]
  Base(#[from] BaseError),
  /// An operating-system failure forwarded without losing its kind.
  #[error(transparent)]
  Io(#[from] io::Error),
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
}

impl From<FlowError> for BaseError {
  fn from(err: FlowError) -> Self {
    match err {
      FlowError::Timeout(kind) => BaseError::Timeout(kind),
      // PostgreSQL reports a user cancellation with the same SQLSTATE as a
      // statement timeout, so the frontend can reuse its cancel path.
      FlowError::Canceled => BaseError::Timeout(TimeoutKind::Statement),
      FlowError::Closed => BaseError::Protocol("flow stream closed"),
      FlowError::RetryExhausted => BaseError::LimitExceeded("flow retry attempts exhausted"),
      FlowError::Fatal(msg) => BaseError::Protocol(msg),
      FlowError::Base(inner) => inner,
      FlowError::Io(inner) => BaseError::Io(inner),
    }
  }
}

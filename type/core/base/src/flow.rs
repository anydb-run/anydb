//! Cooperative flow control shared by scans, coprocessor paging and the
//! executor: deadline-aware combinators, cancellation-aware budgets and failure
//! classification.
//!
//! Every primitive is single-core: cancellation uses [`hio_sync::AbortToken`]
//! and deadlines use [`hio_exec::timeout_at`]. No second synchronization
//! primitive or hand-rolled waiter list exists here.

use core::future::Future;
use std::time::Instant;

use hio_ctrl::{Guarded, GuardedOut};
use hio_sync::AbortToken;
use thiserror::Error;

use crate::{
  Error as BaseError, SQLSTATE_PROGRAM_LIMIT_EXCEEDED, SQLSTATE_PROTOCOL_VIOLATION,
  SQLSTATE_QUERY_CANCELED, TimeoutBudget, TimeoutKind,
};

/// Failures raised by the cooperative flow layer.
///
/// Lower layers keep their own rich errors; this type only carries what the
/// flow control path must distinguish: which deadline fired, whether the work
/// was cancelled or the peer closed, and whether retrying is still allowed.
#[derive(Debug, Error)]
pub enum FlowError {
  /// A statement, transaction or lock deadline expired.
  #[error("{0}")]
  Timeout(TimeoutKind),
  /// Cooperative cancellation fired through [`hio_sync::AbortToken`].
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
  /// [`crate::Error::Timeout`] which callers never retry in place. Only a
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

/// Polls `fut` once under `budget` and races it against cooperative abort via [`Guarded`].
///
/// The deadline kind is resolved when the future is built, so a timer that
/// fires from a clock ahead of `now` still reports a transaction or lock
/// timeout instead of degrading to a statement timeout. An already-expired
/// budget or already-aborted token fails before polling `fut`.
pub fn with_budget<'a, F: Future + 'a>(
  fut: F,
  budget: TimeoutBudget,
  now: Instant,
  abort: Option<&'a AbortToken>,
) -> impl Future<Output = Result<F::Output, FlowError>> + 'a {
  let precheck_err = precheck(budget, now, abort).err();
  let deadline = budget.earliest_deadline_kind();
  async move {
    if let Some(err) = precheck_err {
      return Err(err);
    }
    match Guarded::tagged(fut, abort, deadline).await {
      GuardedOut::Done(out) => Ok(out),
      GuardedOut::Aborted => Err(FlowError::Canceled),
      GuardedOut::Expired(kind) => Err(FlowError::Timeout(kind)),
    }
  }
}

/// Rejects an expired budget or an already-aborted token.
pub fn precheck(
  budget: TimeoutBudget,
  now: Instant,
  abort: Option<&AbortToken>,
) -> Result<(), FlowError> {
  if abort.is_some_and(AbortToken::is_aborted) {
    return Err(FlowError::Canceled);
  }
  match budget.expired_kind(now) {
    Some(kind) => Err(FlowError::Timeout(kind)),
    None => Ok(()),
  }
}

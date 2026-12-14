//! Joint statement-budget and abort cancellation for one storage round trip.
//!
//! The runtime is thread-per-core, so cancellation is a cooperative token and
//! a deadline is an absolute `Instant`. Both are raced against the operation
//! through `hio::select`, so an aborted or expired call stops at the next await
//! point instead of waiting for the backend to answer.

use core::{convert::Infallible, future::Future};
use std::time::Instant;

use hio::{Either, select, sync::AbortToken, time::sleep_until};

use crate::timeout::{TimeoutBudget, TimeoutKind};

/// Why a guarded operation did not return its own result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GuardedError<E> {
  /// The caller aborted the operation.
  Aborted,
  /// The statement budget expired.
  Expired(TimeoutKind),
  /// The operation itself failed.
  Inner(E),
}

impl<E> GuardedError<E> {
  /// Maps the operation error while preserving a cancellation.
  #[inline]
  pub fn map_inner<F>(self, f: impl FnOnce(E) -> F) -> GuardedError<F> {
    match self {
      Self::Aborted => GuardedError::Aborted,
      Self::Expired(kind) => GuardedError::Expired(kind),
      Self::Inner(error) => GuardedError::Inner(f(error)),
    }
  }
}

/// Waits for either the earliest budget deadline or the abort token.
///
/// The timeout kind is resolved before the wait, so a timer that fires from a
/// clock ahead of the caller cannot downgrade a transaction or lock deadline to
/// a statement timeout.
async fn cancel_signal(budget: TimeoutBudget, abort: &AbortToken) -> GuardedError<Infallible> {
  if abort.is_aborted() {
    return GuardedError::Aborted;
  }
  // An already expired transaction deadline is FATAL and wins even when an
  // earlier statement deadline also expired.
  if let Some(kind) = budget.expired_kind(Instant::now()) {
    return GuardedError::Expired(kind);
  }
  let Some((deadline, kind)) = budget.earliest_deadline_kind() else {
    abort.aborted().await;
    return GuardedError::Aborted;
  };
  if deadline <= Instant::now() {
    return GuardedError::Expired(kind);
  }
  match select(abort.aborted(), sleep_until(deadline)).await {
    Either::Left(()) => GuardedError::Aborted,
    Either::Right(()) => GuardedError::Expired(kind),
  }
}

/// Runs one fallible future under joint deadline and abort cancellation.
pub async fn guarded<T, E, F>(
  fut: F,
  budget: TimeoutBudget,
  abort: &AbortToken,
) -> Result<T, GuardedError<E>>
where
  F: Future<Output = Result<T, E>>,
{
  match select(fut, cancel_signal(budget, abort)).await {
    Either::Left(result) => result.map_err(GuardedError::Inner),
    Either::Right(cancel) => Err(cancel.map_inner(|never| match never {})),
  }
}

/// Waits for one unit future under joint deadline and abort cancellation.
pub async fn guarded_wait<F>(
  fut: F,
  budget: TimeoutBudget,
  abort: &AbortToken,
) -> Result<(), GuardedError<Infallible>>
where
  F: Future<Output = ()>,
{
  match select(fut, cancel_signal(budget, abort)).await {
    Either::Left(()) => Ok(()),
    Either::Right(cancel) => Err(cancel),
  }
}

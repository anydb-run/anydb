//! Joint statement-budget and abort cancellation for one storage round trip.
//!
//! The runtime is thread-per-core, so cancellation is a cooperative token and
//! a deadline is an absolute `Instant`. Both are raced against the operation
//! through `hio::select`, so an aborted or expired call stops at the next await
//! point instead of waiting for the backend to answer.

use core::{convert::Infallible, future::Future};
use std::time::Instant;

use hio::{Either, select, sync::AbortToken, time::sleep};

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

/// Waits for either the budget deadline or the abort token.
async fn cancel_signal(budget: TimeoutBudget, abort: &AbortToken) -> GuardedError<Infallible> {
  match budget.remaining_dur(Instant::now()) {
    Some(remaining) => match select(abort.aborted(), sleep(remaining)).await {
      Either::Left(()) => GuardedError::Aborted,
      Either::Right(()) => GuardedError::Expired(expired_kind(budget)),
    },
    None => {
      abort.aborted().await;
      GuardedError::Aborted
    }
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

/// Timeout kind of an already elapsed budget.
#[inline]
fn expired_kind(budget: TimeoutBudget) -> TimeoutKind {
  budget
    .expired_kind(Instant::now())
    .unwrap_or(TimeoutKind::Statement)
}

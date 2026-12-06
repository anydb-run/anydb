//! Bounded waiting shared by the sink, the collector and every store.
//!
//! The runtime is thread-per-core, so cancellation is a cooperative token and
//! a deadline is an absolute `Instant`. Both are raced against the operation
//! through `hio::select`, so an aborted or expired flush stops at the next
//! await point instead of waiting for the backend to answer.

use core::future::Future;
use std::time::Instant;

use anydb_base::{TimeoutBudget, TimeoutKind};
use hio::{Either, select, time::sleep_until};
use hio_sync::AbortToken;

use crate::error::{Error, Result};

/// Which boundary ended the race.
enum Boundary {
  /// The abort token fired.
  Abort,
  /// The earliest budget deadline elapsed.
  Deadline,
}

/// Fails immediately when the deadline already passed or the token aborted.
pub(crate) fn ensure_live(budget: TimeoutBudget, abort: &AbortToken) -> Result<()> {
  if abort.is_aborted() {
    return Err(Error::Canceled);
  }
  match budget.expired_kind(Instant::now()) {
    Some(kind) => Err(Error::Timeout(kind)),
    None => Ok(()),
  }
}

/// Runs one operation, racing it against the timeout budget and abort token.
///
/// A completed operation wins ties. A deadline or cancellation drops the
/// operation before returning the structured error.
pub(crate) async fn race<T, F>(budget: TimeoutBudget, abort: &AbortToken, fut: F) -> Result<T>
where
  F: Future<Output = T>,
{
  ensure_live(budget, abort)?;
  let Some(deadline) = budget.effective_deadline() else {
    return match select(fut, abort.aborted()).await {
      Either::Left(out) => Ok(out),
      Either::Right(()) => Err(Error::Canceled),
    };
  };
  let boundary = async {
    match select(abort.aborted(), sleep_until(deadline)).await {
      Either::Left(()) => Boundary::Abort,
      Either::Right(()) => Boundary::Deadline,
    }
  };
  match select(fut, boundary).await {
    Either::Left(out) => Ok(out),
    Either::Right(Boundary::Abort) => Err(Error::Canceled),
    Either::Right(Boundary::Deadline) => Err(Error::Timeout(expired_kind(budget))),
  }
}

/// Timeout kind of an already elapsed budget.
fn expired_kind(budget: TimeoutBudget) -> TimeoutKind {
  budget
    .expired_kind(Instant::now())
    .unwrap_or(TimeoutKind::Statement)
}

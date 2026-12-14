//! Bounded waiting shared by the sink, the collector and every store.
//!
//! The runtime is thread-per-core, so cancellation is a cooperative token and
//! a deadline is an absolute `Instant`. Both are raced against the operation
//! through `hio::select`, so an aborted or expired flush stops at the next
//! await point instead of waiting for the backend to answer.

use core::{convert::Infallible, future::Future};
use std::time::Instant;

use anydb_base::{GuardedError, TimeoutBudget, guarded};
use hio_sync::AbortToken;

use crate::error::{Error, Result};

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
/// The shared guarded race wins ties for the completed operation and drops the
/// operation on cancellation before returning the structured error.
pub(crate) async fn race<T, F>(budget: TimeoutBudget, abort: &AbortToken, fut: F) -> Result<T>
where
  F: Future<Output = T>,
{
  let fut = async { Ok::<T, Infallible>(fut.await) };
  match guarded(fut, budget, abort).await {
    Ok(out) => Ok(out),
    Err(GuardedError::Aborted) => Err(Error::Canceled),
    Err(GuardedError::Expired(kind)) => Err(Error::Timeout(kind)),
    Err(GuardedError::Inner(never)) => match never {},
  }
}

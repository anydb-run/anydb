//! Bounded waiting shared by the sink, the collector and every store.
//!
//! The runtime is thread-per-core, so cancellation is a cooperative token and
//! a deadline is an absolute `Instant`. Both are raced against the operation
//! through `hio::select`, so an aborted or expired flush stops at the next
//! await point instead of waiting for the backend to answer.

use core::{future::Future, pin::Pin};
use std::time::Instant;

use anydb_base::{ColdStack, TimeoutBudget, cold_stack};
use hio::{Either, select, sync::AbortToken, time::sleep_until};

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

/// Builds and boxes a cold future inside a non-inlined frame in debug builds.
#[inline(never)]
pub(crate) fn cold_fut<F, Fut>(make: F) -> ColdStack<Fut>
where
  F: FnOnce() -> Fut,
  Fut: Future,
{
  cold_stack(make())
}

/// Builds and heap-pins a cold future inside a non-inlined frame.
#[inline(never)]
pub(crate) fn boxed_fut<F, Fut>(make: F) -> Pin<Box<Fut>>
where
  F: FnOnce() -> Fut,
  Fut: Future,
{
  Box::pin(make())
}

/// Runs one operation, racing it against the timeout budget and abort token.
///
/// Moving `fut` into [`cold_stack`] before constructing the async state machine
/// keeps nested `select` frames from multiplying large inner futures.
pub(crate) fn race<T, F>(
  budget: TimeoutBudget,
  abort: &AbortToken,
  fut: F,
) -> impl Future<Output = Result<T>>
where
  F: Future<Output = T>,
{
  let live = ensure_live(budget, abort);
  let fut = cold_stack(fut);
  async move {
    live?;
    let Some((deadline, kind)) = budget.earliest_deadline_kind() else {
      return match select(fut, abort.aborted()).await {
        Either::Left(out) => Ok(out),
        Either::Right(()) => Err(Error::Canceled),
      };
    };
    if deadline <= Instant::now() {
      return Err(Error::Timeout(kind));
    }
    match select(fut, select(abort.aborted(), sleep_until(deadline))).await {
      Either::Left(out) => Ok(out),
      Either::Right(Either::Left(())) => Err(Error::Canceled),
      Either::Right(Either::Right(())) => Err(Error::Timeout(kind)),
    }
  }
}

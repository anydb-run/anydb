//! Bounded waiting shared by the sink, the collector and every store.

use core::{
  future::{Future, poll_fn},
  pin::pin,
  task::Poll,
};
use std::time::Instant;

use anydb_base::TimeoutBudget;
use hio_exec::{ColdStack, cold_stack, sleep_until};
use hio_sync::AbortToken;

use crate::error::{Error, Result};

enum Either<A, B> {
  Left(A),
  Right(B),
}

async fn select2<A, B, FA, FB>(left: FA, right: FB) -> Either<A, B>
where
  FA: Future<Output = A>,
  FB: Future<Output = B>,
{
  let mut left = pin!(left);
  let mut right = pin!(right);
  poll_fn(|cx| {
    if let Poll::Ready(val) = left.as_mut().poll(cx) {
      return Poll::Ready(Either::Left(val));
    }
    if let Poll::Ready(val) = right.as_mut().poll(cx) {
      return Poll::Ready(Either::Right(val));
    }
    Poll::Pending
  })
  .await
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

/// Builds and boxes a cold future inside a non-inlined frame in debug builds.
#[inline(never)]
pub(crate) fn cold_fut<F, Fut>(make: F) -> ColdStack<Fut>
where
  F: FnOnce() -> Fut,
  Fut: Future,
{
  cold_stack(make())
}

/// Runs one operation, racing it against the timeout budget and abort token.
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
      return match select2(fut, abort.aborted()).await {
        Either::Left(out) => Ok(out),
        Either::Right(()) => Err(Error::Canceled),
      };
    };
    if deadline <= Instant::now() {
      return Err(Error::Timeout(kind));
    }
    match select2(fut, select2(abort.aborted(), sleep_until(deadline))).await {
      Either::Left(out) => Ok(out),
      Either::Right(Either::Left(())) => Err(Error::Canceled),
      Either::Right(Either::Right(())) => Err(Error::Timeout(kind)),
    }
  }
}

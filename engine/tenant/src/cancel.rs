//! Joint statement-budget and abort cancellation for one storage round trip.

use core::{
  future::Future,
  marker::PhantomData,
  pin::Pin,
  task::{Context, Poll},
};
use std::time::Instant;

use anydb_base::{TimeoutBudget, TimeoutKind};
use hio::time::{Sleep, sleep};
use hio_sync::{AbortFut, AbortToken};

use crate::error::{Error, Result};

/// Reason carried by one cancellation race.
enum Cancel {
  /// The caller aborted the operation.
  Aborted,
  /// The statement budget expired.
  Expired,
}

impl Cancel {
  /// Converts the cancellation into the matching error.
  fn into_error(self, budget: TimeoutBudget) -> Error {
    match self {
      Self::Aborted => Error::Canceled,
      Self::Expired => Error::Timeout(
        budget
          .expired_kind(Instant::now())
          .unwrap_or(TimeoutKind::Statement),
      ),
    }
  }
}

/// Maps the inner future's output onto `Result<T>`.
trait GuardedOutput<Raw, T> {
  fn map_ready(raw: Raw) -> Result<T>;
}

/// Pass-through output adapter for fallible futures.
struct IdentityResult;

impl<T> GuardedOutput<Result<T>, T> for IdentityResult {
  #[inline]
  fn map_ready(raw: Result<T>) -> Result<T> {
    raw
  }
}

/// Output adapter wrapping `()` in `Ok(())`.
struct UnitResult;

impl GuardedOutput<(), ()> for UnitResult {
  #[inline]
  fn map_ready((): ()) -> Result<()> {
    Ok(())
  }
}

/// Zero-sized variance marker binding the adapter and result type without holding values.
type GuardedMarker<M, T> = PhantomData<(M, fn() -> T)>;

/// Single-slot race between `fut`, `abort`, and an optional deadline timer.
///
/// Polling all three in place avoids the 3x state-machine blow-up of
/// `hio::select(fut, cancel_signal)` without allocating on the heap.
struct GuardedFut<'a, F, M, T> {
  fut: F,
  abort: AbortFut<'a>,
  timer: Option<Sleep>,
  budget: TimeoutBudget,
  _marker: GuardedMarker<M, T>,
}

impl<'a, F, M, T> GuardedFut<'a, F, M, T> {
  fn new(fut: F, budget: TimeoutBudget, abort: &'a AbortToken) -> Self {
    Self {
      fut,
      abort: abort.aborted(),
      timer: budget.remaining_dur(Instant::now()).map(sleep),
      budget,
      _marker: PhantomData,
    }
  }
}

impl<F, M, T> Future for GuardedFut<'_, F, M, T>
where
  F: Future,
  M: GuardedOutput<F::Output, T>,
{
  type Output = Result<T>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    // SAFETY: Structural pin projection; pinned child futures (`fut`, `abort`, `timer`)
    // remain stationary in memory until `self` is dropped.
    let me = unsafe { self.get_unchecked_mut() };
    // SAFETY: `me.fut` stays pinned for the lifetime of `self`.
    if let Poll::Ready(raw) = unsafe { Pin::new_unchecked(&mut me.fut) }.poll(cx) {
      return Poll::Ready(M::map_ready(raw));
    }
    // SAFETY: `me.abort` stays pinned for the lifetime of `self`.
    if unsafe { Pin::new_unchecked(&mut me.abort) }
      .poll(cx)
      .is_ready()
    {
      return Poll::Ready(Err(Cancel::Aborted.into_error(me.budget)));
    }
    if let Some(timer) = me.timer.as_mut() {
      // SAFETY: `timer` stays pinned inside `me.timer` and is never replaced after creation.
      if unsafe { Pin::new_unchecked(timer) }.poll(cx).is_ready() {
        return Poll::Ready(Err(Cancel::Expired.into_error(me.budget)));
      }
    }
    Poll::Pending
  }
}

/// Runs one fallible future under joint deadline and abort cancellation.
pub(crate) fn guarded<'a, T: 'a, F: Future<Output = Result<T>> + 'a>(
  fut: F,
  budget: TimeoutBudget,
  abort: &'a AbortToken,
) -> impl Future<Output = Result<T>> + 'a {
  GuardedFut::<F, IdentityResult, T>::new(fut, budget, abort)
}

/// Waits for one unit future under joint deadline and abort cancellation.
pub(crate) fn guarded_wait<'a, F: Future<Output = ()> + 'a>(
  fut: F,
  budget: TimeoutBudget,
  abort: &'a AbortToken,
) -> impl Future<Output = Result<()>> + 'a {
  GuardedFut::<F, UnitResult, ()>::new(fut, budget, abort)
}

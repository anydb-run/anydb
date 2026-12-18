//! Joint statement-budget and abort cancellation for one storage round trip.
//!
//! The runtime is thread-per-core, so cancellation is a cooperative token and
//! a deadline is an absolute `Instant`. Both are raced against the operation
//! through `hio::select`, so an aborted or expired call stops at the next await
//! point instead of waiting for the backend to answer.

use core::{
  convert::Infallible,
  future::Future,
  pin::Pin,
  task::{Context, Poll},
};
use std::time::Instant;

use hio::{
  sync::{AbortFut, AbortToken},
  time::{Sleep, sleep_until},
};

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

/// Poll output of [`GuardedInner::poll_inner`].
type GuardedPoll<T> = Poll<Result<T, GuardedError<Infallible>>>;

/// Polls `fut` once under `budget` and `abort` without triplicating `F` across `hio::select`.
///
/// The timeout kind is resolved when the future is built, so a timer that
/// fires from a clock ahead of the caller cannot downgrade a transaction or lock
/// deadline to a statement timeout.
struct GuardedInner<'a, F> {
  fut: F,
  timer: Option<(Sleep, TimeoutKind)>,
  abort: Option<AbortFut<'a>>,
  precheck_err: Option<GuardedError<Infallible>>,
}

impl<'a, F> GuardedInner<'a, F> {
  fn new(fut: F, budget: TimeoutBudget, abort: &'a AbortToken) -> Self {
    let precheck_err = if abort.is_aborted() {
      Some(GuardedError::Aborted)
    } else {
      let now = Instant::now();
      // An already expired transaction deadline is FATAL and wins even when an
      // earlier statement deadline also expired.
      if let Some(kind) = budget.expired_kind(now) {
        Some(GuardedError::Expired(kind))
      } else if let Some((deadline, kind)) = budget.earliest_deadline_kind() {
        (deadline <= now).then_some(GuardedError::Expired(kind))
      } else {
        None
      }
    };
    let (timer, abort_fut) = if precheck_err.is_none() {
      (
        budget
          .earliest_deadline_kind()
          .map(|(deadline, kind)| (sleep_until(deadline), kind)),
        Some(abort.aborted()),
      )
    } else {
      (None, None)
    };
    Self {
      fut,
      timer,
      abort: abort_fut,
      precheck_err,
    }
  }

  fn poll_inner(self: Pin<&mut Self>, cx: &mut Context<'_>) -> GuardedPoll<F::Output>
  where
    F: Future,
  {
    // SAFETY: Structural pin projection; none of `fut`, `timer`, or `abort`
    // is ever moved out or overwritten while this future is pinned.
    let me = unsafe { self.get_unchecked_mut() };
    if let Some(err) = me.precheck_err.take() {
      return Poll::Ready(Err(err));
    }
    // SAFETY: `me.fut` stays pinned for the lifetime of `self`.
    if let Poll::Ready(out) = unsafe { Pin::new_unchecked(&mut me.fut) }.poll(cx) {
      return Poll::Ready(Ok(out));
    }
    if let Some(abort) = me.abort.as_mut() {
      // SAFETY: `abort` stays pinned inside `me.abort` and is never replaced after creation.
      if unsafe { Pin::new_unchecked(abort) }.poll(cx).is_ready() {
        return Poll::Ready(Err(GuardedError::Aborted));
      }
    }
    if let Some((timer, kind)) = me.timer.as_mut() {
      // SAFETY: `timer` stays pinned inside `me.timer` and is never replaced after creation.
      if unsafe { Pin::new_unchecked(timer) }.poll(cx).is_ready() {
        return Poll::Ready(Err(GuardedError::Expired(*kind)));
      }
    }
    Poll::Pending
  }
}

/// Future returned by [`guarded`].
struct GuardedFut<'a, F> {
  inner: GuardedInner<'a, F>,
}

impl<T, E, F> Future for GuardedFut<'_, F>
where
  F: Future<Output = Result<T, E>>,
{
  type Output = Result<T, GuardedError<E>>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    // SAFETY: Structural pin projection to `inner`; `inner` is never moved out.
    let inner = unsafe { self.map_unchecked_mut(|me| &mut me.inner) };
    match inner.poll_inner(cx) {
      Poll::Pending => Poll::Pending,
      Poll::Ready(Ok(result)) => Poll::Ready(result.map_err(GuardedError::Inner)),
      Poll::Ready(Err(cancel)) => Poll::Ready(Err(cancel.map_inner(|never| match never {}))),
    }
  }
}

/// Future returned by [`guarded_wait`].
struct GuardedWaitFut<'a, F> {
  inner: GuardedInner<'a, F>,
}

impl<F> Future for GuardedWaitFut<'_, F>
where
  F: Future<Output = ()>,
{
  type Output = Result<(), GuardedError<Infallible>>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    // SAFETY: Structural pin projection to `inner`; `inner` is never moved out.
    let inner = unsafe { self.map_unchecked_mut(|me| &mut me.inner) };
    inner.poll_inner(cx)
  }
}

/// Runs one fallible future under joint deadline and abort cancellation.
pub fn guarded<T, E, F>(
  fut: F,
  budget: TimeoutBudget,
  abort: &AbortToken,
) -> impl Future<Output = Result<T, GuardedError<E>>>
where
  F: Future<Output = Result<T, E>>,
{
  GuardedFut {
    inner: GuardedInner::new(fut, budget, abort),
  }
}

/// Waits for one unit future under joint deadline and abort cancellation.
pub fn guarded_wait<F>(
  fut: F,
  budget: TimeoutBudget,
  abort: &AbortToken,
) -> impl Future<Output = Result<(), GuardedError<Infallible>>>
where
  F: Future<Output = ()>,
{
  GuardedWaitFut {
    inner: GuardedInner::new(fut, budget, abort),
  }
}

//! One future raced against an abort signal and a deadline.

use core::{
  future::Future,
  pin::Pin,
  task::{Context, Poll},
};
use std::time::Instant;

use hio_exec::{Deadline, Sleep, sleep_until};
use hio_sync::{AbortFut, AbortToken};

/// Outcome of awaiting a [`Guarded`] future.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GuardedOut<T, R = ()> {
  /// The inner future completed first.
  Done(T),
  /// The abort signal fired first.
  Aborted,
  /// The deadline elapsed first; the tag bound to it tells which deadline.
  Expired(R),
}

/// Polls one future, then an abort signal, then a deadline timer.
///
/// The inner future is polled exactly once per wake and is never cloned or
/// boxed, so a `!Clone` future races two signals with one state machine. When
/// the inner future or abort signal resolves first, any armed deadline timer is
/// cancelled immediately so the timer node leaves the wheel before `Guarded` is
/// dropped. `AbortFut` embeds a self-referential wait node and therefore stays
/// linked until `Guarded` is dropped.
#[must_use = "a guarded future does nothing unless awaited"]
pub struct Guarded<'a, F, R = ()> {
  /// Future that must finish before either signal fires.
  fut: F,
  /// Abort side of the race.
  abort: Option<AbortFut<'a>>,
  /// Deadline side of the race and the tag reported when it elapses.
  timer: Option<(Sleep, R)>,
}

impl<'a, F> Guarded<'a, F, ()> {
  /// Races `fut` against `abort` and an optional `deadline`.
  #[inline]
  pub fn new(fut: F, abort: Option<&'a AbortToken>, deadline: Option<Instant>) -> Self {
    Self::tagged(fut, abort, deadline.map(|at| (at, ())))
  }

  /// Races `fut` against `abort` and an optional nanosecond `deadline_ns` on
  /// the single-core monotonic clock.
  #[inline]
  pub fn new_ns(fut: F, abort: Option<&'a AbortToken>, deadline_ns: Option<u64>) -> Self {
    Self::tagged_ns(fut, abort, deadline_ns.map(|at| (at, ())))
  }
}

impl<'a, F, R> Guarded<'a, F, R> {
  /// Races `fut` against `abort` and a deadline that reports `tag` once it elapses.
  ///
  /// An already-aborted token or an elapsed deadline is reported on the first
  /// poll, after the inner future was polled once.
  #[inline]
  pub fn tagged(fut: F, abort: Option<&'a AbortToken>, deadline: Option<(Instant, R)>) -> Self {
    Self {
      fut,
      abort: abort.map(AbortToken::aborted),
      timer: deadline.map(|(at, tag)| (sleep_until(at), tag)),
    }
  }

  /// Races `fut` against `abort` and a nanosecond deadline that reports `tag`
  /// once it elapses on the single-core monotonic clock.
  #[inline]
  pub fn tagged_ns(fut: F, abort: Option<&'a AbortToken>, deadline: Option<(u64, R)>) -> Self {
    Self {
      fut,
      abort: abort.map(AbortToken::aborted),
      timer: deadline.map(|(at_ns, tag)| (sleep_until(Deadline::Ns(at_ns)), tag)),
    }
  }
}

impl<F, R> Future for Guarded<'_, F, R>
where
  F: Future,
  R: Copy,
{
  type Output = GuardedOut<F::Output, R>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    // SAFETY: structural pin projection; no field is moved out of or
    // overwritten inside the pinned `Guarded`.
    let me = unsafe { self.get_unchecked_mut() };
    // SAFETY: `fut` stays in place for the whole poll, which pins it again.
    if let Poll::Ready(out) = unsafe { Pin::new_unchecked(&mut me.fut) }.poll(cx) {
      if let Some((timer, _)) = me.timer.as_ref() {
        timer.cancel();
      }
      return Poll::Ready(GuardedOut::Done(out));
    }
    if let Some(abort) = me.abort.as_mut() {
      // SAFETY: `abort` stays pinned inside `me.abort` and is never replaced.
      if unsafe { Pin::new_unchecked(abort) }.poll(cx).is_ready() {
        if let Some((timer, _)) = me.timer.as_ref() {
          timer.cancel();
        }
        return Poll::Ready(GuardedOut::Aborted);
      }
    }
    if let Some((timer, tag)) = me.timer.as_mut() {
      // SAFETY: `timer` stays pinned inside `me.timer` and is never replaced.
      if unsafe { Pin::new_unchecked(timer) }.poll(cx).is_ready() {
        return Poll::Ready(GuardedOut::Expired(*tag));
      }
    }
    Poll::Pending
  }
}

//! Deadline-aware combinators for cooperative flow control.
//!
//! No ring buffer and no waker list lives here: deadlines come from
//! [`hio::time::sleep_until`] and cancellation from [`hio::sync::AbortToken`].

use core::{
  future::Future,
  pin::Pin,
  task::{Context, Poll},
};
use std::time::Instant;

use anydb_base::{TimeoutBudget, TimeoutKind};
use hio::{
  sync::{AbortFut, AbortToken},
  time::{Sleep, sleep_until},
};

use crate::{error::FlowError, retry::precheck};

/// Polls `fut` once under `budget` and `abort` without triplicating `F` across `hio::select`.
struct BudgetFut<'a, F> {
  fut: F,
  timer: Option<Sleep>,
  abort: Option<AbortFut<'a>>,
  budget: TimeoutBudget,
  now: Instant,
  precheck_err: Option<FlowError>,
}

impl<F: Future> Future for BudgetFut<'_, F> {
  type Output = Result<F::Output, FlowError>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    // SAFETY: Structural pin projection; none of the pinned fields (`fut`, `timer`, `abort`)
    // are ever moved out or overwritten while this future is pinned.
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
        return Poll::Ready(Err(FlowError::Canceled));
      }
    }
    if let Some(timer) = me.timer.as_mut() {
      // SAFETY: `timer` stays pinned inside `me.timer` and is never replaced after creation.
      if unsafe { Pin::new_unchecked(timer) }.poll(cx).is_ready() {
        return Poll::Ready(Err(FlowError::Timeout(
          me.budget
            .expired_kind_or_default(me.now, TimeoutKind::Statement),
        )));
      }
    }
    Poll::Pending
  }
}

/// Waits for `fut` under `budget` and races it against cooperative abort.
pub(crate) fn with_budget<'a, F: Future + 'a>(
  fut: F,
  budget: TimeoutBudget,
  now: Instant,
  abort: Option<&'a AbortToken>,
) -> impl Future<Output = Result<F::Output, FlowError>> + 'a {
  let precheck_err = precheck(budget, now, abort).err();
  let (timer, abort_fut) = if precheck_err.is_none() {
    (
      budget.effective_deadline().map(sleep_until),
      abort.map(AbortToken::aborted),
    )
  } else {
    (None, None)
  };
  BudgetFut {
    fut,
    timer,
    abort: abort_fut,
    budget,
    now,
    precheck_err,
  }
}

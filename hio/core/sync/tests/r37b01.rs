//! Edge-case tests for `0_base_r37b01` (`hio_sync::Notify`).

use core::{
  future::Future,
  pin::{Pin, pin},
  task::{Context, Poll, Waker},
};

use hio_sync::Notify;

mod support;

use support::{poll_once, probe_waker};

/// Assertion message when a panic-enabled probe waker did not panic.
#[cfg(panic = "unwind")]
const EXPECT_PANIC_MSG: &str = "the probe waker was expected to panic";

fn poll_noop<F: Future>(fut: Pin<&mut F>) -> Poll<F::Output> {
  fut.poll(&mut Context::from_waker(Waker::noop()))
}

#[test]
fn notify_waiter_li_empty_single_and_multi_waiter_transitions() {
  let notify = Notify::new();

  // Empty queue fast path: repeated calls leave no stored permit.
  for _ in 0..4 {
    notify.notify_waiter_li();
  }
  {
    let mut probe_fut = pin!(notify.notified());
    assert!(poll_noop(probe_fut.as_mut()).is_pending());
  }

  // Single-waiter fast path (head == tail): wakes the lone waiter directly.
  let (waker1, probe1) = probe_waker();
  let mut fut1 = pin!(notify.notified());
  assert!(poll_once(fut1.as_mut(), &waker1).is_pending());
  notify.notify_waiter_li();
  assert_eq!(probe1.wake_cnt.get(), 1);
  assert!(matches!(poll_once(fut1.as_mut(), &waker1), Poll::Ready(())));

  // Now empty again: subsequent broadcast is a no-op and stores no permit.
  notify.notify_waiter_li();
  {
    let mut fut_check = pin!(notify.notified());
    assert!(poll_noop(fut_check.as_mut()).is_pending());
  }

  // Transition 1 -> 3 -> 1 -> 0 waiters across consecutive rounds.
  let mut futs = Vec::new();
  for _ in 0..3 {
    let (w, p) = probe_waker();
    let mut f = Box::pin(notify.notified());
    assert!(poll_once(f.as_mut(), &w).is_pending());
    futs.push((f, w, p));
  }
  notify.notify_waiter_li();
  for (f, w, p) in &mut futs {
    assert_eq!(p.wake_cnt.get(), 1);
    assert!(matches!(poll_once(f.as_mut(), w), Poll::Ready(())));
  }

  // Single waiter round again after multi-waiter round.
  let (waker2, probe2) = probe_waker();
  let mut fut2 = pin!(notify.notified());
  assert!(poll_once(fut2.as_mut(), &waker2).is_pending());
  notify.notify_waiter_li();
  assert_eq!(probe2.wake_cnt.get(), 1);
  assert!(matches!(poll_once(fut2.as_mut(), &waker2), Poll::Ready(())));
}

#[cfg(panic = "unwind")]
#[test]
fn notify_single_waiter_panic_resets_drain_state() {
  use std::panic::{AssertUnwindSafe, catch_unwind};

  let notify = Notify::new();
  let (waker, probe) = probe_waker();
  probe.panic_on_wake.set(true);
  let mut fut = pin!(notify.notified());
  assert!(poll_once(fut.as_mut(), &waker).is_pending());

  let res = catch_unwind(AssertUnwindSafe(|| notify.notify_waiter_li()));
  assert!(res.is_err(), "{EXPECT_PANIC_MSG}");

  // Subsequent single-waiter broadcast must still work cleanly.
  let (waker2, probe2) = probe_waker();
  let mut fut2 = pin!(notify.notified());
  assert!(poll_once(fut2.as_mut(), &waker2).is_pending());
  notify.notify_waiter_li();
  assert_eq!(probe2.wake_cnt.get(), 1);
  assert!(matches!(poll_once(fut2.as_mut(), &waker2), Poll::Ready(())));
}

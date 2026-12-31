//! Behavior of the generic per-key FIFO gate.
//!
//! The tests drive lock futures by hand with probe wakers so each handoff wake
//! is counted exactly, and dropping a queued future proves cancellation unlinks
//! its waiter without waking it or leaking the key slot.

use core::{
  future::Future,
  pin::{Pin, pin},
  task::{Context, Poll, Waker},
};

use hio_sync::KeyGate;

mod support;

use support::{poll_once, probe_waker};

/// Panic message when a free key slot must acquire immediately.
const FREE_SLOT_MSG: &str = "a free key slot must acquire immediately";
/// Panic message when a held key slot must keep a waiter pending.
const HELD_SLOT_MSG: &str = "a held key slot must keep a waiter pending";
/// Panic message for a poll that must be ready.
const READY_MSG: &str = "the key lock future must be ready";

/// Polls a pinned future once with a no-op waker.
fn poll_noop<F: Future>(fut: Pin<&mut F>) -> Poll<F::Output> {
  fut.poll(&mut Context::from_waker(Waker::noop()))
}

#[test]
fn key_gate_generic_keys_handoff_fifo_and_release_slots() {
  let gate = KeyGate::<u32>::default();
  assert!(gate.is_empty());

  let holder = gate.slot(7);
  let (waker0, probe0) = probe_waker();
  let mut holder_fut = Box::pin(holder.lock());
  let (guard0, reused0) = match poll_once(holder_fut.as_mut(), &waker0) {
    Poll::Ready(pair) => pair,
    Poll::Pending => panic!("{FREE_SLOT_MSG}"),
  };
  assert!(!reused0);
  assert_eq!(probe0.wake_cnt.get(), 0);
  drop(holder_fut);

  let wait1 = gate.slot(7);
  let (waker1, probe1) = probe_waker();
  let mut wait1_fut = Box::pin(wait1.lock());
  assert!(
    poll_once(wait1_fut.as_mut(), &waker1).is_pending(),
    "{}",
    HELD_SLOT_MSG
  );

  let wait2 = gate.slot(7);
  let (waker2, probe2) = probe_waker();
  let mut wait2_fut = Box::pin(wait2.lock());
  assert!(
    poll_once(wait2_fut.as_mut(), &waker2).is_pending(),
    "{}",
    HELD_SLOT_MSG
  );
  assert_eq!(gate.len(), 1);
  assert_eq!(gate.stats(), (1, 2));

  // Releasing the holder wakes only the front waiter, never the whole queue.
  drop(guard0);
  assert_eq!(probe1.wake_cnt.get(), 1);
  assert_eq!(probe2.wake_cnt.get(), 0);
  assert!(
    poll_once(wait2_fut.as_mut(), &waker2).is_pending(),
    "{}",
    HELD_SLOT_MSG
  );
  let (guard1, reused1) = match poll_once(wait1_fut.as_mut(), &waker1) {
    Poll::Ready(pair) => pair,
    Poll::Pending => panic!("{READY_MSG}"),
  };
  assert!(reused1);
  drop(wait1_fut);

  drop(guard1);
  assert_eq!(probe2.wake_cnt.get(), 1);
  let (guard2, reused2) = match poll_once(wait2_fut.as_mut(), &waker2) {
    Poll::Ready(pair) => pair,
    Poll::Pending => panic!("{READY_MSG}"),
  };
  assert!(reused2);
  drop(wait2_fut);

  drop(guard2);
  drop(wait2);
  drop(wait1);
  drop(holder);
  assert_eq!(gate.len(), 0);
  assert!(gate.is_empty());
  assert_eq!(gate.stats(), (0, 0));
}

#[test]
fn key_gate_cancelled_waiter_unlinks_without_leak_or_wake() {
  let gate = KeyGate::<u32>::default();
  let holder = gate.slot(1);
  let mut holder_fut = Box::pin(holder.lock());
  let guard = match poll_noop(holder_fut.as_mut()) {
    Poll::Ready((guard, _)) => guard,
    Poll::Pending => panic!("{FREE_SLOT_MSG}"),
  };
  drop(holder_fut);

  let (waiter_waker, waiter_probe) = probe_waker();
  {
    let waiter = gate.slot(1);
    let mut wait_fut = pin!(waiter.lock());
    assert!(
      poll_once(wait_fut.as_mut(), &waiter_waker).is_pending(),
      "{}",
      HELD_SLOT_MSG
    );
  }
  assert_eq!(gate.len(), 1);
  assert_eq!(gate.stats(), (1, 0));

  // Dropping the queued future unlinks its waiter, so releasing the holder
  // must not wake the cancelled waker and must still retire the key slot.
  drop(guard);
  assert_eq!(waiter_probe.wake_cnt.get(), 0);
  drop(holder);
  assert!(gate.is_empty());
  assert_eq!(gate.stats(), (0, 0));
}

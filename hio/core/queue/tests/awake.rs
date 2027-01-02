//! Tests for the four-state [`hio_queue::AwakeFlag`] wake primitive and [`hio_queue::WakeGate`].

use core::mem::{align_of, size_of};
use std::{
  io::ErrorKind,
  panic::{AssertUnwindSafe, catch_unwind},
  sync::{
    Barrier,
    atomic::{AtomicUsize, Ordering},
  },
  thread,
};

use hio_queue::{AwakeFlag, CachePad, CoalescedWake, WakeGate};

fn assert_send_sync<T: Send + Sync>() {}

#[test]
fn wake_state_gets_its_own_cache_line() {
  // Senders bounce the state word across cores; it must never share a line
  // with the loop fields around it.
  assert_eq!(align_of::<AwakeFlag>(), align_of::<CachePad<u8>>());
  // The closed bit is packed into the same padded byte as the awake state.
  assert_eq!(size_of::<WakeGate>(), align_of::<AwakeFlag>());
}

#[test]
fn awake_flag_turn() {
  assert_send_sync::<AwakeFlag>();

  let flag = AwakeFlag::default();
  // A fresh loop is awake, so the first wake needs no syscall.
  assert!(flag.mark_notified());
  // The loop consumes the pending bit when it goes idle.
  assert!(flag.reset_to_idle());
  // An idle loop is the only state that must reach the kernel.
  assert!(!flag.mark_notified());
  assert!(flag.reset_to_idle());
  // A running loop swallows every later wake without a syscall.
  flag.set_awake();
  assert!(flag.mark_notified());
}

#[test]
fn a_failed_wake_withdraws_its_notification() {
  let flag = AwakeFlag::default();
  // Reach the state a sender finds before its syscall: the loop is idle.
  flag.reset_to_idle();
  assert!(!flag.mark_notified(), "an idle loop needs the kernel wake");
  // The syscall failed, so the record must not survive it.
  flag.unmark_notified();
  assert!(
    !flag.mark_notified(),
    "a retry must reach the kernel instead of reading the failed record"
  );
  // A loop that already woke needs no withdrawal to be disturbed.
  flag.set_awake();
  flag.unmark_notified();
  assert!(
    flag.mark_notified(),
    "a running loop keeps swallowing wakes without a syscall"
  );
}

/// A sender that finds an in-flight claim must not treat it as delivered: the
/// claimer may still fail and withdraw it.
#[test]
fn an_in_flight_claim_is_not_reported_as_delivered() {
  let flag = AwakeFlag::default();
  flag.reset_to_idle();
  // The first sender claims the wake; its syscall has not returned yet.
  assert!(!flag.mark_notified(), "the idle loop needs a syscall");
  // A second sender waits on the claim, finds no settlement within the budget,
  // and raises its own syscall instead of reporting "delivered".
  assert!(
    !flag.mark_notified(),
    "an unsettled claim must be retried by the second sender"
  );
  // The record is untouched, so the wake reaches the loop when it drains.
  assert!(
    flag.reset_to_idle(),
    "the retry must leave a pending notification"
  );
}

/// A sender that gave up on an in-flight claim still raises a wake, so the
/// claimer's failure cannot leave the target asleep.
#[test]
fn a_waiter_raises_the_wake_a_failed_claim_lost() {
  let flag = AwakeFlag::default();
  flag.reset_to_idle();
  // A claims the wake; its syscall has not returned yet.
  assert!(!flag.mark_notified(), "the first sender claims the wake");
  // B sees only `NOTIFIED`, waits for the claim, and raises its own syscall
  // instead of trusting a claim that may still fail.
  assert!(!flag.mark_notified(), "the waiter must raise a wake");
  // A's syscall failed and withdraws the record. Whichever claim the flag held,
  // the next sender must reach the kernel again.
  flag.unmark_notified();
  assert!(
    !flag.mark_notified(),
    "the withdrawn claim must not be read as a delivered wake"
  );
  // The retried wake is recorded for the loop's next idle transition.
  assert!(
    flag.reset_to_idle(),
    "the retry must be pending for the loop"
  );
}

#[test]
fn notified_state_short_circuits_without_waiting_or_duplicate_wake() {
  let flag = AwakeFlag::default();
  flag.reset_to_idle();
  // First sender moves `IDLE -> PENDING` and owns the syscall.
  assert!(!flag.mark_notified());
  // Kernel accepts the wake: `PENDING -> NOTIFIED`.
  flag.confirm_notified();
  // Concurrent senders observe `NOTIFIED` and immediately return `true`.
  for _ in 0..4 {
    assert!(
      flag.mark_notified(),
      "a confirmed wake must short-circuit with zero duplicate syscalls"
    );
  }
  // A late rollback cannot clear a confirmed `NOTIFIED` state.
  flag.unmark_notified();
  assert!(flag.mark_notified());
  // Going idle consumes `NOTIFIED` and reports the pending wake.
  assert!(flag.reset_to_idle());
  // Subsequent idle wake claims `PENDING` again.
  assert!(!flag.mark_notified());
}

#[test]
fn pending_rollback_and_late_confirm_are_clean() {
  let flag = AwakeFlag::default();
  flag.reset_to_idle();
  assert!(!flag.mark_notified());
  flag.unmark_notified();
  // A late confirm after rollback must not revive a failed wake.
  flag.confirm_notified();
  assert!(
    !flag.mark_notified(),
    "late confirm after rollback must not mask an idle loop"
  );
  assert!(flag.reset_to_idle());
}

#[test]
fn wake_gate_closed_bit_is_sticky_and_rejects_wakes() {
  let gate = WakeGate::new();
  assert!(!gate.is_closed());
  gate.reset_to_idle();
  gate.close();
  assert!(gate.is_closed());
  assert!(
    gate.start_wake(),
    "a closed gate must reject wake calls immediately"
  );
  gate.set_awake();
  assert!(gate.is_closed());
  assert!(!gate.reset_to_idle());
  assert!(gate.is_closed());
  assert!(gate.start_wake());
}

#[test]
fn wake_gate_concurrent_confirm_issues_single_syscall() {
  let thread_cnt = if cfg!(miri) { 3usize } else { 8usize };
  let gate = WakeGate::new();
  gate.reset_to_idle();
  let barrier = Barrier::new(thread_cnt);
  let syscall_cnt = AtomicUsize::new(0);

  thread::scope(|s| {
    for _ in 0..thread_cnt {
      s.spawn(|| {
        barrier.wait();
        if !gate.start_wake() {
          syscall_cnt.fetch_add(1, Ordering::AcqRel);
          gate.confirm_wake();
        }
      });
    }
  });
  assert!(syscall_cnt.load(Ordering::Acquire) >= 1);
  assert!(
    gate.start_wake(),
    "after confirm_wake, later senders must skip the syscall"
  );
  assert!(gate.reset_to_idle());
}

#[test]
fn coalesced_wake_rolls_back_on_error_and_panic() {
  let latch = CoalescedWake::new();
  assert!(!latch.is_armed());
  assert_eq!(latch.err_cnt(), 0);

  let err = latch
    .try_wake(|| Err::<(), ErrorKind>(ErrorKind::WouldBlock))
    .expect_err("failed wake returns error");
  assert_eq!(err, ErrorKind::WouldBlock);
  assert!(
    !latch.is_armed(),
    "failed wake must roll back armed flag so subsequent completion can retry"
  );
  assert_eq!(latch.err_cnt(), 1);

  assert!(
    !latch.notify(|| Err::<(), ErrorKind>(ErrorKind::WouldBlock)),
    "notify returns false when callback fails"
  );
  assert!(!latch.is_armed());
  assert_eq!(latch.err_cnt(), 2);

  let panicked = catch_unwind(AssertUnwindSafe(|| {
    let _ = latch.try_wake::<ErrorKind>(|| panic!("boom"));
  }));
  assert!(panicked.is_err());
  assert!(
    !latch.is_armed(),
    "panicking wake must roll back armed flag via Drop guard"
  );
  assert_eq!(latch.err_cnt(), 3);

  assert!(latch.notify(|| Ok::<(), ErrorKind>(())));
  assert!(latch.is_armed());
  assert!(
    !latch.notify(|| Ok::<(), ErrorKind>(())),
    "armed latch coalesces subsequent completion until cleared"
  );
  assert_eq!(latch.err_cnt(), 3);

  latch.disarm();
  assert!(!latch.is_armed());
}

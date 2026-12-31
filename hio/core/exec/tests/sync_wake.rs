//! Tests of the shared cross-thread wake queue used by the combinators and the
//! network wake sets.
//!
//! The suite observes the queue itself, so it needs neither a custom waker nor a
//! second thread: `push_ready` reports whether an armed parent was consumed, and
//! `Waker::noop()` supplies a parent that never runs user code.

use core::task::Waker;

use hio_exec::sync_wake;

#[test]
fn duplicate_wakes_coalesce_and_consume_the_armed_parent() {
  let hub = sync_wake::new_hub(2);
  let (slot, slot_waker) = sync_wake::new_slot(&hub, 7);
  hub.arm_parent(Waker::noop());

  slot_waker.wake_by_ref();
  slot_waker.wake_by_ref();
  assert!(
    hub.push_ready(9).is_none(),
    "the first wake consumed the armed parent"
  );
  assert_eq!(hub.pop_ready(), Some(7), "a burst queues the slot once");
  assert_eq!(hub.pop_ready(), Some(9));
  assert_eq!(hub.pop_ready(), None);

  // A queued slot is not enqueued again until its parent cleared the flag.
  slot_waker.wake_by_ref();
  assert_eq!(hub.pop_ready(), None);
  slot.clear_queued();
  slot_waker.wake_by_ref();
  assert_eq!(hub.pop_ready(), Some(7));

  // A dead slot ignores every later wake.
  slot.clear_queued();
  slot.mark_dead();
  slot_waker.wake_by_ref();
  assert_eq!(hub.pop_ready(), None);
}

#[test]
fn drain_appends_ready_slots_and_clear_disarms_the_parent() {
  let hub = sync_wake::new_hub(0);
  let (first, first_waker) = sync_wake::new_slot(&hub, 1);
  let (_second, second_waker) = sync_wake::new_slot(&hub, 2);
  hub.arm_parent(Waker::noop());
  first_waker.wake_by_ref();
  second_waker.wake_by_ref();

  let mut out = vec![9_usize];
  assert_eq!(hub.drain_into(&mut out), 2);
  assert_eq!(
    out,
    [9, 1, 2],
    "drain only appends and reports the appended count"
  );

  // `clear` drops every queued slot and the armed parent.
  first.clear_queued();
  hub.arm_parent(Waker::noop());
  first_waker.wake_by_ref();
  hub.clear();
  assert_eq!(hub.pop_ready(), None);
  assert!(
    hub.push_ready(4).is_none(),
    "a cleared hub holds no parent waker to notify"
  );
}

#[test]
fn marked_queued_slot_starts_ready_for_the_combinators() {
  let hub = sync_wake::new_hub(1);
  let (slot, slot_waker) = sync_wake::new_slot(&hub, 0);

  // `comb::join_all` marks a fresh slot queued and pushes it so the first turn
  // polls it, and a wake arriving before that poll must coalesce.
  slot.mark_queued();
  assert!(!slot.try_mark_queued(), "the flag is already claimed");
  let _ = hub.push_ready(0);
  slot_waker.wake_by_ref();
  assert_eq!(hub.pop_ready(), Some(0));
  assert_eq!(hub.pop_ready(), None);

  // `try_mark_queued` claims the flag once after the parent cleared it.
  slot.clear_queued();
  assert!(slot.try_mark_queued());
  assert!(!slot.try_mark_queued());
}

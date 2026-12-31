//! GV4_62 regressions: shared writer lifecycle tracker transitions and bounds.

use anydb_s3_gateway::WriterLifecycleTracker;

#[test]
fn lifecycle_transitions_between_local_and_dropped() {
  let mut tracker = WriterLifecycleTracker::with_dropped_cap(2);
  assert!(!tracker.is_local(1));
  assert!(!tracker.is_known_dropped(1));
  assert!(!tracker.is_known_local_or_dropped(1));

  tracker.register(1);
  assert!(tracker.is_local(1));
  assert!(!tracker.is_known_dropped(1));
  assert!(tracker.is_known_local_or_dropped(1));

  tracker.unregister(1);
  assert!(!tracker.is_local(1));
  assert!(tracker.is_known_dropped(1));
  assert!(tracker.is_known_local_or_dropped(1));

  tracker.register(1);
  assert!(tracker.is_local(1));
  assert!(!tracker.is_known_dropped(1));
  assert!(tracker.is_known_local_or_dropped(1));
}

#[test]
fn dropped_identifiers_are_bounded_and_deduplicated() {
  let mut tracker = WriterLifecycleTracker::with_dropped_cap(2);
  for id in [1, 2, 1, 3] {
    tracker.unregister(id);
  }
  assert!(!tracker.is_known_dropped(1));
  assert!(tracker.is_known_dropped(2));
  assert!(tracker.is_known_dropped(3));
}

#[test]
fn forget_local_keeps_writer_unrecorded() {
  let mut tracker = WriterLifecycleTracker::with_dropped_cap(2);
  tracker.register(9);
  tracker.forget_local(9);
  assert!(!tracker.is_local(9));
  assert!(!tracker.is_known_dropped(9));
  assert!(!tracker.is_known_local_or_dropped(9));
}

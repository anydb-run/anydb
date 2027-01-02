//! Unit tests for shared control-queue deduplication helpers in `hio_quic_core::ctrl` (`GV9_30`).

use hio_quic_core::ctrl::{mark_flag_queued, update_pending_max_stream_data};

#[test]
fn update_pending_max_stream_data_deduplicates_monotonically() {
  let mut slot = None;
  assert!(update_pending_max_stream_data(&mut slot, 128));
  assert_eq!(slot, Some(128));

  assert!(!update_pending_max_stream_data(&mut slot, 64));
  assert_eq!(slot, Some(128));

  assert!(!update_pending_max_stream_data(&mut slot, 128));
  assert_eq!(slot, Some(128));

  assert!(!update_pending_max_stream_data(&mut slot, 256));
  assert_eq!(slot, Some(256));
}

#[test]
fn mark_flag_queued_transitions_once_until_cleared() {
  let mut queued = false;
  assert!(mark_flag_queued(&mut queued));
  assert!(queued);
  assert!(!mark_flag_queued(&mut queued));
  assert!(queued);
  queued = false;
  assert!(mark_flag_queued(&mut queued));
}

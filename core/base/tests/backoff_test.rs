//! Jittered CAS backoff bounds.

use core::time::Duration;

use anydb_base::{CAS_BACKOFF_CAP_US, cas_backoff_dur};

#[test]
fn delay_stays_inside_the_exponential_ceiling() {
  for attempt in 0..12 {
    let delay = cas_backoff_dur(attempt, None);
    assert!(delay >= Duration::from_micros(1), "{attempt}");
    assert!(
      delay <= Duration::from_micros(CAS_BACKOFF_CAP_US),
      "{attempt}"
    );
  }
  // Attempts above four keep the same cap instead of shifting past it.
  for _ in 0..64 {
    assert!(cas_backoff_dur(9, None) <= Duration::from_micros(CAS_BACKOFF_CAP_US));
  }
}

#[test]
fn remaining_budget_clamps_the_delay() {
  assert_eq!(cas_backoff_dur(0, Some(Duration::ZERO)), Duration::ZERO);
  let budget = Duration::from_micros(2);
  let delay = cas_backoff_dur(4, Some(budget));
  assert!(delay <= budget);
}

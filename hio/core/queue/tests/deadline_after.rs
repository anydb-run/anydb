//! Regression tests for `hio_queue::deadline_after` overflow clamping.

#![cfg(feature = "std")]

use core::time::Duration;
use std::time::Instant;

use hio_queue::deadline_after;

#[test]
fn deadline_after_matches_checked_add_and_clamps_overflow() {
  let now = Instant::now();
  assert_eq!(deadline_after(now, Duration::ZERO), now);
  let short = Duration::from_millis(250);
  assert_eq!(deadline_after(now, short), now.checked_add(short).unwrap());
  let long = Duration::from_secs(86_400 * 365);
  assert_eq!(deadline_after(now, long), now.checked_add(long).unwrap());
  let max_dl = deadline_after(now, Duration::MAX);
  assert!(max_dl >= now);
  assert_eq!(max_dl, deadline_after(now, Duration::MAX));
}

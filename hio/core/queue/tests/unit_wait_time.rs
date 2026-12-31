//! Boundary cases for the finite-wait millisecond conversion.

#![cfg(all(feature = "std", target_os = "windows"))]

use core::time::Duration;
use std::time::Instant;

use hio_queue::__test_wait_time::{INFINITE_MS, MAX_WAIT, deadline_of, remaining_ms};

fn deadline_in(now: Instant, ms: u64) -> Option<Instant> {
  Some(now + Duration::from_millis(ms))
}

#[test]
fn sentinel_range_saturates_to_largest_finite() {
  let now = Instant::now();
  let finite = INFINITE_MS - 1;
  for ms in [
    u64::from(finite),
    u64::from(INFINITE_MS),
    u64::from(INFINITE_MS) + 1,
  ] {
    assert_eq!(
      remaining_ms(deadline_in(now, ms), now),
      Some(finite),
      "{ms} ms left must not become an infinite wait"
    );
  }
}

#[test]
fn sub_millisecond_remainder_rounds_up() {
  let now = Instant::now();
  let dl = Some(now + Duration::from_micros(500));
  assert_eq!(remaining_ms(dl, now), Some(1));
}

#[test]
fn expired_deadline_reports_zero() {
  let now = Instant::now();
  assert_eq!(remaining_ms(Some(now), now), Some(0));
  assert_eq!(
    remaining_ms(Some(now - Duration::from_millis(1)), now),
    Some(0)
  );
}

#[test]
fn unbounded_deadline_stays_none() {
  assert_eq!(remaining_ms(None, Instant::now()), None);
  assert_eq!(deadline_of(None), None);
}

#[test]
fn huge_timeout_saturates_before_the_sentinel() {
  let now = Instant::now();
  let dl = deadline_of(Some(Duration::MAX));
  assert_eq!(remaining_ms(dl, now), Some(INFINITE_MS - 1));
  let dl = Some(now + MAX_WAIT);
  assert_eq!(remaining_ms(dl, now), Some(INFINITE_MS - 1));
}

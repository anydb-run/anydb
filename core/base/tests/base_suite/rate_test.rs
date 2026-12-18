//! Sliding-window rate limiter behaviour.

use core::time::Duration;

use anydb_base::WindowRateLimiter;

#[test]
fn limit_is_enforced_per_key_and_window() {
  let mut limiter = WindowRateLimiter::new(2, Duration::from_nanos(10));
  assert!(limiter.allow("a", 0));
  assert!(limiter.allow("a", 1));
  assert!(!limiter.allow("a", 2));
  assert!(limiter.allow("b", 2));
  assert_eq!(limiter.count(&"a", 2), 2);
  assert_eq!(limiter.count(&"b", 2), 1);

  assert!(limiter.allow("a", 10));
  assert_eq!(limiter.count(&"a", 10), 2);
  assert_eq!(limiter.len(), 2);
}

#[test]
fn prune_remove_and_clear_drop_history() {
  let mut limiter = WindowRateLimiter::new(4, Duration::from_nanos(5));
  assert!(limiter.allow(1, 0));
  assert!(limiter.allow(2, 0));
  limiter.prune(5);
  assert!(limiter.is_empty());

  assert!(limiter.allow(3, 6));
  assert!(limiter.remove(&3));
  assert!(!limiter.remove(&3));
  assert!(limiter.allow(4, 7));
  limiter.clear();
  assert!(limiter.is_empty());
}

#[test]
fn zero_limit_rejects_everything() {
  let mut limiter = WindowRateLimiter::new(0, Duration::from_nanos(10));
  assert!(!limiter.allow("k", 0));
  assert!(limiter.is_empty());
}

//! Regression tests for per-drive health tracking and circuit-breaker cooldown.

#[path = "../src/health.rs"]
mod health;

use std::time::{Duration, Instant};

use health::{DriveHealth, DriveHealthTracker, HealthCfg};

#[test]
fn circuit_open_respects_cooldown_and_resets_counters() {
  let cfg = HealthCfg {
    slow_threshold: Duration::from_millis(100),
    degraded_threshold: 2,
    trip_threshold: 3,
    cooldown: Duration::from_secs(5),
  };
  let mut tracker = DriveHealthTracker::default();
  let t0 = Instant::now();
  for _ in 0..3 {
    tracker.record_err(t0, &cfg);
  }
  assert_eq!(tracker.health(), DriveHealth::CircuitOpen);
  assert!(tracker.is_circuit_open(t0 + Duration::from_secs(1), &cfg));
  assert!(tracker.should_skip(t0 + Duration::from_secs(1), &cfg));
  assert_eq!(tracker.skipped_cnt(), 1);

  let after = t0 + Duration::from_secs(6);
  assert!(!tracker.is_circuit_open(after, &cfg));
  assert!(!tracker.should_skip(after, &cfg));
  assert_eq!(tracker.health(), DriveHealth::Degraded);
  let dbg = format!("{tracker:?}");
  assert!(dbg.contains("consecutive_faults: 0,"), "{dbg}");
  assert!(dbg.contains("consecutive_slow: 0,"), "{dbg}");

  // One fresh fault after half-open reset must not immediately re-trip CircuitOpen.
  tracker.record_err(after, &cfg);
  assert_eq!(tracker.health(), DriveHealth::Degraded);
}

#[test]
fn corrupt_slow_and_ok_transitions_recover_cleanly() {
  let cfg = HealthCfg {
    slow_threshold: Duration::from_millis(100),
    degraded_threshold: 2,
    trip_threshold: 3,
    cooldown: Duration::from_secs(5),
  };
  let mut tracker = DriveHealthTracker::default();
  let t0 = Instant::now();

  tracker.record_corrupt(t0, &cfg);
  assert_eq!(tracker.health(), DriveHealth::Degraded);
  assert!(tracker.is_corrupt_degraded());
  assert!(tracker.record_ok(Duration::from_millis(10), t0, &cfg));
  assert_eq!(tracker.health(), DriveHealth::Healthy);
  assert!(!tracker.is_corrupt_degraded());

  tracker.record_slow(t0, &cfg);
  assert!(!tracker.record_ok(Duration::from_millis(150), t0, &cfg));
  assert_eq!(tracker.health(), DriveHealth::Degraded);
  assert!(tracker.record_ok(Duration::from_millis(20), t0, &cfg));
  assert_eq!(tracker.health(), DriveHealth::Healthy);

  tracker.mark_circuit_open(t0);
  assert_eq!(tracker.health(), DriveHealth::CircuitOpen);
  assert!(tracker.is_circuit_open(t0 + Duration::from_secs(1), &cfg));
  assert!(HealthCfg::default().slow_threshold <= Duration::from_millis(30));

  let mut lat_tracker = DriveHealthTracker::default();
  assert_eq!(lat_tracker.p95_ns(), None);
  for ms in [1_u64, 2, 3, 4, 5, 6, 7, 20] {
    lat_tracker.record_ok(Duration::from_millis(ms), t0, &cfg);
  }
  assert_eq!(
    lat_tracker.p95_ns(),
    Some(Duration::from_millis(20).as_nanos() as u64)
  );
}

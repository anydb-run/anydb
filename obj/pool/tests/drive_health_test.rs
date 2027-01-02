//! Regression tests for per-drive health tracking and circuit-breaker cooldown.

#[path = "../src/health.rs"]
mod health;

use std::time::{Duration, Instant};

use anydb_spi_obj::ObjErr;
use health::{
  DriveHealth, DriveHealthTracker, DriveRecoveryClass, HealthCfg, ShardReadCost, ShardReadRepair,
};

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
  assert_eq!(tracker.health(), DriveHealth::Returning);
  let dbg = format!("{tracker:?}");
  assert!(dbg.contains("consecutive_faults: 0,"), "{dbg}");
  assert!(dbg.contains("consecutive_slow: 0,"), "{dbg}");

  // One fresh fault while Returning trips back to Suspect instead of Healthy.
  tracker.record_err(after, &cfg);
  assert_eq!(tracker.health(), DriveHealth::Suspect);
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
  assert_eq!(tracker.health(), DriveHealth::Suspect);
  assert!(tracker.is_corrupt_suspect());
  assert!(tracker.record_ok(Duration::from_millis(10), t0, &cfg));
  assert_eq!(tracker.health(), DriveHealth::Healthy);
  assert!(!tracker.is_corrupt_suspect());

  tracker.record_slow(t0, &cfg);
  assert!(!tracker.record_ok(Duration::from_millis(150), t0, &cfg));
  assert_eq!(tracker.health(), DriveHealth::Suspect);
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

  // Verify ShardReadCost ordering, ShardReadRepair sticky tracking, and recovery duration tiers.
  assert!(ShardReadCost::Local.rank() < ShardReadCost::SameNode.rank());
  assert!(ShardReadCost::SameNode.rank() < ShardReadCost::Unknown.rank());
  assert!(ShardReadCost::Unknown.rank() < ShardReadCost::Remote.rank());

  let repair = ShardReadRepair::default();
  assert!(!repair.needed(true));
  repair.observe_err(&ObjErr::NotFound);
  assert!(repair.needed(true));
  assert!(!repair.needed(false));
  repair.observe_err(&ObjErr::Corrupt {
    expected: 1,
    actual: 2,
  });
  assert!(repair.needed(false));

  for (offline_dur, want) in [
    (Duration::from_secs(10), DriveRecoveryClass::Short),
    (Duration::from_secs(120), DriveRecoveryClass::Medium),
    (Duration::from_secs(900), DriveRecoveryClass::Long),
  ] {
    let mut rec = DriveHealthTracker::default();
    rec.mark_circuit_open(t0);
    assert!(!rec.should_skip(t0 + offline_dur, &cfg));
    assert_eq!(rec.last_recovery_class(), Some(want));
  }
}

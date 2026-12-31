//! Regression coverage for HG1_34 prune shrinkage and the single-flight ceiling.

use core::time::Duration;

use hio_ctrl::{SingleFlight, WindowRateLimiter};

/// One millisecond in nanoseconds.
const MS_NS: u64 = 1_000_000;

#[test]
fn prune_releases_arena_capacity_after_a_key_burst() {
  let mut lim = WindowRateLimiter::<u64>::new(1, Duration::from_millis(1));
  for key in 0..4_096_u64 {
    assert!(lim.allow(key, 0), "fresh key {key} must pass");
  }
  assert_eq!(lim.len(), 4_096);
  assert_eq!(lim.slot_len(), 4_096);
  assert!(lim.slot_capacity() >= 4_096);
  assert!(lim.bucket_capacity() > 0);

  lim.prune(5 * MS_NS);
  assert!(lim.is_empty());
  assert_eq!(lim.slot_len(), 0);
  assert_eq!(lim.slot_capacity(), 0);
  assert_eq!(lim.bucket_capacity(), 0);

  // The limiter still works after the arena was released.
  assert!(lim.allow(7, 5 * MS_NS));
  assert_eq!(lim.count(&7, 5 * MS_NS), 1);
}

#[test]
fn prune_compacts_survivors_and_keeps_every_link_intact() {
  let mut lim = WindowRateLimiter::<u64>::new(1, Duration::from_millis(10));
  for key in 0..1_024_u64 {
    assert!(lim.allow(key, key * MS_NS), "key {key} must pass");
  }
  // Keys whose stamp is at least 10ms old expire; the last nine survive.
  lim.prune(1_024 * MS_NS);
  assert_eq!(lim.len(), 9);
  assert_eq!(lim.slot_len(), 9);
  assert!(
    lim.slot_capacity() < 1_024,
    "capacity must drop with the arena"
  );
  assert!(lim.bucket_capacity() < 1_024);

  for key in 1_015..1_024_u64 {
    assert_eq!(lim.count(&key, 1_024 * MS_NS), 1, "key {key} survives");
  }
  for key in 0..1_015_u64 {
    assert_eq!(lim.count(&key, 1_024 * MS_NS), 0, "key {key} expired");
  }
  // A surviving key still holds its single event inside the window.
  assert!(!lim.allow(1_020, 1_024 * MS_NS));
  // An evicted key starts a fresh window.
  assert!(lim.allow(3, 1_024 * MS_NS));
  assert_eq!(lim.len(), 10);
}

#[test]
fn single_flight_enter_respects_the_key_ceiling() {
  let sf = SingleFlight::<u32>::with_max_keys(2);
  assert_eq!(sf.max_keys(), 2);
  assert!(sf.is_empty());

  let lead0 = sf.enter(0).expect("first key");
  let _lead1 = sf.enter(1).expect("second key");
  assert_eq!(sf.len(), 2);

  // A third distinct key is refused instead of growing the table.
  assert!(sf.enter(2).is_none());
  assert_eq!(sf.len(), 2);
  // An already tracked key still reports its leader.
  assert!(sf.enter(0).is_none());
  assert!(sf.is_leader(&0));

  // Finishing a leader frees one slot for a pending key.
  drop(lead0);
  assert_eq!(sf.len(), 1);
  assert!(!sf.is_leader(&0));
  let _lead2 = sf.enter(2).expect("slot freed by the finished leader");
  assert_eq!(sf.len(), 2);

  let zero = SingleFlight::<u32>::with_max_keys(0);
  assert!(zero.enter(0).is_none());
}

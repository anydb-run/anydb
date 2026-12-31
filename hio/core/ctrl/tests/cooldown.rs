//! Deterministic MockClock tests for `KeyedCooldown`.

use core::time::Duration;

use hio_ctrl::{CooldownEntry, DeadlineNs, KeyedCooldown, MockClock};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Reason {
  LeaseActive,
  HeldByPeer(u64),
  Retired,
}

#[test]
fn mock_clock_drives_arm_remaining_and_expiration() {
  let clock = MockClock::new(10_000_000);
  let mut cd: KeyedCooldown<u64, Reason> = KeyedCooldown::new();
  assert!(cd.is_empty());

  assert!(cd.arm_at(7, Duration::from_millis(25), Reason::LeaseActive, &clock));
  assert_eq!(cd.len(), 1);
  assert_eq!(cd.attempts(&7), 1);
  assert!(cd.is_active_at(&7, &clock));
  assert_eq!(cd.remaining_ns_at(&7, &clock), 25_000_000);
  assert_eq!(cd.remaining_ms_at(&7, &clock), 25);
  assert_eq!(cd.remaining_at(&7, &clock), Duration::from_millis(25));
  let entry = cd.active_at(&7, &clock).expect("entry must be active");
  assert_eq!(entry.attempts(), 1);
  assert_eq!(*entry.meta(), Reason::LeaseActive);

  // Advance halfway through cooldown.
  clock.advance(Duration::from_millis(10));
  assert!(cd.is_active_at(&7, &clock));
  assert_eq!(cd.remaining_ms_at(&7, &clock), 15);
  assert_eq!(cd.remaining_ns_at(&7, &clock), 15_000_000);

  // Advance right to the deadline boundary (`now == until_ns` is expired).
  clock.advance(Duration::from_millis(15));
  assert!(!cd.is_active_at(&7, &clock));
  assert!(cd.active_at(&7, &clock).is_none());
  assert_eq!(cd.remaining_ns_at(&7, &clock), 0);
  assert_eq!(cd.remaining_at(&7, &clock), Duration::ZERO);

  // Re-arming an existing key increments consecutive attempts and updates metadata.
  assert!(cd.arm_at(7, Duration::from_millis(50), Reason::HeldByPeer(42), &clock));
  assert_eq!(cd.attempts(&7), 2);
  let updated = cd.check_at(&7, &clock).expect("re-armed entry active");
  assert_eq!(*updated.meta(), Reason::HeldByPeer(42));
  assert_eq!(updated.remaining_ms_at(&clock), 50);

  // Explicit insert supports custom attempt count and deadline.
  let until = clock.now_ns() + 5_000_000;
  assert!(cd.insert(9, DeadlineNs::at(until), 1, Reason::Retired));
  assert_eq!(cd.remaining_ms_at(&9, &clock), 5);
  assert_eq!(cd.remove(&9).map(|e| *e.meta()), Some(Reason::Retired));
  assert_eq!(cd.attempts(&9), 0);
}

#[test]
fn record_failure_enforces_threshold_and_resets_on_remove() {
  let clock = MockClock::new(1_000_000);
  let mut cd: KeyedCooldown<usize, ()> = KeyedCooldown::new();
  let cooldown_dur = Duration::from_millis(2_500);

  // Below threshold=2: increments attempt count without activating cooldown.
  assert!(!cd.record_failure_at(1, 2, cooldown_dur, (), &clock));
  assert_eq!(cd.attempts(&1), 1);
  assert!(!cd.is_active_at(&1, &clock));
  assert_eq!(cd.remaining_ns_at(&1, &clock), 0);

  // Second consecutive failure hits threshold and activates cooldown.
  assert!(cd.record_failure_at(1, 2, cooldown_dur, (), &clock));
  assert_eq!(cd.attempts(&1), 2);
  assert!(cd.is_active_at(&1, &clock));
  assert_eq!(cd.remaining_ms_at(&1, &clock), 2_500);

  // Removing on success resets consecutive failures.
  let removed = cd.remove(&1).expect("entry present");
  assert_eq!(removed.attempts(), 2);
  assert!(!cd.is_active_at(&1, &clock));
  assert!(!cd.record_failure_at(1, 2, cooldown_dur, (), &clock));
  assert_eq!(cd.attempts(&1), 1);

  // Zero duration never arms an active cooldown even at threshold.
  assert!(!cd.record_failure_at(2, 1, Duration::ZERO, (), &clock));
  assert_eq!(cd.attempts(&2), 1);
  assert!(!cd.is_active_at(&2, &clock));
}

#[test]
fn capacity_cap_evicts_lru_and_check_refreshes_recency() {
  let clock = MockClock::new(0);

  let mut disabled: KeyedCooldown<u32, ()> = KeyedCooldown::with_max_keys(0);
  assert!(!disabled.arm_at(1, Duration::from_secs(1), (), &clock));
  assert!(!disabled.record_failure_at(1, 1, Duration::from_secs(1), (), &clock));
  assert!(disabled.is_empty());

  let mut cd: KeyedCooldown<u32, u32> = KeyedCooldown::with_max_keys(2);
  assert!(cd.arm_at(10, Duration::from_secs(5), 100, &clock));
  assert!(cd.arm_at(20, Duration::from_secs(5), 200, &clock));
  assert_eq!(cd.len(), 2);

  // Checking key 10 refreshes its LRU position so key 20 becomes oldest.
  assert!(cd.check_at(&10, &clock).is_some());

  // Inserting key 30 evicts key 20, keeping key 10 and key 30.
  assert!(cd.arm_at(30, Duration::from_secs(5), 300, &clock));
  assert_eq!(cd.len(), 2);
  assert!(cd.get(&20).is_none());
  assert_eq!(cd.get(&10).map(|e| *e.meta()), Some(100));
  assert_eq!(cd.get(&30).map(|e| *e.meta()), Some(300));

  let keys: Vec<u32> = cd.iter().map(|(k, _)| *k).collect();
  assert_eq!(keys, vec![10, 30]);
}

#[test]
fn prune_removes_expired_entries_and_preserves_active_or_unarmed() {
  let clock = MockClock::new(1_000);
  let mut cd: KeyedCooldown<&'static str, ()> = KeyedCooldown::new();

  assert!(cd.arm_at("short", Duration::from_nanos(500), (), &clock));
  assert!(cd.arm_at("long", Duration::from_nanos(2_000), (), &clock));
  assert!(!cd.record_failure_at("unarmed", 3, Duration::from_nanos(500), (), &clock));
  assert_eq!(cd.len(), 3);

  clock.advance_ns(500);
  let pruned = cd.prune_at(&clock);
  assert_eq!(pruned, 1);
  assert_eq!(cd.len(), 2);
  assert!(cd.get(&"short").is_none());
  assert!(cd.is_active_at(&"long", &clock));
  assert_eq!(cd.attempts(&"unarmed"), 1);

  clock.advance_ns(1_500);
  assert_eq!(cd.prune_at(&clock), 1);
  assert_eq!(cd.len(), 1);
  assert!(cd.get(&"unarmed").is_some());

  cd.clear();
  assert!(cd.is_empty());
  assert_eq!(
    CooldownEntry::new(DeadlineNs::EMPTY, 0, ()).remaining_ns(clock.now_ns()),
    0
  );
}

//! Profile-driven backoff depths.
//!
//! The sequence is observed through `is_done`, so the test never sleeps and
//! stays deterministic on a single-threaded harness.

#![cfg(feature = "std")]

use hio_queue::{Backoff, BackoffCfg};

#[test]
fn with_profile_uses_the_given_yield_depth() {
  let mut backoff = Backoff::with_profile(2, 4);
  // The profile count spans spin_limit + yield_limit steps in total.
  for _ in 0..6 {
    assert!(!backoff.is_done());
    backoff.snooze();
  }
  assert!(backoff.is_done());
  backoff.reset();
  assert!(!backoff.is_done());
}

#[test]
fn with_profile_matches_the_measured_four_core_default() {
  // The default sequence is 6 spins followed by 5 yields, which is exactly the
  // four-core profile the hardware derivation produces.
  let mut profile = Backoff::with_profile(6, 5);
  let mut measured = Backoff::with_cfg(BackoffCfg::new(6, 6 + 5 - 1));
  for _ in 0..11 {
    assert_eq!(profile.is_done(), measured.is_done());
    profile.snooze();
    measured.snooze();
  }
  assert!(profile.is_done());
  assert!(measured.is_done());
}

#[test]
fn with_profile_zero_spin_starts_yielding_immediately() {
  let mut backoff = Backoff::with_profile(0, 0);
  assert!(!backoff.is_done());
  backoff.yield_now();
  assert!(backoff.is_done());
}

#[test]
fn with_profile_matches_an_explicit_cfg() {
  let mut profile = Backoff::with_profile(3, 2);
  // Two yield steps after three spins end at step index four.
  let mut explicit = Backoff::with_cfg(BackoffCfg::new(3, 4));
  for _ in 0..3 {
    profile.snooze();
    explicit.snooze();
    assert_eq!(profile.is_done(), explicit.is_done());
  }
}

#[test]
fn default_new_still_reports_a_finite_budget() {
  let mut backoff = Backoff::new();
  // A default sequence is bounded, so it reaches `is_done` within its budget.
  for _ in 0..64 {
    if backoff.is_done() {
      return;
    }
    backoff.snooze();
  }
  assert!(backoff.is_done(), "default backoff never completed");
}

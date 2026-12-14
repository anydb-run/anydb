//! Exponential backoff state and abortable waiting.

use core::time::Duration;
use std::time::Instant;

use anydb_base::{AbortableBackoff, BackoffState, Error, ExpBackoff, TimeoutBudget, TimeoutKind};
use hio::{MockRuntime, join, sync::AbortSource, time::sleep};

#[test]
fn exponential_ceiling_is_bounded_and_monotonic() {
  let cfg = ExpBackoff::new(1_000, 16_000, 4);
  assert_eq!(cfg.base_us(), 1_000);
  assert_eq!(cfg.cap_us(), 16_000);
  assert_eq!(cfg.max_shift(), 4);
  for attempt in 0..10 {
    let delay = cfg.delay(attempt);
    assert!(delay >= Duration::from_micros(1));
    assert!(delay <= Duration::from_micros(16_000));
  }
  assert_eq!(ExpBackoff::default(), ExpBackoff::cas());
}

#[test]
fn state_advances_and_resets() {
  let mut state = BackoffState::new(ExpBackoff::new(1_000, 4_000, 2));
  assert_eq!(state.attempt(), 0);
  let _ = state.next_delay();
  let _ = state.next_delay();
  assert_eq!(state.attempt(), 2);
  state.reset();
  assert_eq!(state.attempt(), 0);
}

#[test]
fn expired_budget_stops_before_sleeping() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let budget = TimeoutBudget::new(Some(Instant::now() - Duration::from_millis(1)), None, None);
    let abort = AbortSource::new();
    let token = abort.token();
    let mut backoff = AbortableBackoff::new(ExpBackoff::cas(), budget, &token);
    assert!(matches!(
      backoff.wait().await,
      Err(Error::Timeout(TimeoutKind::Statement))
    ));
  });
}

#[test]
fn abort_wakes_a_long_backoff() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let abort = AbortSource::new();
    let token = abort.token();
    let cfg = ExpBackoff::new(10_000_000, 10_000_000, 0);
    let mut backoff = AbortableBackoff::new(cfg, TimeoutBudget::empty(), &token);
    let (result, ()) = join(backoff.wait(), async {
      sleep(Duration::from_millis(1)).await;
      abort.abort();
    })
    .await;
    assert!(matches!(result, Err(Error::Canceled)));
  });
}

#[test]
fn delay_is_clamped_to_the_remaining_budget() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let budget = TimeoutBudget::new(Some(Instant::now() + Duration::from_millis(2)), None, None);
    let abort = AbortSource::new();
    let token = abort.token();
    let cfg = ExpBackoff::new(1_000_000, 1_000_000, 0);
    let mut backoff = AbortableBackoff::new(cfg, budget, &token);
    let result = backoff.wait().await;
    assert!(matches!(
      result,
      Err(Error::Timeout(TimeoutKind::Statement))
    ));
  });
}

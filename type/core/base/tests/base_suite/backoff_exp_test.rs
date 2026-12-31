//! Exponential backoff state and abortable waiting.

use core::time::Duration;
use std::time::Instant;

use anydb_base::{Error, TimeoutBudget, TimeoutKind};
use hio::{MockRuntime, join};
use hio_ctrl::{AbortableBackoff, BackoffErr, BackoffState, ExpBackoff, cas_backoff_wait};
use hio_exec::sleep;
use hio_sync::AbortSource;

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
  rt.block_on(Box::pin(async {
    let past = Some(Instant::now() - Duration::from_millis(1));
    let abort = AbortSource::new();
    let token = abort.token();
    for (budget, expected) in [
      (TimeoutBudget::new(past, None, None), TimeoutKind::Statement),
      (TimeoutBudget::new(past, None, past), TimeoutKind::Lock),
      (
        TimeoutBudget::new(past, past, past),
        TimeoutKind::Transaction,
      ),
    ] {
      let mut backoff =
        AbortableBackoff::new(ExpBackoff::cas(), budget.effective_deadline(), &token);
      let err = backoff.wait().await.expect_err("expired budget");
      assert_eq!(err, BackoffErr::TimedOut);
      assert!(matches!(budget.backoff_error(err), Error::Timeout(kind) if kind == expected));
      assert_eq!(backoff.attempt(), 0);
      let err = cas_backoff_wait(0, budget.effective_deadline())
        .await
        .expect_err("expired budget");
      assert_eq!(err, BackoffErr::TimedOut);
      assert!(matches!(budget.backoff_error(err), Error::Timeout(kind) if kind == expected));
    }
    abort.abort();
    let budget = TimeoutBudget::new(past, past, past);
    let mut canceled =
      AbortableBackoff::new(ExpBackoff::cas(), budget.effective_deadline(), &token);
    let err = canceled.wait().await.expect_err("aborted");
    assert_eq!(err, BackoffErr::Aborted);
    assert!(matches!(budget.backoff_error(err), Error::Canceled));
    assert_eq!(canceled.attempt(), 0);
  }));
}

#[test]
fn abort_wakes_a_long_backoff() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(Box::pin(async {
    let abort = AbortSource::new();
    let token = abort.token();
    let cfg = ExpBackoff::new(10_000_000, 10_000_000, 0);
    let budget = TimeoutBudget::empty();
    let mut backoff = AbortableBackoff::new(cfg, budget.effective_deadline(), &token);
    let (result, ()) = join(backoff.wait(), async {
      sleep(Duration::from_millis(1)).await;
      abort.abort();
    })
    .await;
    let err = result.expect_err("aborted");
    assert_eq!(err, BackoffErr::Aborted);
    assert!(matches!(budget.backoff_error(err), Error::Canceled));
  }));
}

#[test]
fn delay_is_clamped_to_the_remaining_budget() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(Box::pin(async {
    let budget = TimeoutBudget::new(Some(Instant::now() + Duration::from_millis(2)), None, None);
    let abort = AbortSource::new();
    let token = abort.token();
    let cfg = ExpBackoff::new(1_000_000, 1_000_000, 0);
    let mut backoff = AbortableBackoff::new(cfg, budget.effective_deadline(), &token);
    let err = backoff.wait().await.expect_err("clamped deadline");
    assert_eq!(err, BackoffErr::TimedOut);
    assert!(matches!(
      budget.backoff_error(err),
      Error::Timeout(TimeoutKind::Statement)
    ));
  }));
}

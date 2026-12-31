//! Cooperative flow budget and abort behaviour against the deterministic mock runtime.

use std::{
  cell::Cell,
  error,
  future::poll_fn,
  task::Poll,
  time::{Duration, Instant},
};

use anydb_base::{FlowError, TimeoutBudget, TimeoutKind, with_budget};
use hio::MockRuntime;
use hio_exec::sleep;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn with_budget_prefers_abort_over_simultaneous_expiry_and_skips_prechecked_poll() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let past = Instant::now() - Duration::from_millis(1);
    let polls = Cell::new(0_usize);
    let fut = poll_fn(|_cx| {
      polls.set(polls.get() + 1);
      Poll::<()>::Pending
    });
    let expired = with_budget(
      fut,
      TimeoutBudget::new(Some(past), None, None),
      Instant::now(),
      None,
    )
    .await;
    assert!(matches!(
      expired,
      Err(FlowError::Timeout(TimeoutKind::Statement))
    ));
    assert_eq!(polls.get(), 0);

    let now = Instant::now();
    let deadline = now + Duration::from_millis(1);
    let source = AbortSource::new();
    let token = source.token();
    let inner_polls = Cell::new(0_usize);
    let pending = poll_fn(|_cx| {
      inner_polls.set(inner_polls.get() + 1);
      Poll::<()>::Pending
    });
    let guarded = with_budget(
      pending,
      TimeoutBudget::new(None, Some(deadline), None),
      now,
      Some(&token),
    );
    sleep(Duration::from_millis(5)).await;
    source.abort();
    let out = guarded.await;
    assert!(matches!(out, Err(FlowError::Canceled)));
    assert_eq!(inner_polls.get(), 1);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

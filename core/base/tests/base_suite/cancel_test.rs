//! Joint deadline and abort race for guarded storage calls.

use core::{
  convert::Infallible,
  future::{pending, ready},
};
use std::time::{Duration, Instant};

use anydb_base::{GuardedError, TimeoutBudget, TimeoutKind, guarded, guarded_wait};
use hio::{MockRuntime, join};
use hio_sync::AbortSource;

async fn pending_result() -> Result<(), Infallible> {
  pending::<()>().await;
  Ok(())
}

#[test]
fn expired_budget_wins_over_a_pending_call() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let budget = TimeoutBudget::new(Some(Instant::now() + Duration::from_millis(1)), None, None);
    let abort = AbortSource::new();
    let result = guarded(pending_result(), budget, &abort.token()).await;
    assert!(matches!(
      result,
      Err(GuardedError::Expired(TimeoutKind::Statement))
    ));
  });
}

#[test]
fn transaction_deadline_reports_transaction_kind() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let budget = TimeoutBudget::new(None, Some(Instant::now() + Duration::from_millis(1)), None);
    let abort = AbortSource::new();
    let result = guarded(pending_result(), budget, &abort.token()).await;
    assert!(matches!(
      result,
      Err(GuardedError::Expired(TimeoutKind::Transaction))
    ));
  });
}

#[test]
fn lock_deadline_reports_lock_kind() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let budget = TimeoutBudget::new(None, None, Some(Instant::now() + Duration::from_millis(1)));
    let abort = AbortSource::new();
    let result = guarded(pending_result(), budget, &abort.token()).await;
    assert!(matches!(
      result,
      Err(GuardedError::Expired(TimeoutKind::Lock))
    ));
  });
}

#[test]
fn earliest_deadline_kind_wins_over_later_deadlines() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let now = Instant::now();
    // The transaction deadline is the earliest, so it must not be reported as
    // a statement timeout even though a statement deadline also exists.
    let budget = TimeoutBudget::new(
      Some(now + Duration::from_millis(50)),
      Some(now + Duration::from_millis(1)),
      Some(now + Duration::from_millis(100)),
    );
    let abort = AbortSource::new();
    let result = guarded(pending_result(), budget, &abort.token()).await;
    assert!(matches!(
      result,
      Err(GuardedError::Expired(TimeoutKind::Transaction))
    ));
  });
}

#[test]
fn equal_lock_and_statement_deadlines_report_lock() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let deadline = Instant::now() + Duration::from_millis(1);
    let budget = TimeoutBudget::new(Some(deadline), None, Some(deadline));
    let abort = AbortSource::new();
    let result = guarded(pending_result(), budget, &abort.token()).await;
    assert!(matches!(
      result,
      Err(GuardedError::Expired(TimeoutKind::Lock))
    ));
  });
}

#[test]
fn expired_transaction_wins_over_an_earlier_statement_deadline() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let now = Instant::now();
    // The statement deadline is chronologically earlier, but an expired
    // transaction deadline is FATAL and must not degrade to a statement one.
    let budget = TimeoutBudget::new(
      Some(now - Duration::from_millis(10)),
      Some(now - Duration::from_millis(5)),
      None,
    );
    let abort = AbortSource::new();
    let result = guarded(pending_result(), budget, &abort.token()).await;
    assert!(matches!(
      result,
      Err(GuardedError::Expired(TimeoutKind::Transaction))
    ));
  });
}

#[test]
fn already_expired_budget_prechecks_the_exact_kind() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let budget = TimeoutBudget::new(None, Some(Instant::now() - Duration::from_millis(1)), None);
    let abort = AbortSource::new();
    let result = guarded_wait(async { pending::<()>().await }, budget, &abort.token()).await;
    assert!(matches!(
      result,
      Err(GuardedError::Expired(TimeoutKind::Transaction))
    ));
  });
}

#[test]
fn abort_wakes_a_call_without_a_deadline() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let abort = AbortSource::new();
    let token = abort.token();
    let (result, ()) = join(
      guarded_wait(
        async { pending::<()>().await },
        TimeoutBudget::empty(),
        &token,
      ),
      async { abort.abort() },
    )
    .await;
    assert!(matches!(result, Err(GuardedError::Aborted)));
  });
}

#[test]
fn prechecked_abort_overrides_ready_future_while_active_budget_completes() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let abort = AbortSource::new();
    let active = guarded(
      ready(Ok::<u32, Infallible>(42)),
      TimeoutBudget::new(Some(Instant::now() + Duration::from_secs(1)), None, None),
      &abort.token(),
    )
    .await;
    assert!(matches!(active, Ok(42)));

    abort.abort();
    let cancelled = guarded(
      ready(Ok::<u32, Infallible>(42)),
      TimeoutBudget::new(Some(Instant::now() + Duration::from_secs(1)), None, None),
      &abort.token(),
    )
    .await;
    assert!(matches!(cancelled, Err(GuardedError::Aborted)));
  });
}

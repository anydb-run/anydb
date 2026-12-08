//! Joint deadline and abort race for guarded storage calls.

use core::{convert::Infallible, future::pending};
use std::time::{Duration, Instant};

use anydb_base::{GuardedError, TimeoutBudget, TimeoutKind, guarded, guarded_wait};
use hio::{MockRuntime, join, sync::AbortSource};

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

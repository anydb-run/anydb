//! Deadline and cancellation behaviour of the budget combinator against the
//! mock runtime.

use std::{
  error, io,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{TimeoutBudget, TimeoutKind};
use anydb_flow::{FlowError, with_budget};
use hio::{MockRuntime, sync::AbortSource, time::sleep};

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn with_budget_times_out_and_cancels() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let now = Instant::now();
    let deadline = now + Duration::from_millis(3);
    let timed = TimeoutBudget::new(Some(deadline), None, None);
    let out = with_budget(sleep(Duration::from_millis(50)), timed, now, None).await;
    match out {
      Err(FlowError::Timeout(kind)) => assert_eq!(kind, TimeoutKind::Statement),
      _ => return Err(io::Error::other("expected a budget timeout").into()),
    }

    let source = Rc::new(AbortSource::new());
    let token = source.token();
    let flag = Rc::clone(&source);
    hio::spawn_local(async move {
      sleep(Duration::from_millis(1)).await;
      flag.abort();
    })
    .detach();
    let out = with_budget(
      sleep(Duration::from_millis(50)),
      TimeoutBudget::empty(),
      Instant::now(),
      Some(&token),
    )
    .await;
    assert!(matches!(out, Err(FlowError::Canceled)));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

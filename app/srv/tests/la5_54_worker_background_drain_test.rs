//! Regression tests for `LA5_54`: a SQL worker core notifies, then drains its
//! background tasks before the tenant plane closes.

use std::{
  cell::{Cell, RefCell},
  error,
  rc::Rc,
  time::Duration,
};

use anydb_net::Shutdown;
use anydb_pg_engine::AnyDbConfig;
use anydb_spi_type::EngineMask;
use anydb_srv::server::pg::{
  BACKGROUND_DRAIN_TIMEOUT, drain_worker_background_tasks, spawn_gc_recovery_task,
};
use hio::{MockRuntime, spawn_local};
use hio_exec::sleep;

mod support;

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn la5_54_drain_notifies_then_awaits_tasks_before_tenant_close() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let order = Rc::new(RefCell::new(Vec::<&'static str>::new()));
    let mut handle_li = Vec::new();
    for tag in ["peer_db", "invalidation"] {
      let task_stop = stop.clone();
      let task_order = Rc::clone(&order);
      handle_li.push(spawn_local(async move {
        task_stop.wait().await;
        // Finishing the wait is not enough: the drain has to await the task so
        // the tenant plane never closes underneath a running loop.
        sleep(Duration::from_millis(10)).await;
        task_order.borrow_mut().push(tag);
      }));
    }
    assert!(!stop.hit(), "the drain owns the stop notification");
    drain_worker_background_tasks(&stop, handle_li, Duration::from_secs(5)).await?;
    order.borrow_mut().push("tenant-close");
    assert!(stop.hit());
    let recorded = order.borrow();
    assert_eq!(recorded.len(), 3, "every task must finish before the close");
    assert_eq!(recorded[2], "tenant-close");
    assert!(recorded[..2].contains(&"peer_db"));
    assert!(recorded[..2].contains(&"invalidation"));
    Ok(())
  }))
}

#[test]
fn la5_54_drain_timeout_reports_the_pending_task_count() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let stop = Shutdown::new();
    // This task never observes the stop latch, so only the drain bound ends it.
    let handle = spawn_local(sleep(Duration::from_secs(60)));
    let err = drain_worker_background_tasks(&stop, vec![handle], Duration::from_millis(50))
      .await
      .expect_err("drain must report a task that ignores the stop latch");
    let msg = err.to_string();
    assert!(
      msg.contains("still running") && msg.contains("1 task"),
      "unexpected drain error: {msg}"
    );
    Ok(())
  }))
}

#[test]
fn la5_54_drained_tasks_release_their_references() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let payload = Rc::new(Cell::new(0_u32));
    let mut handle_li = Vec::new();
    for _ in 0..2 {
      let task_stop = stop.clone();
      let task_payload = Rc::clone(&payload);
      handle_li.push(spawn_local(async move {
        let _payload = task_payload;
        task_stop.wait().await;
      }));
    }
    assert_eq!(Rc::strong_count(&payload), 3);
    drain_worker_background_tasks(&stop, handle_li, Duration::from_secs(5)).await?;
    assert_eq!(
      Rc::strong_count(&payload),
      1,
      "a drained task left a reference behind"
    );
    Ok(())
  }))
}

#[test]
fn la5_54_gc_recovery_handle_is_drained_with_its_core() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(AnyDbConfig::default())?);
    engine
      .tenant_plane()
      .bootstrap_root(EngineMask::ALL)
      .await?;
    let stop = Shutdown::new();
    let handle = spawn_gc_recovery_task(Rc::clone(&engine), &stop)
      .map_err(|err| format!("spawn gc recovery task: {err}"))?;
    sleep(Duration::from_millis(20)).await;
    assert!(!stop.hit());
    // The first core keeps the recovery handle, so the stop notification is
    // what ends the loop before the core returns.
    drain_worker_background_tasks(&stop, vec![handle], BACKGROUND_DRAIN_TIMEOUT).await?;
    assert!(stop.hit());
    assert_eq!(
      Rc::strong_count(&engine),
      1,
      "the drained recovery task still holds an engine reference"
    );
    Ok(())
  }))
}

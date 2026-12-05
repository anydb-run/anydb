//! Bounded channel backpressure, cancellation and gated fan-out against the
//! mock runtime.

use std::{
  cell::Cell,
  error, io,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{TimeoutBudget, TimeoutKind};
use anydb_flow::{AdaptiveWindow, FlowError, WindowCfg, bounded_fanout, with_budget};
use hio::{MockRuntime, sync::AbortSource, time::sleep};

type TestResult = Result<(), Box<dyn error::Error>>;

fn window() -> AdaptiveWindow {
  AdaptiveWindow::new(WindowCfg {
    init_cwnd: 2,
    min_cwnd: 1,
    max_cwnd: 8,
    init_paging_size: 32,
    min_paging_size: 8,
    max_paging_size: 128,
    increase_step: 1,
    paging_step: 4,
    rtt_ceiling_us: 0,
  })
}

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
    Ok::<(), FlowError>(())
  })?;
  Ok(())
}

#[test]
fn fanout_respects_window_and_drains() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let win = Rc::new(window());
    let source = AbortSource::new();
    let token = source.token();
    let inflight = Rc::new(Cell::new(0usize));
    let peak = Rc::new(Cell::new(0usize));
    let in_worker = Rc::clone(&inflight);
    let peak_worker = Rc::clone(&peak);
    let job_li: Vec<u32> = (0..6).collect();
    let out = bounded_fanout(
      Rc::clone(&win),
      job_li,
      TimeoutBudget::empty(),
      &token,
      move |job| {
        let in_worker = Rc::clone(&in_worker);
        let peak_worker = Rc::clone(&peak_worker);
        async move {
          let cur = in_worker.get() + 1;
          in_worker.set(cur);
          if cur > peak_worker.get() {
            peak_worker.set(cur);
          }
          sleep(Duration::from_millis(1)).await;
          in_worker.set(in_worker.get() - 1);
          Ok::<u32, FlowError>(job)
        }
      },
    )
    .await;
    assert_eq!(out.len(), 6);
    assert!(
      out
        .iter()
        .enumerate()
        .all(|(idx, item)| matches!(item, Ok(val) if usize::try_from(*val) == Ok(idx)))
    );
    assert!(peak.get() <= 2, "window capped concurrent workers");
    assert_eq!(win.limit(), 2);
    Ok::<(), FlowError>(())
  })?;
  Ok(())
}

#[test]
fn dropping_fanout_cancels_worker_and_returns_permit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let win = Rc::new(window());
    let source = AbortSource::new();
    let token = source.token();
    let started = Rc::new(Cell::new(0usize));
    let completed = Rc::new(Cell::new(0usize));
    let started_worker = Rc::clone(&started);
    let completed_worker = Rc::clone(&completed);
    let job_li: Vec<u32> = (0..4).collect();
    let win_task = Rc::clone(&win);
    let runner = hio::spawn_local(async move {
      bounded_fanout(
        win_task,
        job_li,
        TimeoutBudget::empty(),
        &token,
        move |job| {
          let started_worker = Rc::clone(&started_worker);
          let completed_worker = Rc::clone(&completed_worker);
          async move {
            started_worker.set(started_worker.get() + 1);
            sleep(Duration::from_millis(5)).await;
            completed_worker.set(completed_worker.get() + 1);
            Ok::<u32, FlowError>(job)
          }
        },
      )
      .await
    });

    // Let the first workers take their permits and park inside the worker.
    sleep(Duration::from_millis(2)).await;
    assert!(started.get() > 0, "workers started before the drop");

    runner.abort();
    // The cancelled runner drops the fan-out future, whose guard cancels the
    // workers; further scheduler steps release their permits.
    sleep(Duration::from_millis(20)).await;
    assert_eq!(
      completed.get(),
      0,
      "workers were cancelled before finishing"
    );
    assert_eq!(win.available_permit(), win.limit());
    Ok::<(), FlowError>(())
  })?;
  Ok(())
}

#[test]
fn fanout_propagates_abort_to_every_job() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let win = Rc::new(window());
    let source = AbortSource::new();
    source.abort();
    let token = source.token();
    let job_li: Vec<u32> = (0..4).collect();
    let out = bounded_fanout(
      Rc::clone(&win),
      job_li,
      TimeoutBudget::empty(),
      &token,
      |job| async move { Ok::<u32, FlowError>(job) },
    )
    .await;
    assert_eq!(out.len(), 4);
    assert!(
      out
        .iter()
        .all(|item| matches!(item, Err(FlowError::Canceled)))
    );
    Ok::<(), FlowError>(())
  })?;
  Ok(())
}

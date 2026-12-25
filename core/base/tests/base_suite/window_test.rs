//! Adaptive window behaviour against the deterministic mock runtime.

use std::{
  cell::Cell,
  error,
  future::poll_fn,
  io,
  rc::Rc,
  task::Poll,
  time::{Duration, Instant},
};

use anydb_base::{AdaptiveWindow, FlowError, TimeoutBudget, TimeoutKind, WindowCfg, with_budget};
use hio::MockRuntime;
use hio_exec::sleep;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn error::Error>>;

fn cfg() -> WindowCfg {
  WindowCfg {
    init_cwnd: 4,
    min_cwnd: 1,
    max_cwnd: 16,
    init_paging_size: 64,
    min_paging_size: 8,
    max_paging_size: 512,
    increase_step: 1,
    paging_step: 4,
    rtt_ceiling_us: 0,
    transport_load_ceiling: 75,
  }
}

#[test]
fn slow_score_shrinks_and_healthy_sample_recovers() {
  let win = AdaptiveWindow::new(cfg());
  assert_eq!(win.limit(), 4);
  assert_eq!(win.paging_size(), 64);

  // A score above one shrinks the window proportionally instead of dividing
  // the raw score, so a single sample never collapses it to the floor.
  win.record_feedback(None, 8, 120);
  assert_eq!(win.limit(), 2);
  assert_eq!(win.paging_size(), 31);

  // One healthy sample above the slow-start threshold grows the window
  // additively, proving the throttle set the threshold to the shrunk window.
  win.record_feedback(None, 1, 120);
  assert_eq!(win.limit(), 3);

  // Healthy samples increase both additively up to their ceilings.
  for _ in 0..200 {
    win.record_feedback(None, 1, 120);
  }
  assert_eq!(win.limit(), 16);
  assert_eq!(win.paging_size(), 512);
}

#[test]
fn repeated_feedback_sequence_is_ignored_once() {
  let win = AdaptiveWindow::new(cfg());
  win.record_feedback(Some(1), 8, 10);
  assert_eq!(win.limit(), 2);
  // The same cached snapshot returned on later RPCs must not shrink again.
  win.record_feedback(Some(1), 8, 10);
  assert_eq!(win.limit(), 2);
  // A caller without a sequence number still applies every sample.
  win.record_feedback(None, 8, 10);
  assert_eq!(win.limit(), 1);
  win.record_feedback(Some(2), 8, 10);
  assert_eq!(win.limit(), 1);
}

#[test]
fn rtt_ceiling_throttles_a_healthy_score() {
  let win = AdaptiveWindow::new(WindowCfg {
    rtt_ceiling_us: 100,
    ..cfg()
  });
  win.record_feedback(None, 1, 101);
  assert_eq!(win.limit(), 2);
  win.record_feedback(None, 1, 100);
  assert_eq!(win.limit(), 3);
}

#[test]
fn transport_load_ceiling_throttles_and_recovers() {
  let win = AdaptiveWindow::new(cfg());
  assert_eq!(win.limit(), 4);

  // A load equal to the ceiling is still healthy and grows the window.
  win.record_transport_load(75);
  assert_eq!(win.limit(), 8);

  // One unit above the ceiling throttles with the smallest shrink step.
  win.record_transport_load(76);
  assert_eq!(win.limit(), 4);

  // An anomalous load clamps to the maximum shrink instead of overflowing.
  win.record_transport_load(u64::MAX);
  assert_eq!(win.limit(), 1);

  // Low load recovers along the regular healthy path.
  for _ in 0..4 {
    win.record_transport_load(0);
  }
  assert_eq!(win.limit(), 5);
}

#[test]
fn transport_load_combines_with_deduped_health_feedback() {
  let win = AdaptiveWindow::new(cfg());

  // The transport load alone throttles even when the health score is healthy.
  win.record_feedback_with_load(Some(1), 1, 0, 76);
  assert_eq!(win.limit(), 2);

  // The repeated health sequence is ignored, but the fresh low load recovers.
  win.record_feedback_with_load(Some(1), 8, 0, 0);
  assert_eq!(win.limit(), 3);

  // A heavier transport load dominates a healthy health score.
  win.record_feedback_with_load(Some(2), 1, 0, 76);
  assert_eq!(win.limit(), 2);
}

#[test]
fn lowered_window_blocks_and_resumes() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let win = AdaptiveWindow::new(cfg());
    let budget = TimeoutBudget::empty();
    let now = Instant::now();
    let p1 = win.acquire_permit(budget, now, None).await?;
    let p2 = win.acquire_permit(budget, now, None).await?;
    let p3 = win.acquire_permit(budget, now, None).await?;
    let p4 = win.acquire_permit(budget, now, None).await?;
    assert_eq!(win.limit(), 4);

    // Shrink to half while all four permits are leased out.
    win.record_feedback(None, 4, 50);
    assert_eq!(win.limit(), 2);

    let deadline = Instant::now() + Duration::from_millis(5);
    let timed = TimeoutBudget::new(Some(deadline), None, None);
    let blocked = win.acquire_permit(timed, Instant::now(), None).await;
    match blocked {
      Err(FlowError::Timeout(kind)) => assert_eq!(kind, TimeoutKind::Statement),
      _ => return Err(io::Error::other("expected a statement timeout").into()),
    }

    // Raising the limit releases the deficit and admits the next waiter.
    for _ in 0..5 {
      win.record_feedback(None, 1, 50);
    }
    assert_eq!(win.limit(), 7);
    let p5 = win.acquire_permit(budget, Instant::now(), None).await?;
    drop(p5);
    drop(p4);
    drop(p3);
    drop(p2);
    drop(p1);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn permit_timeout_reports_the_earliest_deadline_kind() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let win = AdaptiveWindow::new(WindowCfg {
      init_cwnd: 1,
      max_cwnd: 1,
      ..cfg()
    });
    let held = win
      .acquire_permit(TimeoutBudget::empty(), Instant::now(), None)
      .await?;
    let now = Instant::now();
    let budget = TimeoutBudget::new(
      Some(now + Duration::from_millis(50)),
      Some(now + Duration::from_millis(1)),
      None,
    );
    match win.acquire_permit(budget, now, None).await {
      Err(FlowError::Timeout(kind)) => assert_eq!(kind, TimeoutKind::Transaction),
      _ => return Err(io::Error::other("expected a transaction timeout").into()),
    }
    drop(held);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn aborted_token_cancels_permit_wait() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let win = AdaptiveWindow::new(cfg());
    let source = AbortSource::new();
    let token = source.token();
    source.abort();
    let out = win
      .acquire_permit(TimeoutBudget::empty(), Instant::now(), Some(&token))
      .await;
    match out {
      Err(FlowError::Canceled) => {}
      _ => return Err(io::Error::other("expected cancellation").into()),
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn aborted_token_cancels_a_blocked_permit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let win = AdaptiveWindow::new(WindowCfg {
      init_cwnd: 1,
      max_cwnd: 1,
      ..cfg()
    });
    let held = win
      .acquire_permit(TimeoutBudget::empty(), Instant::now(), None)
      .await?;
    // Cancel a waiter that is already blocked on the exhausted window, not one
    // rejected by the precheck.
    let source = Rc::new(AbortSource::new());
    let token = source.token();
    let flag = Rc::clone(&source);
    hio::spawn_local(async move {
      sleep(Duration::from_millis(1)).await;
      flag.abort();
    })
    .detach();
    let out = win
      .acquire_permit(TimeoutBudget::empty(), Instant::now(), Some(&token))
      .await;
    match out {
      Err(FlowError::Canceled) => {}
      _ => return Err(io::Error::other("expected a blocked permit to be canceled").into()),
    }
    drop(held);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn with_budget_prefers_abort_over_simultaneous_expiry_and_skips_prechecked_poll() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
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
  })?;
  Ok(())
}

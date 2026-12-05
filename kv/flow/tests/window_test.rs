//! Adaptive window behaviour against the deterministic mock runtime.

use std::{
  error, io,
  time::{Duration, Instant},
};

use anydb_base::{TimeoutBudget, TimeoutKind};
use anydb_flow::{AdaptiveWindow, FlowError, WindowCfg};
use hio::{MockRuntime, sync::AbortSource};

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
  }
}

#[test]
fn slow_score_shrinks_and_healthy_sample_recovers() {
  let win = AdaptiveWindow::new(cfg());
  assert_eq!(win.cwnd(), 4);
  assert_eq!(win.limit(), 4);
  assert_eq!(win.paging_size(), 64);

  // A score above one shrinks the window proportionally instead of dividing
  // the raw score, so a single sample never collapses it to the floor.
  win.record_feedback(8, 120);
  assert_eq!(win.cwnd(), 2);
  assert_eq!(win.limit(), 2);
  assert_eq!(win.ssthresh(), 2);
  assert_eq!(win.paging_size(), 31);

  // Healthy samples increase both additively up to their ceilings.
  for _ in 0..200 {
    win.record_feedback(1, 120);
  }
  assert_eq!(win.cwnd(), 16);
  assert_eq!(win.limit(), 16);
  assert_eq!(win.paging_size(), 512);
  assert_eq!(win.last_rtt_us(), 120);
}

#[test]
fn repeated_feedback_sequence_is_ignored_once() {
  let win = AdaptiveWindow::new(cfg());
  win.record_feedback_seq(1, 8, 10);
  assert_eq!(win.cwnd(), 2);
  // The same cached snapshot returned on later RPCs must not shrink again.
  win.record_feedback_seq(1, 8, 10);
  assert_eq!(win.cwnd(), 2);
  // A caller without a sequence number still applies every sample.
  win.record_feedback_seq(0, 8, 10);
  assert_eq!(win.cwnd(), 1);
  win.record_feedback_seq(2, 8, 10);
  assert_eq!(win.cwnd(), 1);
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
    assert_eq!(win.available_permit(), 0);

    // Shrink to half while all four permits are leased out.
    win.record_feedback(4, 50);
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
      win.record_feedback(1, 50);
    }
    assert_eq!(win.limit(), 7);
    let p5 = win.acquire_permit(budget, Instant::now(), None).await?;
    drop(p5);
    drop(p4);
    drop(p3);
    drop(p2);
    drop(p1);
    Ok::<(), FlowError>(())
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
    Ok::<(), FlowError>(())
  })?;
  Ok(())
}

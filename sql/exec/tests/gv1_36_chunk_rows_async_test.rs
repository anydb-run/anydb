//! Regressions for GV1_36 asynchronous chunk leaves: a reused future slot
//! drives each batch without per-batch boxing, restarts on `reset`, and
//! releases the in-flight pull when its waiter is dropped, cancelled or timed out.

use core::{
  error::Error,
  future::Future,
  pin::Pin,
  task::{Context, Poll, Waker},
};
use std::{
  cell::{Cell, RefCell, RefMut},
  rc::Rc,
  time::Duration,
};

use anydb_base::{OwnedDatum, TimeoutBudget, now_instant};
use anydb_exec::{ChunkRowsExec, DataRow, Error as ExecError, ExecContext, Result as ExecResult};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use hio::{MockRuntime, yield_now};
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn Error>>;

/// Yields one page per pull, with an empty page between two real ones.
struct PagedState {
  page_li: Vec<Vec<DataRow>>,
  cursor: usize,
}

impl PagedState {
  fn new() -> Self {
    Self {
      page_li: vec![
        vec![vec![OwnedDatum::Int8(1)]],
        Vec::new(),
        vec![vec![OwnedDatum::Int8(2)], vec![OwnedDatum::Int8(3)]],
      ],
      cursor: 0,
    }
  }

  async fn pull(&mut self) -> ExecResult<Option<Vec<DataRow>>> {
    let Some(page) = self.page_li.get(self.cursor) else {
      return Ok(None);
    };
    self.cursor = self.cursor.saturating_add(1);
    Ok(Some(page.clone()))
  }

  fn reset(&mut self) {
    self.cursor = 0;
  }
}

fn new_ctx() -> ExecContext<PgDialect, NoSysView, ScopedMemKvStore> {
  ExecContext::new_in(TimeoutBudget::empty())
}

/// Shared observation counters standing in for a transaction lease.
#[derive(Clone)]
struct Probe {
  lease: Rc<RefCell<()>>,
  pulls: Rc<Cell<usize>>,
  polls: Rc<Cell<usize>>,
  drops: Rc<Cell<usize>>,
  hang: Rc<Cell<bool>>,
}

impl Probe {
  fn new() -> Self {
    Self {
      lease: Rc::new(RefCell::new(())),
      pulls: Rc::new(Cell::new(0)),
      polls: Rc::new(Cell::new(0)),
      drops: Rc::new(Cell::new(0)),
      hang: Rc::new(Cell::new(false)),
    }
  }

  fn hanging() -> Self {
    let probe = Self::new();
    probe.set_hang(true);
    probe
  }

  fn set_hang(&self, hang: bool) {
    self.hang.set(hang);
  }

  fn pulls(&self) -> usize {
    self.pulls.get()
  }

  fn polls(&self) -> usize {
    self.polls.get()
  }

  fn drops(&self) -> usize {
    self.drops.get()
  }

  /// Whether a fresh transaction lease can be taken right now.
  fn lease_free(&self) -> bool {
    self.lease.try_borrow_mut().is_ok()
  }
}

/// Lease stand-in held by one live pull; dropping it releases the lease once.
struct InFlight<'a> {
  probe: Probe,
  _lease: RefMut<'a, ()>,
}

impl Drop for InFlight<'_> {
  fn drop(&mut self) {
    self
      .probe
      .drops
      .set(self.probe.drops.get().saturating_add(1));
  }
}

/// Hanging await point counting every poll, so a leaked task stays visible.
struct TrackedPending {
  probe: Probe,
}

impl Future for TrackedPending {
  type Output = ();

  fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
    self
      .probe
      .polls
      .set(self.probe.polls.get().saturating_add(1));
    Poll::Pending
  }
}

/// Probe-backed source whose pull holds the lease across its await points.
struct ProbeState {
  probe: Probe,
  page_li: Vec<Vec<DataRow>>,
  cursor: usize,
}

impl ProbeState {
  fn new(probe: Probe) -> Self {
    Self {
      probe,
      page_li: vec![
        vec![vec![OwnedDatum::Int8(1)]],
        vec![vec![OwnedDatum::Int8(2)]],
      ],
      cursor: 0,
    }
  }

  async fn pull(&mut self) -> ExecResult<Option<Vec<DataRow>>> {
    self
      .probe
      .pulls
      .set(self.probe.pulls.get().saturating_add(1));
    let lease = self
      .probe
      .lease
      .try_borrow_mut()
      .map_err(|_| ExecError::Invalid("transaction lease busy"))?;
    let _guard = InFlight {
      probe: self.probe.clone(),
      _lease: lease,
    };
    if self.probe.hang.get() {
      TrackedPending {
        probe: self.probe.clone(),
      }
      .await;
    }
    let Some(page) = self.page_li.get(self.cursor) else {
      return Ok(None);
    };
    self.cursor = self.cursor.saturating_add(1);
    Ok(Some(page.clone()))
  }

  fn reset(&mut self) {
    self.cursor = 0;
  }
}

fn probe_exec(probe: Probe) -> ChunkRowsExec {
  ChunkRowsExec::new_async(
    vec![SqlType::Int8],
    ProbeState::new(probe),
    ProbeState::pull,
    ProbeState::reset,
  )
}

/// Polls `fut` with a no-op waker until it is ready or `done` reports the state.
fn poll_until<F: Future>(
  fut: &mut Pin<Box<F>>,
  task_cx: &mut Context<'_>,
  done: impl Fn() -> bool,
) -> Poll<F::Output> {
  loop {
    let poll = fut.as_mut().poll(task_cx);
    if poll.is_ready() || done() {
      return poll;
    }
  }
}

/// Waits for the spawned probe task to reach a state before continuing.
async fn wait_for(probe: &Probe, pulls: usize) {
  for _ in 0..1024 {
    if probe.pulls() >= pulls {
      return;
    }
    yield_now().await;
  }
}

#[test]
fn async_chunk_leaf_skips_empty_pages_and_restarts_on_reset() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut exec = ChunkRowsExec::new_async(
      vec![SqlType::Int8],
      PagedState::new(),
      PagedState::pull,
      PagedState::reset,
    );
    let mut ctx = new_ctx();
    let mut out = Vec::new();
    while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
      out.extend(chunk.row_iter());
    }
    assert_eq!(
      out,
      vec![
        vec![OwnedDatum::Int8(1)],
        vec![OwnedDatum::Int8(2)],
        vec![OwnedDatum::Int8(3)],
      ]
    );
    // An exhausted source keeps reporting EOF instead of restarting itself.
    assert!(exec.next_chunk(&mut ctx).await?.is_none());

    exec.reset();
    let mut restarted = Vec::new();
    while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
      restarted.extend(chunk.row_iter());
    }
    assert_eq!(restarted, out);
    Ok::<(), Box<dyn Error>>(())
  }))?;
  Ok(())
}

#[test]
fn completed_pull_releases_lease_once_per_pull() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let probe = Probe::new();
    let mut exec = probe_exec(probe.clone());
    let mut ctx = new_ctx();
    let first = exec
      .next_chunk(&mut ctx)
      .await?
      .expect("first page must be produced");
    assert_eq!(
      first.row_iter().collect::<Vec<_>>(),
      vec![vec![OwnedDatum::Int8(1)]]
    );
    assert_eq!(probe.pulls(), 1);
    assert_eq!(probe.drops(), 1);
    assert!(probe.lease_free());

    assert!(exec.next_chunk(&mut ctx).await?.is_some());
    assert_eq!(probe.drops(), 2);
    assert!(exec.next_chunk(&mut ctx).await?.is_none());
    assert_eq!(probe.drops(), 3);
    assert!(probe.lease_free());
    Ok::<(), Box<dyn Error>>(())
  }))?;
  Ok(())
}

#[test]
fn dropping_suspended_waiter_releases_lease_and_keeps_leaf() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let probe = Probe::hanging();
    let mut exec = probe_exec(probe.clone());
    let mut ctx = new_ctx();
    let waker = Waker::noop();
    let mut task_cx = Context::from_waker(waker);
    let mut waiter = Box::pin(exec.next_chunk(&mut ctx));
    let first = poll_until(&mut waiter, &mut task_cx, || probe.pulls() == 1);
    assert!(first.is_pending(), "hanging pull must suspend the waiter");
    assert_eq!(probe.pulls(), 1);
    assert!(!probe.lease_free(), "in-flight pull must hold the lease");

    // A repeated poll re-enters the same suspended task instead of starting one.
    assert!(waiter.as_mut().poll(&mut task_cx).is_pending());
    assert_eq!(probe.polls(), 2);
    assert_eq!(probe.pulls(), 1);
    drop(waiter);

    assert_eq!(probe.drops(), 1, "cancelled pull must drop once");
    assert!(probe.lease_free(), "cancelled pull must release the lease");
    assert_eq!(
      probe.polls(),
      2,
      "dropped waiter must not poll the old task"
    );

    // The retained leaf starts a fresh pull instead of resuming the old one.
    probe.set_hang(false);
    let chunk = exec
      .next_chunk(&mut ctx)
      .await?
      .expect("fresh pull must yield a page");
    assert_eq!(
      chunk.row_iter().collect::<Vec<_>>(),
      vec![vec![OwnedDatum::Int8(1)]]
    );
    assert_eq!(probe.pulls(), 2);
    assert_eq!(probe.polls(), 2, "fresh pull must not poll the old task");
    assert_eq!(probe.drops(), 2, "completed pull must drop once");
    assert!(probe.lease_free());
    Ok::<(), Box<dyn Error>>(())
  }))?;
  Ok(())
}

#[test]
fn reset_after_dropped_waiter_restarts_from_first_page() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let probe = Probe::new();
    let mut exec = probe_exec(probe.clone());
    let mut ctx = new_ctx();
    let first = exec.next_chunk(&mut ctx).await?.expect("first page");
    assert_eq!(
      first.row_iter().collect::<Vec<_>>(),
      vec![vec![OwnedDatum::Int8(1)]]
    );
    assert_eq!(probe.drops(), 1);

    probe.set_hang(true);
    let waker = Waker::noop();
    let mut task_cx = Context::from_waker(waker);
    let mut waiter = Box::pin(exec.next_chunk(&mut ctx));
    let suspended = poll_until(&mut waiter, &mut task_cx, || probe.pulls() == 2);
    assert!(suspended.is_pending());
    assert!(!probe.lease_free());
    drop(waiter);
    assert_eq!(probe.drops(), 2);
    assert!(probe.lease_free());

    // Reset restarts the source and the next pull starts from the first page.
    exec.reset();
    probe.set_hang(false);
    let restarted = exec.next_chunk(&mut ctx).await?.expect("restarted page");
    assert_eq!(
      restarted.row_iter().collect::<Vec<_>>(),
      vec![vec![OwnedDatum::Int8(1)]]
    );
    assert_eq!(probe.pulls(), 3);
    assert_eq!(probe.drops(), 3);
    assert!(probe.lease_free());
    Ok::<(), Box<dyn Error>>(())
  }))?;
  Ok(())
}

#[test]
fn aborted_pull_releases_lease_and_keeps_leaf() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let probe = Probe::hanging();
    let mut exec = probe_exec(probe.clone());
    let source = Rc::new(AbortSource::new());
    let mut ctx = new_ctx().with_abort(source.token());
    let abort_task = Rc::clone(&source);
    let wait = probe.clone();
    hio::spawn_local(async move {
      wait_for(&wait, 1).await;
      abort_task.abort();
    })
    .detach();

    let err = exec
      .next_chunk(&mut ctx)
      .await
      .expect_err("cancelled pull must fail");
    assert!(matches!(err, ExecError::Canceled));
    assert_eq!(probe.pulls(), 1);
    assert_eq!(probe.drops(), 1);
    assert!(probe.lease_free());

    // The cancelled leaf keeps working once the next statement pulls again.
    probe.set_hang(false);
    let mut resume_ctx = new_ctx();
    let chunk = exec
      .next_chunk(&mut resume_ctx)
      .await?
      .expect("fresh pull after cancel");
    assert_eq!(
      chunk.row_iter().collect::<Vec<_>>(),
      vec![vec![OwnedDatum::Int8(1)]]
    );
    assert_eq!(probe.pulls(), 2);
    assert_eq!(probe.drops(), 2);
    assert!(probe.lease_free());
    Ok::<(), Box<dyn Error>>(())
  }))?;
  Ok(())
}

#[test]
fn timed_out_pull_releases_lease_and_keeps_leaf() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let probe = Probe::hanging();
    let mut exec = probe_exec(probe.clone());
    let deadline = now_instant() + Duration::from_millis(10);
    let mut ctx = ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(
      TimeoutBudget::new(Some(deadline), None, None),
    );
    let err = exec
      .next_chunk(&mut ctx)
      .await
      .expect_err("timed out pull must fail");
    assert!(matches!(err, ExecError::Timeout(_)));
    assert_eq!(probe.pulls(), 1);
    assert_eq!(probe.drops(), 1);
    assert!(probe.lease_free());

    probe.set_hang(false);
    let mut resume_ctx = new_ctx();
    let chunk = exec
      .next_chunk(&mut resume_ctx)
      .await?
      .expect("fresh pull after timeout");
    assert_eq!(
      chunk.row_iter().collect::<Vec<_>>(),
      vec![vec![OwnedDatum::Int8(1)]]
    );
    assert_eq!(probe.pulls(), 2);
    assert_eq!(probe.drops(), 2);
    assert!(probe.lease_free());
    Ok::<(), Box<dyn Error>>(())
  }))?;
  Ok(())
}

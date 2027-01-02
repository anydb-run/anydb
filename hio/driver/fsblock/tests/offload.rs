//! Concurrency, close-quota reservation, error/panic isolation, and teardown tests for [`OffloadPool`].

#![cfg(not(miri))]

#[cfg(feature = "test-support")]
use core::sync::atomic::AtomicU32;
use core::{
  pin::pin,
  sync::atomic::{AtomicBool, AtomicUsize, Ordering},
  task::{Context, Poll, Waker},
};
#[cfg(feature = "test-support")]
use std::task::Wake;
use std::{
  cell::Cell,
  future::Future,
  rc::Rc,
  sync::Arc,
  thread,
  time::{Duration, Instant},
};

use hio_fsblock::OffloadPool;
#[cfg(feature = "test-support")]
use hio_fsblock::{OffloadQuota, offload::JOB_INFLIGHT_MAX};
#[cfg(feature = "test-support")]
use hio_queue::park::{wait_timeout, wake_all};
use hio_trait::{AuxDrain, ErrorKind, IoError, IoResult, RemoteWake};

#[derive(Clone)]
struct CountWake(Arc<AtomicUsize>);

impl RemoteWake for CountWake {
  fn wake(&self) -> IoResult<()> {
    self.0.fetch_add(1, Ordering::AcqRel);
    Ok(())
  }
}

fn drive_pool<F: Future>(pool: &OffloadPool<CountWake>, fut: F) -> F::Output {
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  let deadline = Instant::now() + Duration::from_secs(5);
  loop {
    pool.drain();
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    assert!(Instant::now() < deadline, "offload future timed out");
    thread::sleep(Duration::from_millis(1));
  }
}

#[cfg(feature = "test-support")]
struct HitWake(Arc<AtomicUsize>);

#[cfg(feature = "test-support")]
impl Wake for HitWake {
  fn wake(self: Arc<Self>) {
    self.0.fetch_add(1, Ordering::AcqRel);
  }

  fn wake_by_ref(self: &Arc<Self>) {
    self.0.fetch_add(1, Ordering::AcqRel);
  }
}

#[cfg(feature = "test-support")]
fn make_count_waker(hits: Arc<AtomicUsize>) -> Waker {
  Waker::from(Arc::new(HitWake(hits)))
}

#[test]
fn offload_pool_runs_job_and_close_with_start_hook() {
  static STARTED: AtomicBool = AtomicBool::new(false);
  fn mark_start() {
    STARTED.store(true, Ordering::Release);
  }

  let wakes = Arc::new(AtomicUsize::new(0));
  let pool = OffloadPool::new(CountWake(Arc::clone(&wakes)), "fsblock-offload", mark_start);

  let val = drive_pool(&pool, pool.run_blocking(|| Ok(42_usize)));
  assert!(matches!(val, Ok(42)));
  assert!(STARTED.load(Ordering::Acquire));

  let closed = drive_pool(&pool, pool.run_close(|| Ok(7_usize)));
  assert!(matches!(closed, Ok(7)));
  assert!(wakes.load(Ordering::Acquire) >= 2);
}

#[test]
fn run_blocking_with_preserves_not_send_owner_and_cancel_defers_drop() {
  struct LocalOwner(Rc<Cell<u32>>);
  struct CancelDropFlag(Rc<Cell<bool>>);
  impl Drop for CancelDropFlag {
    fn drop(&mut self) {
      self.0.set(true);
    }
  }

  let wakes = Arc::new(AtomicUsize::new(0));
  let pool = OffloadPool::new(CountWake(Arc::clone(&wakes)), "fsblock-owner", || {});

  let tag = Rc::new(Cell::new(77_u32));
  let (res, owner) = drive_pool(
    &pool,
    pool.run_blocking_with(LocalOwner(Rc::clone(&tag)), || Ok(123_usize)),
  );
  assert!(matches!(res, Ok(123)));
  assert_eq!(owner.0.get(), 77);

  let dropped = Rc::new(Cell::new(false));
  let fut = Box::pin(
    pool.run_blocking_with(CancelDropFlag(Rc::clone(&dropped)), || {
      thread::sleep(Duration::from_millis(10));
      Ok(())
    }),
  );
  let mut fut = fut;
  let mut cx = Context::from_waker(Waker::noop());
  assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
  drop(fut);
  assert!(!dropped.get(), "cancelled job owner must wait for drain");

  let deadline = Instant::now() + Duration::from_secs(5);
  while !dropped.get() {
    pool.drain();
    assert!(Instant::now() < deadline, "cancelled owner drain timed out");
    thread::sleep(Duration::from_millis(1));
  }
}

#[test]
fn error_paths_and_worker_panic_isolation() {
  let wakes = Arc::new(AtomicUsize::new(0));
  let pool = OffloadPool::new(CountWake(Arc::clone(&wakes)), "fsblock-err", || {});

  let err_job = drive_pool(
    &pool,
    pool.run_blocking(|| Err::<usize, IoError>(IoError::new(ErrorKind::PermissionDenied))),
  );
  assert!(matches!(err_job, Err(ref err) if err.kind() == ErrorKind::PermissionDenied));

  let err_close = drive_pool(
    &pool,
    pool.run_close(|| Err::<usize, IoError>(IoError::new(ErrorKind::BrokenPipe))),
  );
  assert!(matches!(err_close, Err(ref err) if err.kind() == ErrorKind::BrokenPipe));

  let panicked = drive_pool(
    &pool,
    pool.run_blocking(|| -> IoResult<usize> { panic!("simulated worker panic") }),
  );
  assert!(matches!(panicked, Err(ref err) if err.kind() == ErrorKind::Other));

  let after = drive_pool(&pool, pool.run_blocking(|| Ok(99_usize)));
  assert!(matches!(after, Ok(99)));
}

#[cfg(feature = "test-support")]
#[test]
fn close_quota_bypasses_saturated_job_quota_and_cleans_orphans() {
  struct CountDrop(Arc<AtomicUsize>);
  impl Drop for CountDrop {
    fn drop(&mut self) {
      self.0.fetch_add(1, Ordering::AcqRel);
    }
  }

  let wakes = Arc::new(AtomicUsize::new(0));
  let pool = OffloadPool::new(CountWake(Arc::clone(&wakes)), "fsblock-sat", || {});

  let gate = Arc::new(AtomicU32::new(0));
  let entered = Arc::new(AtomicBool::new(false));
  let dropped_cnt = Arc::new(AtomicUsize::new(0));

  // Park the single worker on job 0 while filling all `JOB_INFLIGHT_MAX` slots.
  let gate_worker = Arc::clone(&gate);
  let entered_worker = Arc::clone(&entered);
  assert!(
    pool
      .probe_job(
        OffloadQuota::Job,
        CountDrop(Arc::clone(&dropped_cnt)),
        move || {
          entered_worker.store(true, Ordering::Release);
          while gate_worker.load(Ordering::Acquire) == 0 {
            assert!(
              wait_timeout(&gate_worker, 0, Duration::from_secs(5)),
              "gate wait timed out"
            );
          }
          Ok(())
        },
      )
      .is_ok()
  );

  for _ in 1..JOB_INFLIGHT_MAX {
    assert!(
      pool
        .probe_job(
          OffloadQuota::Job,
          CountDrop(Arc::clone(&dropped_cnt)),
          || { Ok(()) }
        )
        .is_ok()
    );
  }

  let deadline = Instant::now() + Duration::from_secs(5);
  while !entered.load(Ordering::Acquire) {
    assert!(Instant::now() < deadline, "worker did not enter probe job");
    thread::sleep(Duration::from_millis(1));
  }
  assert_eq!(pool.pending_cnt(), JOB_INFLIGHT_MAX);
  assert_eq!(pool.orphan_cnt(), JOB_INFLIGHT_MAX);
  assert_eq!(dropped_cnt.load(Ordering::Acquire), 0);

  // A regular job must wait for a `Job` permit without growing `pending_cnt`.
  let job_wake_hits = Arc::new(AtomicUsize::new(0));
  let job_waker = make_count_waker(Arc::clone(&job_wake_hits));
  let mut job_cx = Context::from_waker(&job_waker);
  let mut blocked_job = pin!(pool.run_blocking(|| Ok(11_usize)));
  assert!(matches!(
    blocked_job.as_mut().poll(&mut job_cx),
    Poll::Pending
  ));
  assert_eq!(pool.pending_cnt(), JOB_INFLIGHT_MAX);

  // A close job draws from the `Close` reserve and posts immediately past `JOB_INFLIGHT_MAX`.
  let mut noop_cx = Context::from_waker(Waker::noop());
  let mut close_fut = pin!(pool.run_close(|| Ok(22_usize)));
  assert!(matches!(
    close_fut.as_mut().poll(&mut noop_cx),
    Poll::Pending
  ));
  assert_eq!(pool.pending_cnt(), JOB_INFLIGHT_MAX + 1);

  gate.store(1, Ordering::Release);
  wake_all(&gate);

  let mut close_out = None;
  let mut job_out = None;
  let deadline = Instant::now() + Duration::from_secs(5);
  while close_out.is_none() || job_out.is_none() || pool.pending_cnt() != 0 {
    pool.drain();
    if close_out.is_none()
      && let Poll::Ready(res) = close_fut.as_mut().poll(&mut noop_cx)
    {
      close_out = Some(res);
    }
    if job_out.is_none()
      && let Poll::Ready(res) = blocked_job.as_mut().poll(&mut job_cx)
    {
      job_out = Some(res);
    }
    assert!(Instant::now() < deadline, "saturated drain timed out");
    thread::sleep(Duration::from_millis(1));
  }

  assert!(matches!(close_out, Some(Ok(22))));
  assert!(matches!(job_out, Some(Ok(11))));
  assert!(job_wake_hits.load(Ordering::Acquire) >= 1);
  assert_eq!(pool.orphan_cnt(), 0);
  assert_eq!(dropped_cnt.load(Ordering::Acquire), JOB_INFLIGHT_MAX);
}

#[cfg(feature = "test-support")]
#[test]
fn drop_joins_finished_worker_and_releases_orphans() {
  struct DropFlag(Arc<AtomicBool>);
  impl Drop for DropFlag {
    fn drop(&mut self) {
      self.0.store(true, Ordering::Release);
    }
  }

  let wakes = Arc::new(AtomicUsize::new(0));
  let pool = OffloadPool::new(CountWake(Arc::clone(&wakes)), "fsblock-join", || {});

  let gate = Arc::new(AtomicU32::new(0));
  let entered = Arc::new(AtomicBool::new(false));
  let finished = Arc::new(AtomicBool::new(false));
  let dropped = Arc::new(AtomicBool::new(false));

  let gate_w = Arc::clone(&gate);
  let entered_w = Arc::clone(&entered);
  let finished_w = Arc::clone(&finished);
  assert!(
    pool
      .probe_job(
        OffloadQuota::Job,
        DropFlag(Arc::clone(&dropped)),
        move || {
          entered_w.store(true, Ordering::Release);
          while gate_w.load(Ordering::Acquire) == 0 {
            assert!(
              wait_timeout(&gate_w, 0, Duration::from_secs(5)),
              "gate wait timed out"
            );
          }
          finished_w.store(true, Ordering::Release);
          Ok(())
        }
      )
      .is_ok()
  );

  let deadline = Instant::now() + Duration::from_secs(5);
  while !entered.load(Ordering::Acquire) {
    assert!(Instant::now() < deadline, "worker did not enter");
    thread::sleep(Duration::from_millis(1));
  }
  gate.store(1, Ordering::Release);
  wake_all(&gate);

  let deadline = Instant::now() + Duration::from_secs(5);
  while !finished.load(Ordering::Acquire) {
    assert!(Instant::now() < deadline, "worker did not finish");
    thread::sleep(Duration::from_millis(1));
  }
  assert!(!dropped.load(Ordering::Acquire));

  drop(pool);
  assert!(
    dropped.load(Ordering::Acquire),
    "clean worker join on Drop must release parked orphans"
  );
}

#[cfg(feature = "test-support")]
#[test]
fn drop_detaches_stuck_worker_and_leaks_orphans_within_bound() {
  struct DropFlag(Arc<AtomicBool>);
  impl Drop for DropFlag {
    fn drop(&mut self) {
      self.0.store(true, Ordering::Release);
    }
  }

  let wakes = Arc::new(AtomicUsize::new(0));
  let pool = OffloadPool::new(CountWake(Arc::clone(&wakes)), "fsblock-detach", || {});

  let gate = Arc::new(AtomicU32::new(0));
  let entered = Arc::new(AtomicBool::new(false));
  let exited = Arc::new(AtomicBool::new(false));
  let dropped = Arc::new(AtomicBool::new(false));

  let gate_w = Arc::clone(&gate);
  let entered_w = Arc::clone(&entered);
  let exited_w = Arc::clone(&exited);
  assert!(
    pool
      .probe_job(
        OffloadQuota::Job,
        DropFlag(Arc::clone(&dropped)),
        move || {
          entered_w.store(true, Ordering::Release);
          while gate_w.load(Ordering::Acquire) == 0 {
            assert!(
              wait_timeout(&gate_w, 0, Duration::from_secs(5)),
              "gate wait timed out"
            );
          }
          exited_w.store(true, Ordering::Release);
          Ok(())
        }
      )
      .is_ok()
  );

  let deadline = Instant::now() + Duration::from_secs(5);
  while !entered.load(Ordering::Acquire) {
    assert!(Instant::now() < deadline, "worker did not enter");
    thread::sleep(Duration::from_millis(1));
  }

  let started = Instant::now();
  drop(pool);
  assert!(
    started.elapsed() < Duration::from_secs(2),
    "teardown must detach instead of blocking past DROP_JOIN_WAIT"
  );
  assert!(
    !dropped.load(Ordering::Acquire),
    "detached teardown must leak parked orphan payloads while worker is still running"
  );

  gate.store(1, Ordering::Release);
  wake_all(&gate);
  let deadline = Instant::now() + Duration::from_secs(5);
  while !exited.load(Ordering::Acquire) {
    assert!(Instant::now() < deadline, "detached worker did not exit");
    thread::sleep(Duration::from_millis(1));
  }
}

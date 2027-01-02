//! Concurrency, close-quota reservation and orphan cleanup tests for [`OffloadPool`].

#![cfg(not(miri))]

#[cfg(feature = "test-support")]
use core::sync::atomic::AtomicU32;
use core::{
  pin::pin,
  sync::atomic::{AtomicBool, AtomicUsize, Ordering},
  task::{Context, Poll, Waker},
};
use std::{
  future::Future,
  sync::Arc,
  thread,
  time::{Duration, Instant},
};

use hio_fsblock::OffloadPool;
#[cfg(feature = "test-support")]
use hio_fsblock::OffloadQuota;
#[cfg(feature = "test-support")]
use hio_queue::park::{wait_timeout, wake_all};
use hio_trait::{AuxDrain, IoResult, RemoteWake};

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

#[test]
fn offload_pool_runs_job_and_close_with_start_hook() {
  static STARTED: AtomicBool = AtomicBool::new(false);
  fn mark_start() {
    STARTED.store(true, Ordering::Release);
  }

  let wakes = Arc::new(AtomicUsize::new(0));
  let pool = OffloadPool::new(CountWake(Arc::clone(&wakes)), "fsblock-offload", mark_start);

  let val = drive_pool(&pool, pool.run_blocking(|| Ok(42_usize))).expect("run_blocking");
  assert_eq!(val, 42);
  assert!(STARTED.load(Ordering::Acquire));

  let closed = drive_pool(&pool, pool.run_close(|| Ok(7_usize))).expect("run_close");
  assert_eq!(closed, 7);
  assert!(wakes.load(Ordering::Acquire) >= 2);
}

#[cfg(feature = "test-support")]
#[test]
fn close_quota_bypasses_cancelled_job_saturation_and_cleans_orphans() {
  let wakes = Arc::new(AtomicUsize::new(0));
  let pool = OffloadPool::new(CountWake(Arc::clone(&wakes)), "fsblock-offload-sat", || {});

  let gate = Arc::new(AtomicU32::new(0));
  let entered = Arc::new(AtomicBool::new(false));
  let dropped = Arc::new(AtomicBool::new(false));

  struct DropFlag(Arc<AtomicBool>);
  impl Drop for DropFlag {
    fn drop(&mut self) {
      self.0.store(true, Ordering::Release);
    }
  }

  // Park the single worker on one cancelled probe job, leaving `orphan_cnt == 1`.
  let gate_worker = Arc::clone(&gate);
  let entered_worker = Arc::clone(&entered);
  pool
    .probe_job(
      OffloadQuota::Job,
      DropFlag(Arc::clone(&dropped)),
      move || {
        entered_worker.store(true, Ordering::Release);
        while gate_worker.load(Ordering::Acquire) == 0 {
          let _ = wait_timeout(&gate_worker, 0, Duration::from_secs(5));
        }
        Ok(())
      },
    )
    .expect("probe_job");

  let deadline = Instant::now() + Duration::from_secs(5);
  while !entered.load(Ordering::Acquire) {
    assert!(Instant::now() < deadline, "worker did not enter probe job");
    thread::sleep(Duration::from_millis(1));
  }
  assert_eq!(pool.pending_cnt(), 1);
  assert_eq!(pool.orphan_cnt(), 1);
  assert!(!dropped.load(Ordering::Acquire));

  // Unblock the worker and verify `drain` releases the parked orphan on the core.
  gate.store(1, Ordering::Release);
  wake_all(&gate);

  let deadline = Instant::now() + Duration::from_secs(5);
  while pool.pending_cnt() != 0 {
    pool.drain();
    assert!(Instant::now() < deadline, "orphan drain timed out");
    thread::sleep(Duration::from_millis(1));
  }
  assert_eq!(pool.orphan_cnt(), 0);
  assert!(dropped.load(Ordering::Acquire));
}

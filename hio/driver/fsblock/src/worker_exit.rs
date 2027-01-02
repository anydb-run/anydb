//! Bounded worker-thread teardown shared by [`crate::FsPool`] and [`crate::OffloadPool`].

use core::sync::atomic::{AtomicU32, Ordering};
use std::{
  thread::JoinHandle,
  time::{Duration, Instant},
};

use hio_queue::park::{wait_timeout, wake_one};

/// Publishes the worker exit epoch when the worker thread returns or unwinds.
pub(crate) struct WorkerExitGuard<'a>(pub(crate) &'a AtomicU32);

impl Drop for WorkerExitGuard<'_> {
  fn drop(&mut self) {
    self.0.store(1, Ordering::Release);
    wake_one(self.0);
  }
}

/// Joins `worker` up to `wait`, detaching it if the deadline expires.
///
/// The worker publishes `exit_bell` on every exit path, so an idle teardown
/// costs one futex wake instead of polling `JoinHandle::is_finished`.
pub(crate) fn join_worker_exit(
  exit_bell: &AtomicU32,
  worker: JoinHandle<()>,
  wait: Duration,
) -> bool {
  let deadline = Instant::now() + wait;
  loop {
    if worker.is_finished() {
      // reason: worker panic stays isolated in its thread; exit_bell already recorded completion.
      let _ = worker.join();
      return true;
    }
    let now = Instant::now();
    if now >= deadline {
      drop(worker);
      return false;
    }
    if exit_bell.load(Ordering::Acquire) != 0 {
      // reason: worker panic stays isolated in its thread; exit_bell already recorded completion.
      let _ = worker.join();
      return true;
    }
    // reason: futex wait timeout or spurious wake is re-evaluated on the next loop iteration.
    let _ = wait_timeout(exit_bell, 0, deadline - now);
  }
}

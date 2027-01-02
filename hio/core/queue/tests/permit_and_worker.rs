//! Unit tests for `PermitQuota`, `SpinMutex`, and `SpscWorkerChannel` (`CG1_10` / `GV8_17`).

use core::{cell::Cell, task::Waker};

use hio_queue::{PermitQuota, SpinMutex, SpinMutexGuard};

trait AmbiguousIfSend<A> {
  fn is_send() {}
}

impl<T: ?Sized> AmbiguousIfSend<()> for T {}
impl<T: Send + ?Sized> AmbiguousIfSend<(u8,)> for T {}

trait AmbiguousIfSync<A> {
  fn is_sync() {}
}

impl<T: ?Sized> AmbiguousIfSync<()> for T {}
impl<T: Sync + ?Sized> AmbiguousIfSync<(u8,)> for T {}

fn assert_send<T: Send>() {}
fn assert_sync<T: Sync>() {}

#[test]
fn spin_mutex_guard_enforces_send_and_sync_soundness_bounds() {
  assert_send::<SpinMutex<Cell<u32>>>();
  assert_sync::<SpinMutex<Cell<u32>>>();
  assert_sync::<SpinMutexGuard<'_, u32>>();

  // Guard must never be `Send` even when `T: Send + Sync`.
  <SpinMutexGuard<'static, u32> as AmbiguousIfSend<_>>::is_send();
  // Guard must not be `Sync` when `T: !Sync` (prevents sharing `&Cell<u32>`).
  <SpinMutexGuard<'static, Cell<u32>> as AmbiguousIfSync<_>>::is_sync();
}

#[cfg(feature = "std")]
#[expect(
  clippy::disallowed_methods,
  reason = "cross-thread mutual exclusion test spawns worker threads"
)]
#[test]
fn spin_mutex_excludes_concurrent_threads() {
  use std::{sync::Arc, thread};

  let mutex = Arc::new(SpinMutex::new(0_u64));
  let mut handle_li = Vec::new();
  for _ in 0..4 {
    let m = Arc::clone(&mutex);
    handle_li.push(thread::spawn(move || {
      for _ in 0..2_000 {
        let mut g = m.lock();
        *g += 1;
      }
    }));
  }
  for h in handle_li {
    h.join().expect("worker join");
  }
  assert_eq!(*mutex.lock(), 8_000);
}

#[test]
fn permit_quota_preserves_fifo_and_cancellation() {
  let mut quota = PermitQuota::new(1);
  let mut w1 = None;
  let mut w2 = None;
  let mut w3 = None;
  let noop = Waker::noop();

  assert!(quota.take(&mut w1));
  assert!(w1.is_none());

  // Second and third callers cannot overtake once a waiter exists.
  assert!(!quota.take(&mut w2));
  assert!(quota.park(&mut w2, noop).is_none());
  assert!(quota.park(&mut w3, noop).is_none());

  // Releasing hands reservation to waiter 2; fresh caller still cannot steal.
  assert!(quota.release().is_some());
  assert!(!quota.take(&mut None::<u64>));
  assert!(!quota.take(&mut w3));
  assert!(quota.take(&mut w2));
  assert!(w2.is_none());

  // Cancelling waiter 3 drops its queue entry cleanly; releasing again succeeds.
  let id3 = w3.take().expect("waiter 3 id");
  assert!(quota.give_up(id3).is_some());
  assert!(quota.release().is_none());
  assert!(quota.take(&mut None::<u64>));
}

#[cfg(feature = "std")]
#[expect(
  clippy::disallowed_methods,
  reason = "cross-thread SPSC channel test spawns a worker thread"
)]
#[test]
fn spsc_worker_channel_delivers_jobs_and_coalesces_wakes() {
  use std::{
    sync::{
      Arc,
      atomic::{AtomicUsize, Ordering},
    },
    thread,
  };

  use hio_queue::SpscWorkerChannel;

  let ch = Arc::new(SpscWorkerChannel::<u64, u64>::new());
  let wakes = Arc::new(AtomicUsize::new(0));

  let ch_w = Arc::clone(&ch);
  let wakes_w = Arc::clone(&wakes);
  let worker = thread::spawn(move || {
    let mut worked = false;
    // SAFETY: single consumer of `sub`, single producer of `done`.
    while let Some(v) = unsafe { ch_w.recv_sub(worked) } {
      worked = true;
      // SAFETY: single producer of `done`.
      unsafe {
        ch_w.push_done(v * 2, || -> Result<(), ()> {
          wakes_w.fetch_add(1, Ordering::Relaxed);
          Ok(())
        });
      }
    }
  });

  // SAFETY: single producer of `sub`.
  unsafe {
    ch.push_sub(21);
    ch.push_sub(22);
  }
  let mut got = Vec::new();
  while got.len() < 2 {
    // SAFETY: single consumer of `done`.
    if let Some(v) = unsafe { ch.try_pop_done() } {
      got.push(v);
    } else {
      thread::yield_now();
    }
  }
  assert_eq!(got, vec![42, 44]);
  assert!(ch.wake_cnt() >= 1);
  assert_eq!(wakes.load(Ordering::Relaxed), ch.wake_cnt());

  ch.close();
  worker.join().expect("worker join");
}

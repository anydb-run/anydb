//! Unit tests for `PermitQuota` and `SpscWorkerChannel` (`CG1_10`).

use core::task::Waker;

use hio_queue::PermitQuota;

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
        ch_w.push_done(v * 2, || {
          wakes_w.fetch_add(1, Ordering::Relaxed);
          true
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

//! Tests for the cache-padded cross-thread [`hio_queue::park::Doorbell`].

#![expect(
  clippy::disallowed_methods,
  reason = "the test drives real producer, consumer and parker threads across cores"
)]
use core::sync::atomic::{AtomicU32, Ordering};
use std::{sync::Arc, thread, time::Duration};

use hio_queue::park::Doorbell;

#[test]
fn doorbell_state_turn() {
  let bell = Doorbell::new();
  // A fresh doorbell is unarmed, so a producer performs no syscall.
  assert!(!bell.is_armed());
  bell.ring();
  assert!(!bell.is_armed());

  bell.arm();
  assert!(bell.is_armed());
  // Ringing an armed doorbell disarms it without blocking.
  bell.ring();
  assert!(!bell.is_armed());

  bell.arm();
  bell.disarm();
  assert!(!bell.is_armed());
  // A disarmed doorbell never parks, even when its predicate stays false.
  bell.wait_if_armed();
  bell.park_until(|| false);
}

#[test]
fn doorbell_wakes_parked_worker() {
  let bell = Arc::new(Doorbell::new());
  let flag = Arc::new(AtomicU32::new(0));
  let worker_bell = Arc::clone(&bell);
  let worker_flag = Arc::clone(&flag);
  let worker = thread::spawn(move || {
    worker_bell.arm();
    worker_bell.park_until(|| worker_flag.load(Ordering::Acquire) != 0);
    worker_bell.disarm();
    worker_flag.load(Ordering::Acquire)
  });

  // Let the worker reach its wait before publishing the work edge.
  thread::sleep(Duration::from_millis(2));
  flag.store(1, Ordering::Release);
  bell.ring();
  assert_eq!(worker.join().expect("join worker"), 1);
}

#[test]
fn doorbell_ring_before_arm_is_not_lost() {
  let bell = Doorbell::new();
  let ready = AtomicU32::new(1);
  // The work edge already arrived, so the worker recheck skips the wait.
  bell.ring();
  bell.arm();
  bell.park_until(|| ready.load(Ordering::Acquire) != 0);
  bell.disarm();
  assert_eq!(ready.load(Ordering::Acquire), 1);
}

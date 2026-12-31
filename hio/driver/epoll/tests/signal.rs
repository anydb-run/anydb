#![cfg(all(target_os = "linux", feature = "signal"))]
#![expect(
  clippy::disallowed_types,
  reason = "integration tests coordinate worker threads with atomics or a mutex"
)]
#![cfg(not(miri))]

//! Linux signal integration test of the `epoll` backend: persistent watches,
//! latched deliveries, multiple handles, close and rejection paths.
//!
//! Signals are process-wide, so every test serializes on one mutex; otherwise a
//! delivery raised by one test would be observed by another test's loop.

#![expect(
  clippy::disallowed_methods,
  reason = "the test crosses a real thread boundary to exercise the cross-core wake and process path"
)]
use std::{
  future::Future,
  io::ErrorKind,
  pin::pin,
  rc::Rc,
  sync::{Mutex, MutexGuard, PoisonError},
  task::{Context, Poll, Waker},
  thread,
  time::{Duration, Instant},
};

use hio_epoll::{EpollDriver, EpollPlatform};
use hio_trait::{DriverCfg, IoDriver, Platform, SignalDriver, SignalKind};

/// Serializes tests because the process shares one signal disposition.
static TEST_LOCK: Mutex<()> = Mutex::new(());

/// Acquires the serialization lock even after an earlier test panicked.
fn test_lock() -> MutexGuard<'static, ()> {
  TEST_LOCK.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Creates one driver with the default geometry.
fn new_driver() -> Rc<EpollDriver> {
  EpollPlatform::new_driver(&DriverCfg::new())
    .expect("driver creation failed")
    .0
}

/// Polls `fut`, waiting on the driver whenever it is pending.
fn block_on<F: Future>(driver: &EpollDriver, fut: F) -> F::Output {
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let mut fut = pin!(fut);
  let deadline = Instant::now() + Duration::from_secs(5);
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    assert!(Instant::now() < deadline, "signal did not arrive in time");
    driver
      .submit_wait(Some(Duration::from_millis(50)))
      .expect("wait failed");
  }
}

/// Raises one signal on the calling thread.
fn raise(sig: libc::c_int) {
  // SAFETY: `raise` targets the calling thread and takes no pointer.
  let res = unsafe { libc::raise(sig) };
  assert_eq!(res, 0, "raise failed");
}

#[test]
fn single_signal_delivers() {
  let _guard = test_lock();
  let driver = new_driver();
  let sig = driver
    .signal_open(SignalKind::User1.as_set())
    .expect("open failed");
  raise(libc::SIGUSR1);
  let kind = block_on(&driver, driver.signal_next(&sig)).expect("next failed");
  assert_eq!(kind, SignalKind::User1);
}

#[test]
fn multiple_watchers_deliver_independently() {
  let _guard = test_lock();
  let driver = new_driver();
  let first = driver
    .signal_open(SignalKind::User1.as_set())
    .expect("first open failed");
  let second = driver
    .signal_open(SignalKind::User1.as_set())
    .expect("second open failed");
  raise(libc::SIGUSR1);
  for (name, sig) in [("second", &second), ("first", &first)] {
    assert_eq!(
      block_on(&driver, driver.signal_next(sig)).expect("delivery failed"),
      SignalKind::User1,
      "the {name} watcher missed the delivery"
    );
  }
  // Releasing one watcher keeps the other armed.
  driver.signal_close(first).expect("close failed");
  raise(libc::SIGUSR1);
  assert_eq!(
    block_on(&driver, driver.signal_next(&second)).expect("surviving watcher failed"),
    SignalKind::User1
  );
}

#[test]
fn close_releases_the_watch() {
  let _guard = test_lock();
  let driver = new_driver();
  let sig = driver
    .signal_open(SignalKind::User1.as_set())
    .expect("open failed");
  driver.signal_close(sig).expect("close failed");
  // A watch opened after the close is armed again and receives the next
  // delivery instead of a latched one from before the close.
  let sig = driver
    .signal_open(SignalKind::User1.as_set())
    .expect("reopen failed");
  raise(libc::SIGUSR1);
  assert_eq!(
    block_on(&driver, driver.signal_next(&sig)).expect("next failed"),
    SignalKind::User1
  );
}

#[test]
fn foreign_driver_is_rejected() {
  let _guard = test_lock();
  let owner = new_driver();
  let other = new_driver();
  let sig = owner
    .signal_open(SignalKind::User1.as_set())
    .expect("open failed");
  let err = block_on(&other, other.signal_next(&sig))
    .expect_err("a foreign driver awaited another loop's handle");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);
  let err = other
    .signal_close(sig)
    .expect_err("a foreign driver closed another loop's handle");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);
  // The rejected close left nothing behind, so the owner can open a fresh
  // watch and receive the next delivery.
  let sig = owner
    .signal_open(SignalKind::User1.as_set())
    .expect("owner rejected a new watch");
  raise(libc::SIGUSR1);
  assert_eq!(
    block_on(&owner, owner.signal_next(&sig)).expect("owner delivery failed"),
    SignalKind::User1
  );
}

#[test]
fn latched_delivery_skips_the_kernel_wait() {
  let _guard = test_lock();
  let driver = new_driver();
  let sig = driver
    .signal_open(SignalKind::User1.as_set())
    .expect("open failed");
  // The handler ran on this thread, so the delivery is already latched when the
  // wait starts and the turn must not sleep through it.
  raise(libc::SIGUSR1);
  let start = Instant::now();
  let harvested = driver
    .submit_wait(Some(Duration::from_secs(2)))
    .expect("wait failed");
  assert_eq!(
    harvested, 1,
    "the latched signal must count as harvested work"
  );
  assert!(
    start.elapsed() < Duration::from_secs(5),
    "the latched delivery was followed by a sleep"
  );
  assert_eq!(
    block_on(&driver, driver.signal_next(&sig)).expect("delivery lost"),
    SignalKind::User1
  );
}

#[test]
fn blocking_wait_wakes_from_another_thread() {
  let _guard = test_lock();
  let driver = new_driver();
  let sig = driver
    .signal_open(SignalKind::User1.as_set())
    .expect("open failed");
  let raiser = thread::spawn(|| {
    thread::sleep(Duration::from_millis(20));
    raise(libc::SIGUSR1);
  });
  let start = Instant::now();
  let harvested = driver
    .submit_wait(Some(Duration::from_secs(2)))
    .expect("blocking wait failed");
  raiser.join().expect("raiser panicked");
  assert!(
    harvested >= 1,
    "the latched signal must count as harvested work"
  );
  assert!(
    start.elapsed() < Duration::from_secs(5),
    "the handler did not wake the blocking wait"
  );
  assert_eq!(
    block_on(&driver, driver.signal_next(&sig)).expect("delivery lost"),
    SignalKind::User1
  );
}

#![cfg(all(target_os = "linux", feature = "signal"))]
#![expect(
  clippy::disallowed_types,
  reason = "signal concurrency test coordinates raiser and workers with an atomic count"
)]

//! Integration tests of the Linux signal engine.

use std::{
  cell::RefCell,
  os::fd::{AsRawFd, OwnedFd, RawFd},
  rc::Rc,
  sync::atomic::{AtomicUsize, Ordering},
  thread,
};

use hio_linux_sys::{
  eventfd::new_event_fd,
  signal::{LinuxSignal, LinuxSignalState},
};
use hio_queue::SpinMutex as Mutex;
use hio_trait::{SignalKind, SignalSet};
use libc::c_int;

/// Serializes tests that raise process-wide signals.
static TEST_LOCK: Mutex<()> = Mutex::new(());

/// Builds one loop state backed by a fresh event descriptor.
fn loop_state() -> (Rc<RefCell<LinuxSignalState>>, OwnedFd) {
  let fd = new_event_fd().expect("eventfd");
  let state = LinuxSignalState::new(fd.as_raw_fd());
  (state, fd)
}

/// Reads one eventfd counter without blocking.
fn read_counter(fd: RawFd) -> Option<u64> {
  let mut value = 0u64;
  // SAFETY: `fd` is a live non-blocking event descriptor and `value` is its
  // exact 8-byte read size.
  let n = unsafe { libc::read(fd, (&raw mut value).cast(), size_of::<u64>()) };
  (n as usize == size_of::<u64>()).then_some(value)
}

/// Waits until `fd` becomes readable.
fn wait_readable(fd: RawFd, timeout_ms: c_int) -> bool {
  let mut poll_fd = libc::pollfd {
    fd,
    events: libc::POLLIN,
    revents: 0,
  };
  // SAFETY: `poll_fd` is one fully initialised entry and the count matches.
  let n = unsafe { libc::poll(&raw mut poll_fd, 1, timeout_ms) };
  n > 0 && poll_fd.revents & libc::POLLIN != 0
}

#[test]
fn open_after_shutdown_is_rejected() {
  let _serial = TEST_LOCK.lock();
  let (state, _fd) = loop_state();
  let mut waker_li = Vec::new();
  state.borrow_mut().shutdown(&mut waker_li);
  let err = LinuxSignal::open(&state, SignalSet::INTERRUPT)
    .err()
    .expect("a shut loop must refuse a new handle");
  assert!(
    err.is_closed(),
    "a shut loop reports the shared closed-handle value"
  );
}

#[test]
fn a_signal_only_wakes_the_loop_that_watches_it() {
  let _serial = TEST_LOCK.lock();
  let (state_a, fd_a) = loop_state();
  let (state_b, fd_b) = loop_state();
  let handle_a = LinuxSignal::open(&state_a, SignalKind::User1.as_set()).expect("open A");
  let handle_b = LinuxSignal::open(&state_b, SignalKind::User2.as_set()).expect("open B");
  // SAFETY: `raise` targets only this process and has no pointer arguments.
  assert_eq!(unsafe { libc::raise(libc::SIGUSR1) }, 0);
  assert!(
    read_counter(fd_a.as_raw_fd()).is_some(),
    "loop A must be raised"
  );
  assert!(
    read_counter(fd_b.as_raw_fd()).is_none(),
    "loop B does not watch SIGUSR1 and must stay quiet"
  );
  LinuxSignal::close(&state_a, handle_a).expect("close A");
  LinuxSignal::close(&state_b, handle_b).expect("close B");
  let mut waker_li = Vec::new();
  state_a.borrow_mut().shutdown(&mut waker_li);
  state_b.borrow_mut().shutdown(&mut waker_li);
}

#[test]
fn concurrent_open_close_never_loses_a_wakeup() {
  let _serial = TEST_LOCK.lock();
  const THREAD_CNT: usize = 4;
  const ROUND_CNT: usize = 200;
  const RAISE_CAP: usize = 2_000_000;
  let (anchor, _anchor_fd) = loop_state();
  let anchor_handle = LinuxSignal::open(&anchor, SignalKind::User1.as_set()).expect("anchor");
  let done = AtomicUsize::new(0);
  let total = THREAD_CNT * ROUND_CNT;
  thread::scope(|scope| {
    for _ in 0..THREAD_CNT {
      scope.spawn(|| {
        let (worker, worker_fd) = loop_state();
        let raw = worker_fd.as_raw_fd();
        for _ in 0..ROUND_CNT {
          while read_counter(raw).is_some() {}
          let handle = LinuxSignal::open(&worker, SignalKind::User1.as_set()).expect("open");
          assert!(
            wait_readable(raw, 5_000),
            "an open watch lost its signal wakeup"
          );
          LinuxSignal::close(&worker, handle).expect("close");
          done.fetch_add(1, Ordering::SeqCst);
        }
        let mut waker_li = Vec::new();
        worker.borrow_mut().shutdown(&mut waker_li);
      });
    }
    for _ in 0..RAISE_CAP {
      if done.load(Ordering::SeqCst) == total {
        break;
      }
      // SAFETY: `raise` targets only this process and has no pointer arguments.
      assert_eq!(unsafe { libc::raise(libc::SIGUSR1) }, 0);
    }
  });
  assert_eq!(done.load(Ordering::SeqCst), total, "every round woke up");
  LinuxSignal::close(&anchor, anchor_handle).expect("close anchor");
  let mut waker_li = Vec::new();
  anchor.borrow_mut().shutdown(&mut waker_li);
}

//! Failure cleanup of one multiplexed HTTP/2 connection (`LG5_32`).

#![cfg(all(feature = "h2", feature = "test-support"))]

use core::{
  cell::Cell,
  future::Future,
  pin::pin,
  task::{Context, Poll, RawWaker, RawWakerVTable, Waker},
};
use std::rc::Rc;

use hio_srv::test_support::FailConn;

/// Waker that checks the connection state is borrowable at wake time.
struct WakeProbe {
  /// Connection whose state is checked.
  conn: Rc<FailConn>,
  /// Number of wake callbacks observed.
  wakes: Cell<usize>,
  /// Whether every wake callback could borrow the connection state.
  borrow_ok: Cell<bool>,
}

impl WakeProbe {
  /// Records one wake and checks the connection state borrow.
  fn record(&self) {
    self.wakes.set(self.wakes.get() + 1);
    if !self.conn.state_borrowable() {
      self.borrow_ok.set(false);
    }
  }
}

/// Builds a waker backed by a [`WakeProbe`].
fn probe_waker(conn: &Rc<FailConn>) -> (Waker, Rc<WakeProbe>) {
  fn clone_fn(ptr: *const ()) -> RawWaker {
    // SAFETY: `ptr` came from `Rc::into_raw` and holds one strong count.
    let probe = unsafe { Rc::from_raw(ptr.cast::<WakeProbe>()) };
    let cloned = Rc::clone(&probe);
    let _ = Rc::into_raw(probe);
    RawWaker::new(Rc::into_raw(cloned).cast(), &VTABLE)
  }
  fn wake_fn(ptr: *const ()) {
    // SAFETY: `ptr` came from `Rc::into_raw` with one owned strong count.
    let probe = unsafe { Rc::from_raw(ptr.cast::<WakeProbe>()) };
    probe.record();
  }
  fn wake_by_ref_fn(ptr: *const ()) {
    // SAFETY: `ptr` points to a live `WakeProbe` for the call duration.
    let probe = unsafe { &*ptr.cast::<WakeProbe>() };
    probe.record();
  }
  fn drop_fn(ptr: *const ()) {
    // SAFETY: `ptr` came from `Rc::into_raw` with one owned strong count.
    unsafe {
      drop(Rc::from_raw(ptr.cast::<WakeProbe>()));
    }
  }
  static VTABLE: RawWakerVTable = RawWakerVTable::new(clone_fn, wake_fn, wake_by_ref_fn, drop_fn);
  let probe = Rc::new(WakeProbe {
    conn: Rc::clone(conn),
    wakes: Cell::new(0),
    borrow_ok: Cell::new(true),
  });
  let raw = RawWaker::new(Rc::into_raw(Rc::clone(&probe)).cast(), &VTABLE);
  // SAFETY: `VTABLE` upholds every `RawWaker` ownership rule.
  (unsafe { Waker::from_raw(raw) }, probe)
}

/// Injects one read-side connection failure.
fn fail_read(conn: &Rc<FailConn>) {
  conn.fail_read();
}

/// Injects one write-side connection failure.
fn fail_write(conn: &Rc<FailConn>) {
  conn.fail_write();
}

/// Checks that two failures leave one termination, one wake and no stream.
fn assert_fails_once(first: fn(&Rc<FailConn>), second: fn(&Rc<FailConn>)) {
  let conn = Rc::new(FailConn::new());
  let gate = conn.write_gate();
  let seen = gate.ver();
  let (waker, probe) = probe_waker(&conn);
  let mut waiter = pin!(gate.wait(seen));
  let mut cx = Context::from_waker(&waker);
  // Register the waiter before the failures so the wake fires synchronously
  // from the bump that reports them.
  assert!(waiter.as_mut().poll(&mut cx).is_pending());

  first(&conn);
  second(&conn);

  assert!(matches!(waiter.as_mut().poll(&mut cx), Poll::Ready(())));
  assert_eq!(probe.wakes.get(), 1);
  assert!(probe.borrow_ok.get());
  assert!(conn.closed());
  assert_eq!(conn.stream_cnt(), 0);
  // A woken writer can borrow the connection state immediately.
  assert!(conn.state_borrowable());
  assert_eq!(conn.gate_versions(), (1, 1, 1));
  for (aborted, ver) in conn.stream_failures() {
    assert!(aborted);
    assert_eq!(ver, 1);
  }
  conn.release_streams();
  assert_eq!(conn.active_cnt(), 0);
}

#[test]
fn read_then_write_failure_finishes_once() {
  assert_fails_once(fail_read, fail_write);
}

#[test]
fn write_then_read_failure_finishes_once() {
  assert_fails_once(fail_write, fail_read);
}

#[test]
fn repeated_read_failure_finishes_once() {
  assert_fails_once(fail_read, fail_read);
}

#[test]
fn repeated_write_failure_finishes_once() {
  assert_fails_once(fail_write, fail_write);
}

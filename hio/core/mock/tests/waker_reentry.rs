//! A waker displaced by a poll drops after the driver borrow ends.
//!
//! Replacing the waker of a waiting slot is the only moment the poll path drops
//! caller code. That destructor may re-enter the driver through the same
//! `RefCell`, so it must not run while the poll still holds the borrow.

use std::{
  cell::Cell,
  future::Future,
  pin::pin,
  ptr::NonNull,
  rc::Rc,
  task::{Context, RawWaker, RawWakerVTable, Waker},
};

use hio_mock::MockDriver;
use hio_trait::{DriverCfg, TcpDriver};

thread_local! {
  /// Driver the probe re-enters; installed only while the test polls.
  static REENTER: Cell<Option<*const MockDriver>> = const { Cell::new(None) };
  /// Probe waker handles still alive.
  static LIVE_CNT: Cell<usize> = const { Cell::new(0) };
  /// Wakes observed so far.
  static WAKE_CNT: Cell<usize> = const { Cell::new(0) };
  /// Probe destructors run so far.
  static DROP_CNT: Cell<usize> = const { Cell::new(0) };
}

/// Reads a driver counter guarded by the cell a poll borrows.
fn reenter() {
  let Some(driver) = REENTER.get() else {
    return;
  };
  // SAFETY: the test installs the pointer on its own thread and clears it
  // before the driver is dropped, and the probe never leaves that thread.
  let _ = unsafe { &*driver }.live_ep_cnt();
}

/// Releases one probe handle; the last one runs the probe destructor.
fn release() {
  let live = LIVE_CNT.get() - 1;
  LIVE_CNT.set(live);
  if live == 0 {
    DROP_CNT.set(DROP_CNT.get() + 1);
    reenter();
  }
}

/// Builds a waker whose waker methods re-enter the driver.
///
/// A shared `Waker` payload must be `Send + Sync`, while [`MockDriver`] is
/// `!Send`, so the probe keeps no driver handle: the vtable ignores its data
/// pointer and the `!Send` pointer only lives in the thread-local above.
fn probe_waker() -> Waker {
  fn raw() -> RawWaker {
    // The vtable never dereferences its data pointer, so a dangling but aligned
    // address is a sound identity for this probe.
    RawWaker::new(NonNull::<()>::dangling().as_ptr(), &VTABLE)
  }
  fn clone_fn(_data: *const ()) -> RawWaker {
    LIVE_CNT.set(LIVE_CNT.get() + 1);
    raw()
  }
  fn wake_cnt_add() {
    WAKE_CNT.set(WAKE_CNT.get() + 1);
    reenter();
  }
  fn wake_fn(_data: *const ()) {
    wake_cnt_add();
    release();
  }
  fn wake_by_ref_fn(_data: *const ()) {
    wake_cnt_add();
  }
  fn drop_fn(_data: *const ()) {
    release();
  }
  static VTABLE: RawWakerVTable = RawWakerVTable::new(clone_fn, wake_fn, wake_by_ref_fn, drop_fn);
  LIVE_CNT.set(1);
  // SAFETY: every callback matches the data the vtable is built with, and the
  // probe state lives in thread locals this test owns.
  unsafe { Waker::from_raw(raw()) }
}

#[test]
fn displaced_waker_drops_outside_the_driver_borrow() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  let (first, _peer) = driver.tcp_pair().expect("tcp pair");
  assert_eq!(driver.live_ep_cnt(), 2, "the pair owns two endpoints");

  REENTER.set(Some(Rc::as_ptr(&driver)));
  {
    let probe = probe_waker();
    let mut fut = pin!(driver.tcp_send(&first, b"x".to_vec()));
    let mut cx = Context::from_waker(&probe);
    assert!(
      fut.as_mut().poll(&mut cx).is_pending(),
      "the send waits for a completion step"
    );
    assert_eq!(LIVE_CNT.get(), 2, "the slot holds a clone of the probe");
    probe.wake_by_ref();
    assert_eq!(
      WAKE_CNT.get(),
      1,
      "waking the registered probe must re-enter the driver"
    );

    // The slot keeps the only remaining handle, so the second poll is what
    // destroys the probe.
    drop(probe);
    assert_eq!(DROP_CNT.get(), 0, "the slot still owns the probe");

    let mut cx = Context::from_waker(Waker::noop());
    assert!(
      fut.as_mut().poll(&mut cx).is_pending(),
      "a replacement waker must not resolve the waiting send"
    );
    assert_eq!(
      DROP_CNT.get(),
      1,
      "the displaced probe must drop exactly once, after the borrow"
    );
  }
  REENTER.set(None);

  // The abandoned operation still owns its slot until the next loop step
  // completes it, which must then release it.
  let _ = driver.tick();
  assert_eq!(
    driver.live_slot_cnt(),
    0,
    "the abandoned send must release its slot"
  );
}

/// Polls one send to park the probe in the slot, then cancels it.
///
/// The staged branch and the in-flight branch release the slot through
/// different paths, so both must hand the waker to the caller's borrow-free
/// tail.
fn assert_cancel_releases_probe(cfg: DriverCfg, tick_after: bool) {
  let (driver, _wake) = MockDriver::new(&cfg).expect("new driver");
  let (ep, _peer) = driver.tcp_pair().expect("tcp pair");
  let probe = probe_waker();
  let mut fut = Box::pin(driver.tcp_send(&ep, b"x".to_vec()));
  let mut cx = Context::from_waker(&probe);
  assert!(
    fut.as_mut().poll(&mut cx).is_pending(),
    "the send waits for a completion step"
  );
  assert_eq!(LIVE_CNT.get(), 2, "the slot holds a clone of the probe");
  drop(probe);
  assert_eq!(DROP_CNT.get(), 0, "the slot owns the only probe handle");

  REENTER.set(Some(Rc::as_ptr(&driver)));
  drop(fut);
  assert_eq!(
    DROP_CNT.get(),
    1,
    "the cancelled waker must drop exactly once, after the borrow"
  );
  if tick_after {
    // An in-flight cancellation orphans its slot until the next loop step
    // completes it.
    let _ = driver.tick();
  }
  assert_eq!(
    driver.live_slot_cnt(),
    0,
    "the cancelled send must release its slot"
  );
  REENTER.set(None);
}

#[test]
fn cancel_releases_waker_outside_the_borrow_when_staged() {
  assert_cancel_releases_probe(DriverCfg::new().with_submit_all(false), false);
}

#[test]
fn cancel_releases_waker_outside_the_borrow_when_in_flight() {
  assert_cancel_releases_probe(DriverCfg::new(), true);
}

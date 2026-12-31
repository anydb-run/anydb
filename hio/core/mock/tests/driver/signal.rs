//! Signal watch coverage of the deterministic mock backend.
//!
//! Every await is driven by hand: poll once, inject, poll again. No executor,
//! no `Send` and no atomics are involved, so the suite also runs unchanged
//! under Miri's Tree Borrows checker.

use std::{
  cell::Cell,
  future::Future,
  io::ErrorKind,
  mem::ManuallyDrop,
  pin::{Pin, pin},
  rc::Rc,
  task::{Context, Poll, RawWaker, RawWakerVTable, Waker},
};

use hio_mock::{MockDriver, MockSignal};
use hio_trait::{DriverCfg, IoDriver, IoError, IoResult, SignalDriver, SignalKind, SignalSet};

use super::poll_once;

/// Builds a calm driver owning one signal state.
fn driver() -> Rc<MockDriver> {
  MockDriver::new(&DriverCfg::new()).expect("mock driver").0
}

/// Polls `fut` once with `waker`.
fn poll_with<F: Future>(fut: Pin<&mut F>, waker: &Waker) -> Poll<F::Output> {
  let mut cx = Context::from_waker(waker);
  fut.poll(&mut cx)
}

/// State shared by every clone of one test waker.
#[derive(Default)]
struct WakeLog {
  /// Consuming and borrowed wakes received.
  wake_cnt: Cell<usize>,
  /// Waker references released so far.
  drop_cnt: Cell<usize>,
  /// Driver borrowed from every released reference.
  probe: Option<Rc<MockDriver>>,
}

/// Clones a test waker and counts the new reference.
///
/// # Safety
///
/// `data` must come from `Rc::into_raw` of a live `WakeLog`.
unsafe fn waker_clone(data: *const ()) -> RawWaker {
  // SAFETY: the waker keeps the reference counted here.
  unsafe { Rc::increment_strong_count(data.cast::<WakeLog>()) };
  RawWaker::new(data, &WAKER_VTABLE)
}

/// Wakes a test waker, consuming its reference.
///
/// # Safety
///
/// The caller must own one live reference to the `WakeLog` behind `data`.
unsafe fn waker_wake(data: *const ()) {
  // SAFETY: this consuming wake releases the reference the caller owned.
  let log = unsafe { Rc::from_raw(data.cast::<WakeLog>()) };
  log.wake_cnt.set(log.wake_cnt.get() + 1);
}

/// Wakes a test waker, keeping its reference.
///
/// # Safety
///
/// `data` must point to a live `WakeLog` owned by this test.
unsafe fn waker_wake_ref(data: *const ()) {
  // SAFETY: the reference stays owned by the waker, so it is never released.
  let log = ManuallyDrop::new(unsafe { Rc::from_raw(data.cast::<WakeLog>()) });
  log.wake_cnt.set(log.wake_cnt.get() + 1);
}

/// Releases one test waker reference and probes the owning driver.
///
/// # Safety
///
/// The caller must own one live reference to the `WakeLog` behind `data`.
unsafe fn waker_drop(data: *const ()) {
  // SAFETY: dropping the waker releases exactly one reference.
  let log = unsafe { Rc::from_raw(data.cast::<WakeLog>()) };
  log.drop_cnt.set(log.drop_cnt.get() + 1);
  // Re-entering the driver only works while no shared state borrow is held.
  if let Some(drv) = &log.probe {
    let _ = drv.signal_armed_set();
  }
}

/// Vtable of the counted test waker.
static WAKER_VTABLE: RawWakerVTable =
  RawWakerVTable::new(waker_clone, waker_wake, waker_wake_ref, waker_drop);

/// Builds a waker sharing `log` with every other clone.
fn waker(log: &Rc<WakeLog>) -> Waker {
  let data = Rc::into_raw(Rc::clone(log)).cast::<()>();
  // SAFETY: `data` is a live `WakeLog` reference that the vtable clones, wakes
  // and releases.
  unsafe { Waker::from_raw(RawWaker::new(data, &WAKER_VTABLE)) }
}

/// Starts one `signal_next` await and polls it once.
fn poll_signal(drv: &MockDriver, sig: &MockSignal) -> Poll<IoResult<SignalKind>> {
  let mut fut = pin!(drv.signal_next(sig));
  poll_once(fut.as_mut())
}

/// Requires a poll that had nothing queued.
fn expect_pending(poll: Poll<IoResult<SignalKind>>) {
  assert!(poll.is_pending(), "watch must have nothing queued");
}

/// Requires a poll that must report `kind`.
fn expect_kind(poll: Poll<IoResult<SignalKind>>) -> SignalKind {
  match poll {
    Poll::Ready(Ok(kind)) => kind,
    Poll::Ready(Err(err)) => panic!("signal await failed: {err}"),
    Poll::Pending => panic!("signal await stayed pending"),
  }
}

/// Opens a watch that must be rejected and returns the error.
fn open_err(drv: &MockDriver, set: SignalSet) -> IoError {
  match drv.signal_open(set) {
    Ok(_) => panic!("watch must be rejected"),
    Err(err) => err,
  }
}

#[test]
fn queued_kind_is_delivered_then_drained() {
  let drv = driver();
  assert_eq!(drv.cap().signal, SignalSet::ALL);
  let sig = drv.signal_open(SignalSet::INTERRUPT).expect("open watch");
  assert_eq!(sig.set(), SignalSet::INTERRUPT);
  assert_eq!(drv.signal_armed_set(), SignalSet::INTERRUPT);
  expect_pending(poll_signal(&drv, &sig));
  drv.inject_signal(SignalKind::Interrupt);
  assert_eq!(expect_kind(poll_signal(&drv, &sig)), SignalKind::Interrupt);
  expect_pending(poll_signal(&drv, &sig));
}

#[test]
fn watch_covering_multiple_kind_delivers_each() {
  let drv = driver();
  let sig = drv.signal_open(SignalSet::TERM).expect("open watch");
  assert_eq!(drv.signal_armed_set(), SignalSet::TERM);
  drv.inject_signal(SignalKind::Terminate);
  assert_eq!(expect_kind(poll_signal(&drv, &sig)), SignalKind::Terminate);
  drv.inject_signal(SignalKind::Interrupt);
  assert_eq!(expect_kind(poll_signal(&drv, &sig)), SignalKind::Interrupt);
  expect_pending(poll_signal(&drv, &sig));
}

#[test]
fn queued_delivery_survives_the_await_gap() {
  let drv = driver();
  let sig = drv.signal_open(SignalSet::TERM).expect("open watch");
  // Both kinds arrive while no await is outstanding.
  drv.inject_signal(SignalKind::Interrupt);
  drv.inject_signal(SignalKind::Terminate);
  assert_eq!(expect_kind(poll_signal(&drv, &sig)), SignalKind::Interrupt);
  assert_eq!(expect_kind(poll_signal(&drv, &sig)), SignalKind::Terminate);
  expect_pending(poll_signal(&drv, &sig));
}

#[test]
fn repeated_kind_coalesces_into_one_delivery() {
  let drv = driver();
  let sig = drv.signal_open(SignalSet::INTERRUPT).expect("open watch");
  drv.inject_signal(SignalKind::Interrupt);
  drv.inject_signal(SignalKind::Interrupt);
  assert_eq!(expect_kind(poll_signal(&drv, &sig)), SignalKind::Interrupt);
  expect_pending(poll_signal(&drv, &sig));
}

#[test]
fn cancelled_await_keeps_the_queued_signal() {
  let drv = driver();
  let sig = drv.signal_open(SignalSet::INTERRUPT).expect("open watch");
  {
    let mut fut = pin!(drv.signal_next(&sig));
    assert!(poll_once(fut.as_mut()).is_pending());
    drv.inject_signal(SignalKind::Interrupt);
    // The future is dropped here without observing the delivery.
  }
  assert_eq!(expect_kind(poll_signal(&drv, &sig)), SignalKind::Interrupt);
}

#[test]
fn watch_outside_supported_set_is_rejected() {
  let drv = driver();
  drv.set_signal_cap(SignalSet::INTERRUPT);
  assert_eq!(drv.cap().signal, SignalSet::INTERRUPT);
  let err = open_err(&drv, SignalSet::TERM);
  assert_eq!(err.kind(), ErrorKind::Unsupported);
  let sig = drv
    .signal_open(SignalSet::INTERRUPT)
    .expect("supported watch");
  drop(sig);
  assert_eq!(drv.signal_armed_set(), SignalSet::EMPTY);
}

#[test]
fn empty_selection_is_rejected() {
  let drv = driver();
  let err = open_err(&drv, SignalSet::EMPTY);
  assert_eq!(err.kind(), ErrorKind::InvalidInput);
  // An empty request stays invalid even when nothing is supported.
  drv.set_signal_cap(SignalSet::EMPTY);
  let err = open_err(&drv, SignalSet::EMPTY);
  assert_eq!(err.kind(), ErrorKind::InvalidInput);
}

#[test]
fn injected_error_reaches_the_watch() {
  let drv = driver();
  let sig = drv
    .signal_open(SignalSet::from_kind(SignalKind::Hangup))
    .expect("open watch");
  expect_pending(poll_signal(&drv, &sig));
  drv.inject_signal_err(SignalKind::Hangup, ErrorKind::ConnectionAborted);
  match poll_signal(&drv, &sig) {
    Poll::Ready(Err(err)) => assert_eq!(err.kind(), ErrorKind::ConnectionAborted),
    _ => panic!("injected error must surface"),
  }
  // A fault for a kind outside the watch is ignored.
  drv.inject_signal_err(SignalKind::User1, ErrorKind::ConnectionAborted);
  expect_pending(poll_signal(&drv, &sig));
  // Queued kinds drain before the fault is reported.
  let err_sig = drv
    .signal_open(SignalSet::from_kind(SignalKind::Hangup))
    .expect("second watch");
  drv.inject_signal(SignalKind::Hangup);
  drv.inject_signal_err(SignalKind::Hangup, ErrorKind::ConnectionReset);
  assert_eq!(expect_kind(poll_signal(&drv, &err_sig)), SignalKind::Hangup);
  match poll_signal(&drv, &err_sig) {
    Poll::Ready(Err(err)) => assert_eq!(err.kind(), ErrorKind::ConnectionReset),
    _ => panic!("latched error must surface after the queued kind"),
  }
}

#[test]
fn handle_receive_independently() {
  let drv = driver();
  let one = drv.signal_open(SignalSet::INTERRUPT).expect("first watch");
  let two = drv.signal_open(SignalSet::TERM).expect("second watch");
  drv.inject_signal(SignalKind::Interrupt);
  assert_eq!(expect_kind(poll_signal(&drv, &one)), SignalKind::Interrupt);
  assert_eq!(expect_kind(poll_signal(&drv, &two)), SignalKind::Interrupt);
  drv.inject_signal(SignalKind::Terminate);
  assert_eq!(expect_kind(poll_signal(&drv, &two)), SignalKind::Terminate);
  expect_pending(poll_signal(&drv, &one));
}

#[test]
fn dropping_handle_disarms_the_watched_kind() {
  let drv = driver();
  let one = drv
    .signal_open(SignalSet::from_kind(SignalKind::Interrupt))
    .expect("first watch");
  let two = drv
    .signal_open(SignalSet::from_kind(SignalKind::Terminate))
    .expect("second watch");
  assert_eq!(drv.signal_armed_set(), SignalSet::TERM);
  drop(one);
  assert_eq!(
    drv.signal_armed_set(),
    SignalSet::from_kind(SignalKind::Terminate)
  );
  drv.inject_signal(SignalKind::Interrupt);
  expect_pending(poll_signal(&drv, &two));
  drv.inject_signal(SignalKind::Terminate);
  assert_eq!(expect_kind(poll_signal(&drv, &two)), SignalKind::Terminate);
  drop(two);
  assert_eq!(drv.signal_armed_set(), SignalSet::EMPTY);
}

#[test]
fn signal_close_releases_the_watch() {
  let drv = driver();
  let sig = drv.signal_open(SignalSet::INTERRUPT).expect("open watch");
  drv.signal_close(sig).expect("close watch");
  assert_eq!(drv.signal_armed_set(), SignalSet::EMPTY);
  // No watch is armed, so this delivery is dropped instead of panicking.
  drv.inject_signal(SignalKind::Interrupt);
  let fresh = drv.signal_open(SignalSet::INTERRUPT).expect("reopen watch");
  expect_pending(poll_signal(&drv, &fresh));
}

#[test]
fn handle_outliving_its_driver_releases_nothing() {
  let drv = driver();
  let sig = drv.signal_open(SignalSet::INTERRUPT).expect("open watch");
  drop(drv);
  // The weak reference no longer upgrades; dropping the handle stays a no-op.
  drop(sig);
}

#[test]
fn armed_kind_stays_while_another_watch_holds_it() {
  let drv = driver();
  let first = drv.signal_open(SignalSet::INTERRUPT).expect("first watch");
  let second = drv.signal_open(SignalSet::INTERRUPT).expect("second watch");
  drop(first);
  assert_eq!(drv.signal_armed_set(), SignalSet::INTERRUPT);
  drv.inject_signal(SignalKind::Interrupt);
  assert_eq!(
    expect_kind(poll_signal(&drv, &second)),
    SignalKind::Interrupt
  );
  drop(second);
  assert_eq!(drv.signal_armed_set(), SignalSet::EMPTY);
}

#[test]
fn foreign_handle_is_rejected_without_touching_either_driver() {
  let home = driver();
  let other = driver();
  let sig = home.signal_open(SignalSet::INTERRUPT).expect("home watch");
  let decoy = other
    .signal_open(SignalSet::from_kind(SignalKind::Terminate))
    .expect("other watch");
  match poll_signal(&other, &sig) {
    Poll::Ready(Err(err)) => assert_eq!(err.kind(), ErrorKind::InvalidInput),
    _ => panic!("foreign watch must be rejected"),
  }
  match other.signal_close(sig) {
    Ok(()) => panic!("foreign close must be rejected"),
    Err(err) => assert_eq!(err.kind(), ErrorKind::InvalidInput),
  }
  // The rejected close left both drivers intact and the owning driver released
  // the handle when it was dropped.
  assert_eq!(home.signal_armed_set(), SignalSet::EMPTY);
  assert_eq!(
    other.signal_armed_set(),
    SignalSet::from_kind(SignalKind::Terminate)
  );
  drop(decoy);
  assert_eq!(other.signal_armed_set(), SignalSet::EMPTY);
}

#[test]
fn pending_await_registers_its_waker() {
  let drv = driver();
  let sig = drv.signal_open(SignalSet::INTERRUPT).expect("open watch");
  let log = Rc::new(WakeLog::default());
  let own = waker(&log);
  let mut fut = pin!(drv.signal_next(&sig));
  assert!(poll_with(fut.as_mut(), &own).is_pending());
  drv.inject_signal(SignalKind::Interrupt);
  assert_eq!(log.wake_cnt.get(), 1);
  // The injection consumed the registration, so a second one wakes nobody.
  drv.inject_signal(SignalKind::Interrupt);
  assert_eq!(log.wake_cnt.get(), 1);
  assert_eq!(
    expect_kind(poll_with(fut.as_mut(), &own)),
    SignalKind::Interrupt
  );
}

#[test]
fn cancelled_await_unregisters_its_waker() {
  let drv = driver();
  let sig = drv.signal_open(SignalSet::INTERRUPT).expect("open watch");
  let log = Rc::new(WakeLog::default());
  {
    let own = waker(&log);
    let mut fut = pin!(drv.signal_next(&sig));
    assert!(poll_with(fut.as_mut(), &own).is_pending());
  }
  // The cancelled await cleared the slot, so the delivery only latches.
  drv.inject_signal(SignalKind::Interrupt);
  assert_eq!(log.wake_cnt.get(), 0);
  assert_eq!(expect_kind(poll_signal(&drv, &sig)), SignalKind::Interrupt);
}

/// Clones a stack-backed counter waker without heap allocation.
///
/// # Safety
///
/// `data` must point to a `Cell<usize>` that stays valid across all wakes.
unsafe fn stack_waker_clone(data: *const ()) -> RawWaker {
  RawWaker::new(data, &STACK_WAKER_VTABLE)
}

/// Increments the stack-backed wake counter.
///
/// # Safety
///
/// `data` must point to a live `Cell<usize>` on this thread.
unsafe fn stack_waker_wake(data: *const ()) {
  // SAFETY: `wake_cnt` stays alive on the stack until the end of the test.
  let cnt = unsafe { &*data.cast::<Cell<usize>>() };
  cnt.set(cnt.get() + 1);
}

/// Drops one reference to a stack-backed counter waker.
fn stack_waker_drop(_data: *const ()) {}

/// Vtable of the non-allocating counter waker.
static STACK_WAKER_VTABLE: RawWakerVTable = RawWakerVTable::new(
  stack_waker_clone,
  stack_waker_wake,
  stack_waker_wake,
  stack_waker_drop,
);

/// Builds a waker backed by `wake_cnt` without allocating on the heap.
fn stack_waker(wake_cnt: &Cell<usize>) -> Waker {
  // SAFETY: every vtable entry reads only the caller's live `Cell<usize>`.
  unsafe {
    Waker::from_raw(RawWaker::new(
      (&raw const *wake_cnt).cast(),
      &STACK_WAKER_VTABLE,
    ))
  }
}

#[test]
fn close_while_a_waiter_is_parked_wakes_it() {
  let drv = driver();
  let sig = drv.signal_open(SignalSet::INTERRUPT).expect("open watch");
  let wake_cnt = Cell::new(0usize);
  let own = stack_waker(&wake_cnt);
  {
    // Keeping the future un-dropped on the stack releases `&sig` without
    // running `SignalWait::drop`, while the non-allocating waker avoids any
    // leaked heap allocation under Miri.
    let mut fut = ManuallyDrop::new(drv.signal_next(&sig));
    // SAFETY: `fut` never moves inside this block and owns no heap storage.
    let pinned = unsafe { Pin::new_unchecked(&mut *fut) };
    assert!(poll_with(pinned, &own).is_pending());
  }
  assert_eq!(wake_cnt.get(), 0);
  // Closing the watch must wake the parked await instead of dropping its
  // waker: a real backend reports EPOLLHUP when the signalfd closes, and a
  // dropped waker would leave the waiter parked forever.
  drv.signal_close(sig).expect("close watch");
  assert_eq!(wake_cnt.get(), 1);
}

#[test]
fn waker_release_reenters_the_driver_outside_the_borrow() {
  let drv = driver();
  let sig = drv.signal_open(SignalSet::INTERRUPT).expect("open watch");
  // Distinct payloads, so the second waker is not `will_wake`-equal to the
  // first and does replace the registration.
  let one = Rc::new(WakeLog {
    probe: Some(Rc::clone(&drv)),
    ..WakeLog::default()
  });
  let two = Rc::new(WakeLog {
    probe: Some(Rc::clone(&drv)),
    ..WakeLog::default()
  });
  let first = waker(&one);
  let second = waker(&two);
  {
    let mut fut = pin!(drv.signal_next(&sig));
    assert!(poll_with(fut.as_mut(), &first).is_pending());
    // Replacing the registered waker releases the previous copies while no
    // shared state borrow is held, so each probe may borrow the driver again.
    assert!(poll_with(fut.as_mut(), &second).is_pending());
  }
  // The slot copy and the await copy of each waker are released by now.
  assert_eq!(one.drop_cnt.get(), 2);
  assert_eq!(two.drop_cnt.get(), 2);
  assert_eq!(drv.signal_armed_set(), SignalSet::INTERRUPT);
}

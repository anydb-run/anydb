#![cfg(all(target_os = "windows", feature = "signal"))]

//! Integration tests of the Windows console-control `SignalDriver`.
//!
//! Windows cannot raise a control event for the current process from user
//! mode, so a test drives the hidden simulation hook and then lets the loop
//! drain the delivery exactly like a real event.

use std::{
  future::Future,
  io,
  pin::pin,
  rc::Rc,
  sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
  },
  task::{Context, Poll, Wake, Waker},
  time::Duration,
};

use hio_queue::{SpinMutex as Mutex, SpinMutexGuard as MutexGuard};
use hio_trait::{DriverCfg, IoDriver, IoError, SignalDriver, SignalKind, SignalSet};
use hio_win::{WinDriver, simulate_ctrl_event};
use windows_sys::Win32::System::Console::{
  CTRL_BREAK_EVENT, CTRL_C_EVENT, CTRL_CLOSE_EVENT, CTRL_LOGOFF_EVENT, CTRL_SHUTDOWN_EVENT,
};

/// Serializes the tests, because the console registry is process-wide.
static TEST_LOCK: Mutex<()> = Mutex::new(());

/// Waker that records every wake on a shared flag.
struct FlagWake(AtomicBool);

impl Wake for FlagWake {
  fn wake(self: Arc<Self>) {
    self.0.store(true, Ordering::Release);
  }

  fn wake_by_ref(self: &Arc<Self>) {
    self.0.store(true, Ordering::Release);
  }
}

/// Serializes one test against every other test of this binary.
fn test_guard() -> MutexGuard<'static, ()> {
  TEST_LOCK.lock()
}

/// Creates one driver whose completion port only this test harvests.
fn new_driver() -> (Rc<WinDriver>, hio_win::WinWake) {
  WinDriver::new(&DriverCfg::new()).expect("create the Windows driver")
}

/// Runs one non-blocking loop turn so raised deliveries reach their handles.
fn turn(driver: &WinDriver) {
  driver
    .submit_wait(Some(Duration::ZERO))
    .expect("run one non-blocking turn");
}

/// Polls a future known to be ready.
fn poll_ready<F: Future>(fut: F) -> F::Output {
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  match fut.as_mut().poll(&mut cx) {
    Poll::Ready(out) => out,
    Poll::Pending => panic!("the future must be ready"),
  }
}

/// Opens a set and returns the failure, panicking on success.
fn open_error(driver: &WinDriver, set: SignalSet) -> IoError {
  match driver.signal_open(set) {
    Ok(sig) => {
      drop(sig);
      panic!("opening {set:?} must fail");
    }
    Err(err) => err,
  }
}

#[test]
fn supported_set_is_the_shutdown_set() {
  let _guard = test_guard();
  let (driver, _wake) = new_driver();
  let supported = driver.cap().signal;
  assert_eq!(supported, SignalSet::SHUTDOWN);
  for kind in [
    SignalKind::Interrupt,
    SignalKind::Terminate,
    SignalKind::Close,
    SignalKind::Quit,
    SignalKind::Logoff,
  ] {
    assert!(supported.contains(kind), "{kind:?} must be supported");
  }
  for kind in [
    SignalKind::Hangup,
    SignalKind::WindowResize,
    SignalKind::User1,
    SignalKind::User2,
    SignalKind::Child,
    SignalKind::Pipe,
    SignalKind::Alarm,
  ] {
    assert!(!supported.contains(kind), "{kind:?} must be unsupported");
  }
  assert_eq!(simulate_ctrl_event(u32::MAX), None);
}

#[test]
fn empty_or_unsupported_set_is_rejected() {
  let _guard = test_guard();
  let (driver, _wake) = new_driver();
  let err = open_error(&driver, SignalSet::EMPTY);
  assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

  for kind in [
    SignalKind::Hangup,
    SignalKind::WindowResize,
    SignalKind::User1,
    SignalKind::User2,
    SignalKind::Child,
    SignalKind::Pipe,
    SignalKind::Alarm,
  ] {
    let err = open_error(&driver, kind.as_set());
    assert_eq!(err.kind(), io::ErrorKind::Unsupported, "{kind:?}");
  }
}

#[test]
fn each_console_event_maps_to_its_kind() {
  let _guard = test_guard();
  let (driver, _wake) = new_driver();
  let sig = driver
    .signal_open(SignalSet::SHUTDOWN)
    .expect("open every supported kind");

  for (ctrl_type, kind) in [
    (CTRL_C_EVENT, SignalKind::Interrupt),
    (CTRL_BREAK_EVENT, SignalKind::Quit),
    (CTRL_CLOSE_EVENT, SignalKind::Close),
    (CTRL_LOGOFF_EVENT, SignalKind::Logoff),
    (CTRL_SHUTDOWN_EVENT, SignalKind::Terminate),
  ] {
    assert_eq!(simulate_ctrl_event(ctrl_type), Some(kind));
    turn(&driver);
    assert_eq!(
      poll_ready(driver.signal_next(&sig)).expect("delivery"),
      kind
    );
  }

  // `Hangup` is the Unix `SIGHUP` and has no Windows console event.
  let err = open_error(&driver, SignalKind::Hangup.as_set());
  assert_eq!(err.kind(), io::ErrorKind::Unsupported);
}

#[test]
fn pending_await_is_woken_by_a_delivery() {
  let _guard = test_guard();
  let (driver, _wake) = new_driver();
  let sig = driver
    .signal_open(SignalKind::Interrupt.as_set())
    .expect("open Ctrl+C");

  let flag = Arc::new(FlagWake(AtomicBool::new(false)));
  let waker = Waker::from(Arc::clone(&flag));
  let mut cx = Context::from_waker(&waker);
  let future = driver.signal_next(&sig);
  let mut future = pin!(future);

  assert!(matches!(future.as_mut().poll(&mut cx), Poll::Pending));
  assert_eq!(
    simulate_ctrl_event(CTRL_C_EVENT),
    Some(SignalKind::Interrupt)
  );
  turn(&driver);
  assert!(
    flag.0.load(Ordering::Acquire),
    "the loop must wake the awaiting task"
  );
  assert!(matches!(
    future.as_mut().poll(&mut cx),
    Poll::Ready(Ok(SignalKind::Interrupt))
  ));
}

#[test]
fn a_late_loop_does_not_replay_older_events() {
  let _guard = test_guard();
  let (driver_a, _wake_a) = new_driver();
  let sig_a = driver_a
    .signal_open(SignalKind::Interrupt.as_set())
    .expect("open Ctrl+C on the first loop");
  assert_eq!(
    simulate_ctrl_event(CTRL_C_EVENT),
    Some(SignalKind::Interrupt)
  );
  turn(&driver_a);
  assert_eq!(
    poll_ready(driver_a.signal_next(&sig_a)).expect("first delivery"),
    SignalKind::Interrupt
  );

  // A second loop opens the same kind after the generation above advanced.
  // It must not observe the event raised before its own open.
  let (driver_b, _wake_b) = new_driver();
  let sig_b = driver_b
    .signal_open(SignalKind::Interrupt.as_set())
    .expect("open Ctrl+C on the second loop");
  turn(&driver_b);
  let flag = Arc::new(FlagWake(AtomicBool::new(false)));
  let waker = Waker::from(Arc::clone(&flag));
  let mut cx = Context::from_waker(&waker);
  let future = driver_b.signal_next(&sig_b);
  let mut future = pin!(future);
  assert!(
    matches!(future.as_mut().poll(&mut cx), Poll::Pending),
    "an older generation must not be delivered to a late loop"
  );

  // A new event still reaches the late loop.
  assert_eq!(
    simulate_ctrl_event(CTRL_C_EVENT),
    Some(SignalKind::Interrupt)
  );
  turn(&driver_b);
  assert!(matches!(
    future.as_mut().poll(&mut cx),
    Poll::Ready(Ok(SignalKind::Interrupt))
  ));
}

#[test]
fn handle_lifecycle_keeps_the_loop_registered() {
  let _guard = test_guard();
  let (driver, _wake) = new_driver();
  let first = driver
    .signal_open(SignalKind::Interrupt.as_set())
    .expect("open the first handle");
  let second = driver
    .signal_open(SignalKind::Interrupt.as_set())
    .expect("open the second handle");

  // Closing one of two handles keeps the loop subscribed for the other.
  driver.signal_close(first).expect("close the first handle");
  assert_eq!(
    simulate_ctrl_event(CTRL_C_EVENT),
    Some(SignalKind::Interrupt)
  );
  turn(&driver);
  assert_eq!(
    poll_ready(driver.signal_next(&second)).expect("delivery"),
    SignalKind::Interrupt
  );
  driver
    .signal_close(second)
    .expect("close the second handle");

  // A handle opened after the loop unregistered still receives deliveries.
  let third = driver
    .signal_open(SignalKind::Interrupt.as_set())
    .expect("open a handle after the registry emptied");
  assert_eq!(
    simulate_ctrl_event(CTRL_C_EVENT),
    Some(SignalKind::Interrupt)
  );
  turn(&driver);
  assert_eq!(
    poll_ready(driver.signal_next(&third)).expect("delivery"),
    SignalKind::Interrupt
  );
}

#[test]
fn a_handle_of_another_loop_is_rejected() {
  let _guard = test_guard();
  let (driver_a, _wake_a) = new_driver();
  let (driver_b, _wake_b) = new_driver();
  let sig = driver_a
    .signal_open(SignalKind::Interrupt.as_set())
    .expect("open Ctrl+C on the first loop");

  let err = poll_ready(driver_b.signal_next(&sig))
    .expect_err("a loop must reject a wait on a foreign handle");
  assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

  let err = driver_b
    .signal_close(sig)
    .expect_err("a loop must reject a close of a foreign handle");
  assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

  // The rejected handle still releases its own subscription through `Drop`.
  assert_eq!(simulate_ctrl_event(CTRL_C_EVENT), None);
}

#[test]
fn a_cancelled_wait_clears_its_waker() {
  let _guard = test_guard();
  let (driver, _wake) = new_driver();
  let sig = driver
    .signal_open(SignalKind::Interrupt.as_set())
    .expect("open Ctrl+C");

  let flag = Arc::new(FlagWake(AtomicBool::new(false)));
  let waker = Waker::from(Arc::clone(&flag));
  let mut cx = Context::from_waker(&waker);
  {
    let future = driver.signal_next(&sig);
    let mut future = pin!(future);
    assert!(matches!(future.as_mut().poll(&mut cx), Poll::Pending));
  }

  // The cancelled wait must no longer be registered, so the delivery neither
  // wakes it nor loses the event for the next await.
  assert_eq!(
    simulate_ctrl_event(CTRL_C_EVENT),
    Some(SignalKind::Interrupt)
  );
  turn(&driver);
  assert!(
    !flag.0.load(Ordering::Acquire),
    "a cancelled wait must not be woken"
  );
  assert_eq!(
    poll_ready(driver.signal_next(&sig)).expect("the delivery stays latched"),
    SignalKind::Interrupt
  );
}

#[test]
fn a_new_handle_does_not_replay_an_earlier_event() {
  let _guard = test_guard();
  let (driver, _wake) = new_driver();
  let first = driver
    .signal_open(SignalKind::Interrupt.as_set())
    .expect("open the first handle");

  // Raise the event before the second handle exists and let the next turn
  // harvest it, so it belongs to the first handle alone.
  assert_eq!(
    simulate_ctrl_event(CTRL_C_EVENT),
    Some(SignalKind::Interrupt)
  );
  let second = driver
    .signal_open(SignalKind::Interrupt.as_set())
    .expect("open the second handle");
  turn(&driver);

  let flag = Arc::new(FlagWake(AtomicBool::new(false)));
  let waker = Waker::from(Arc::clone(&flag));
  let mut cx = Context::from_waker(&waker);
  let future = driver.signal_next(&second);
  let mut future = pin!(future);
  assert!(
    matches!(future.as_mut().poll(&mut cx), Poll::Pending),
    "a new handle must not replay an event raised before it opened"
  );
  assert_eq!(
    poll_ready(driver.signal_next(&first)).expect("the first handle keeps the delivery"),
    SignalKind::Interrupt
  );

  // A later event still reaches both handles.
  assert_eq!(
    simulate_ctrl_event(CTRL_C_EVENT),
    Some(SignalKind::Interrupt)
  );
  turn(&driver);
  assert!(matches!(
    future.as_mut().poll(&mut cx),
    Poll::Ready(Ok(SignalKind::Interrupt))
  ));
  assert_eq!(
    poll_ready(driver.signal_next(&first)).expect("the later delivery reaches both handles"),
    SignalKind::Interrupt
  );
}

#[test]
fn a_handle_outliving_its_loop_stays_inert() {
  let _guard = test_guard();
  let sig = {
    let (driver, _wake) = new_driver();
    let sig = driver
      .signal_open(SignalKind::Interrupt.as_set())
      .expect("open Ctrl+C");
    drop(driver);
    sig
  };
  // The loop shutdown removed its subscription, so the event has no receiver.
  assert_eq!(simulate_ctrl_event(CTRL_C_EVENT), None);
  // Dropping the inert handle must neither panic nor touch the dead loop.
  drop(sig);
}

#![cfg(all(target_os = "linux", feature = "signal"))]
#![cfg(not(miri))]

//! Linux signal integration test: persistent watches, latched deliveries,
//! multiple handles, rejection paths, disposition restore and await safety.
//!
//! Signals are process-wide, so every test serializes on one mutex; otherwise a
//! delivery raised by one test would be observed by another test's loop.

#![expect(
  clippy::disallowed_methods,
  reason = "the test crosses a real thread boundary to exercise the cross-core wake and process path"
)]
pub mod support;

use std::{
  future::Future,
  io::ErrorKind,
  mem::MaybeUninit,
  ptr::{null, null_mut},
  sync::{Mutex, MutexGuard, PoisonError},
  task::{Context, Waker},
  thread,
  time::{Duration, Instant},
};

use hio_linux::{LinuxBackend, LinuxDriver};
use hio_trait::{IoDriver, SignalDriver, SignalKind, SignalSet};
use support::{OP_TIMEOUT, default_driver};

/// Serializes tests because the process shares one signal disposition.
#[expect(
  clippy::disallowed_types,
  reason = "the process-wide signal disposition is shared across tests"
)]
static TEST_LOCK: Mutex<()> = Mutex::new(());

/// Acquires the serialization lock even after an earlier test panicked.
fn test_lock() -> MutexGuard<'static, ()> {
  TEST_LOCK.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Polls `fut`, waiting on the driver whenever it is pending.
fn block_on<F: Future>(driver: &LinuxDriver, fut: F) -> F::Output {
  support::block_on_with(driver, fut, OP_TIMEOUT, Duration::from_millis(50))
}

/// Raises one signal on the calling thread.
fn raise(sig: libc::c_int) {
  // SAFETY: `raise` targets the calling thread and takes no pointer.
  let res = unsafe { libc::raise(sig) };
  assert_eq!(res, 0, "raise failed");
}

/// Address a disposition carries for `handler`.
fn handler_addr(handler: extern "C" fn(libc::c_int)) -> libc::sighandler_t {
  handler as *const () as libc::sighandler_t
}

/// Queries the current disposition of `sig`.
fn query_action(sig: libc::c_int) -> libc::sigaction {
  let mut old = MaybeUninit::<libc::sigaction>::uninit();
  // SAFETY: a null new action only asks for the current disposition, which is
  // written into `old` on success.
  let res = unsafe { libc::sigaction(sig, null(), old.as_mut_ptr()) };
  assert_eq!(res, 0, "sigaction query failed");
  // SAFETY: the successful query initialised `old`.
  unsafe { old.assume_init() }
}

/// Installs `handler` on `sig` and returns the disposition it replaced.
fn install_custom(sig: libc::c_int, handler: extern "C" fn(libc::c_int)) -> libc::sigaction {
  let mut mask = MaybeUninit::<libc::sigset_t>::uninit();
  // SAFETY: `sigemptyset` writes one set through this pointer.
  let _ = unsafe { libc::sigemptyset(mask.as_mut_ptr()) };
  // SAFETY: a successful `sigemptyset` initialised every byte of the set.
  let mask = unsafe { mask.assume_init() };
  let action = libc::sigaction {
    sa_sigaction: handler_addr(handler),
    sa_mask: mask,
    sa_flags: libc::SA_RESTART,
    sa_restorer: None,
  };
  let mut old = MaybeUninit::<libc::sigaction>::uninit();
  // SAFETY: `action` is fully initialised and `old` receives the disposition it
  // replaces on success.
  let res = unsafe { libc::sigaction(sig, &raw const action, old.as_mut_ptr()) };
  assert_eq!(res, 0, "sigaction install failed");
  // SAFETY: the successful install initialised `old`.
  unsafe { old.assume_init() }
}

/// Restores a disposition captured by [`install_custom`].
fn restore_action(sig: libc::c_int, action: &libc::sigaction) {
  // SAFETY: `action` came from a `sigaction` call on the same signal number.
  let res = unsafe { libc::sigaction(sig, action, null_mut()) };
  assert_eq!(res, 0, "sigaction restore failed");
}

/// Replacement disposition used by the restore test.
extern "C" fn custom_handler(_sig: libc::c_int) {}

#[test]
fn single_signal_delivers() {
  let _guard = test_lock();
  let driver = default_driver();
  let sig = driver
    .signal_open(SignalKind::User1.as_set())
    .expect("open failed");
  raise(libc::SIGUSR1);
  let kind = block_on(&driver, driver.signal_next(&sig)).expect("next failed");
  assert_eq!(kind, SignalKind::User1);
}

#[test]
fn multi_signal_set_delivers_every_kind() {
  let _guard = test_lock();
  let driver = default_driver();
  let set = SignalKind::User1
    .as_set()
    .union(SignalKind::WindowResize.as_set());
  let sig = driver.signal_open(set).expect("open failed");
  raise(libc::SIGWINCH);
  raise(libc::SIGUSR1);
  let first = block_on(&driver, driver.signal_next(&sig)).expect("first delivery failed");
  let second = block_on(&driver, driver.signal_next(&sig)).expect("second delivery failed");
  let got = SignalSet::from_kind(first).union(SignalSet::from_kind(second));
  assert_eq!(got, set);
}

#[test]
fn await_gap_does_not_lose_delivery() {
  let _guard = test_lock();
  let driver = default_driver();
  let sig = driver
    .signal_open(SignalKind::User2.as_set())
    .expect("open failed");
  // The delivery lands before anything is awaited.
  raise(libc::SIGUSR2);
  let kind = block_on(&driver, driver.signal_next(&sig)).expect("latched delivery lost");
  assert_eq!(kind, SignalKind::User2);

  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let mut pending = Box::pin(driver.signal_next(&sig));
  assert!(
    pending.as_mut().poll(&mut cx).is_pending(),
    "an idle watch reported a delivery"
  );
  raise(libc::SIGUSR2);
  assert_eq!(
    block_on(&driver, pending).expect("delivery after pending await failed"),
    SignalKind::User2
  );
}

#[test]
fn delivery_before_open_is_not_replayed() {
  let _guard = test_lock();
  let driver = default_driver();
  let first = driver
    .signal_open(SignalKind::User1.as_set())
    .expect("first open failed");
  raise(libc::SIGUSR1);
  // Opening a second watch must not replay a delivery raised before it.
  let second = driver
    .signal_open(SignalKind::User1.as_set())
    .expect("second open failed");
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let mut pending = Box::pin(driver.signal_next(&second));
  assert!(
    pending.as_mut().poll(&mut cx).is_pending(),
    "a new watch replayed a pre-open delivery"
  );
  // The watch that was open when the signal arrived still owns it.
  assert_eq!(
    block_on(&driver, driver.signal_next(&first)).expect("first handle lost the delivery"),
    SignalKind::User1
  );
  raise(libc::SIGUSR1);
  assert_eq!(
    block_on(&driver, pending).expect("new watch missed a later delivery"),
    SignalKind::User1
  );
}

#[test]
fn multiple_handle_watch_independently() {
  let _guard = test_lock();
  let driver = default_driver();
  let shared = driver
    .signal_open(SignalKind::User1.as_set())
    .expect("first open failed");
  let other = driver
    .signal_open(SignalKind::User1.as_set())
    .expect("second open failed");
  raise(libc::SIGUSR1);
  assert_eq!(
    block_on(&driver, driver.signal_next(&other)).expect("second handle failed"),
    SignalKind::User1
  );
  assert_eq!(
    block_on(&driver, driver.signal_next(&shared)).expect("first handle failed"),
    SignalKind::User1
  );
  // Releasing one handle keeps the other armed.
  drop(shared);
  raise(libc::SIGUSR1);
  assert_eq!(
    block_on(&driver, driver.signal_next(&other)).expect("surviving handle failed"),
    SignalKind::User1
  );
}

#[test]
fn empty_set_is_rejected() {
  let _guard = test_lock();
  let driver = default_driver();
  let err = driver
    .signal_open(SignalSet::EMPTY)
    .err()
    .expect("empty set was accepted");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);
}

#[test]
fn close_and_logoff_are_rejected() {
  let _guard = test_lock();
  let driver = default_driver();
  // Linux has no CTRL_CLOSE_EVENT and no session-logoff signal, while SIGHUP
  // stays available for reload-style handling.
  let supported = driver.cap().signal;
  assert!(supported.contains(SignalKind::Hangup));
  assert!(!supported.contains(SignalKind::Close));
  assert!(!supported.contains(SignalKind::Logoff));
  assert_eq!(supported.len(), SignalKind::COUNT - 2);
  for kind in [SignalKind::Close, SignalKind::Logoff] {
    let err = driver
      .signal_open(kind.as_set())
      .err()
      .unwrap_or_else(|| panic!("{kind:?} watch was accepted"));
    assert_eq!(err.kind(), ErrorKind::Unsupported);
  }
}

#[test]
fn drop_restores_previous_disposition() {
  let _guard = test_lock();
  let previous = install_custom(libc::SIGUSR1, custom_handler);
  {
    let driver = default_driver();
    let sig = driver
      .signal_open(SignalKind::User1.as_set())
      .expect("open failed");
    assert_ne!(
      query_action(libc::SIGUSR1).sa_sigaction,
      handler_addr(custom_handler),
      "the watch did not take over the disposition"
    );
    drop(sig);
    assert_eq!(
      query_action(libc::SIGUSR1).sa_sigaction,
      handler_addr(custom_handler),
      "closing the last handle did not restore the disposition"
    );
  }
  assert_eq!(
    query_action(libc::SIGUSR1).sa_sigaction,
    handler_addr(custom_handler),
    "dropping the driver disturbed the restored disposition"
  );
  restore_action(libc::SIGUSR1, &previous);
}

#[test]
fn canceled_await_keeps_delivery() {
  let _guard = test_lock();
  let driver = default_driver();
  let sig = driver
    .signal_open(SignalKind::User1.as_set())
    .expect("open failed");
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  {
    let mut pending = Box::pin(driver.signal_next(&sig));
    assert!(pending.as_mut().poll(&mut cx).is_pending());
    // Dropping the pending await must not lose the next delivery.
    drop(pending);
  }
  raise(libc::SIGUSR1);
  assert_eq!(
    block_on(&driver, driver.signal_next(&sig)).expect("delivery lost after cancel"),
    SignalKind::User1
  );
}

#[test]
fn blocking_wait_wakes_from_another_thread() {
  let _guard = test_lock();
  let driver = default_driver();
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
  // epoll counts the wake descriptor as well when it returns beside the signal.
  assert!(
    harvested == 1 || (driver.backend() == LinuxBackend::Epoll && harvested == 2),
    "unexpected completion count for one signal: {harvested}"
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

#[test]
fn foreign_signal_next_is_rejected() {
  let _guard = test_lock();
  let owner = default_driver();
  let other = default_driver();
  let sig = owner
    .signal_open(SignalKind::User1.as_set())
    .expect("open failed");
  let err = block_on(&other, other.signal_next(&sig))
    .expect_err("a foreign driver awaited another loop's handle");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);
}

#[test]
fn foreign_signal_close_is_rejected() {
  let _guard = test_lock();
  let owner = default_driver();
  let other = default_driver();
  let sig = owner
    .signal_open(SignalKind::User1.as_set())
    .expect("open failed");
  let err = other
    .signal_close(sig)
    .expect_err("a foreign driver closed another loop's handle");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);
  // The rejected close left the owner able to accept a fresh watch.
  let sig = owner
    .signal_open(SignalKind::User1.as_set())
    .expect("owner rejected a new watch");
  raise(libc::SIGUSR1);
  assert_eq!(
    block_on(&owner, owner.signal_next(&sig)).expect("owner delivery failed"),
    SignalKind::User1
  );
}

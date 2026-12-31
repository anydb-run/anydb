#![cfg(all(target_os = "macos", feature = "signal"))]
#![expect(
  clippy::disallowed_types,
  reason = "integration tests share process-wide fixtures across threads with a lock and counters"
)]

//! Integration tests for the `kqueue`-backed [`SignalDriver`] on macOS.
//!
//! Process signal dispositions are global, so every test takes one static lock
//! and the suite never leaves `SIG_IGN` installed after it returns.

#![expect(
  clippy::disallowed_methods,
  reason = "the test crosses a real thread boundary to exercise the cross-core wake and process path"
)]
use std::{
  io,
  mem::MaybeUninit,
  process::Command,
  ptr,
  sync::{Mutex, MutexGuard, PoisonError},
  time::Duration,
};

use hio_exec::{Executor, join, sleep, timeout};
use hio_mac::MacDriver;
use hio_trait::{DriverCfg, IoDriver, SignalDriver, SignalKind, SignalSet};
use libc::{
  SIG_IGN, SIGALRM, SIGCHLD, SIGHUP, SIGUSR1, SIGUSR2, SIGWINCH, c_int, getpid, kill, sigaction,
};

/// Serializes the tests because a process has one disposition per signal.
static TEST_LOCK: Mutex<()> = Mutex::new(());

fn test_lock() -> MutexGuard<'static, ()> {
  TEST_LOCK.lock().unwrap_or_else(PoisonError::into_inner)
}

fn new_exec() -> Executor<MacDriver> {
  let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("create the macOS driver");
  Executor::new(driver)
}

/// Delivers `sig_num` to this process.
fn send_signal(sig_num: c_int) {
  // SAFETY: `getpid` and `kill` take plain integers and only target this process.
  let rc = unsafe { kill(getpid(), sig_num) };
  assert_eq!(rc, 0, "send signal {sig_num}");
}

/// Reads the current disposition of `sig_num`.
fn query_disposition(sig_num: c_int) -> libc::sigaction {
  let mut action = MaybeUninit::<libc::sigaction>::uninit();
  // SAFETY: a null request only reads the current disposition into `action`.
  let rc = unsafe { sigaction(sig_num, ptr::null(), action.as_mut_ptr()) };
  assert_eq!(rc, 0, "query signal {sig_num}");
  // SAFETY: a successful `sigaction` initialized all bytes of `action`.
  unsafe { action.assume_init() }
}

#[test]
fn single_kind_is_delivered() {
  let _lock = test_lock();
  let exec = new_exec();
  exec.block_on(async {
    let drv = exec.driver();
    let sig = drv
      .signal_open(SignalKind::User1.as_set())
      .expect("open SIGUSR1");
    send_signal(SIGUSR1);
    assert_eq!(
      drv.signal_next(&sig).await.expect("wait SIGUSR1"),
      SignalKind::User1
    );
    drv.signal_close(sig).expect("close the watch");
  });
}

#[test]
fn multi_kind_set_is_delivered_in_order() {
  let _lock = test_lock();
  let exec = new_exec();
  exec.block_on(async {
    let drv = exec.driver();
    let set =
      SignalKind::User1.as_set() | SignalKind::User2.as_set() | SignalKind::WindowResize.as_set();
    let sig = drv.signal_open(set).expect("open the multi-kind watch");
    let kind_li = [
      (SIGUSR1, SignalKind::User1),
      (SIGUSR2, SignalKind::User2),
      (SIGWINCH, SignalKind::WindowResize),
    ];
    for (sig_num, kind) in kind_li {
      send_signal(sig_num);
      assert_eq!(
        drv.signal_next(&sig).await.expect("wait a queued kind"),
        kind
      );
    }
    drv.signal_close(sig).expect("close the watch");
  });
}

#[test]
fn signal_between_awaits_is_latched() {
  let _lock = test_lock();
  let exec = new_exec();
  exec.block_on(async {
    let drv = exec.driver();
    let set = SignalKind::User1.as_set() | SignalKind::User2.as_set();
    let sig = drv.signal_open(set).expect("open SIGUSR1/SIGUSR2");
    send_signal(SIGUSR1);
    assert_eq!(
      drv.signal_next(&sig).await.expect("wait SIGUSR1"),
      SignalKind::User1
    );
    // No wait is active here, but the loop keeps turning and latches SIGUSR2.
    send_signal(SIGUSR2);
    sleep(Duration::from_millis(40)).await;
    assert_eq!(
      drv.signal_next(&sig).await.expect("latched SIGUSR2"),
      SignalKind::User2
    );
    drv.signal_close(sig).expect("close the watch");
  });
}

#[test]
fn multiple_handle_receive_concurrently() {
  let _lock = test_lock();
  let exec = new_exec();
  exec.block_on(async {
    let drv = exec.driver();
    let sig_a = drv
      .signal_open(SignalKind::User1.as_set())
      .expect("open the narrow watch");
    let sig_b = drv
      .signal_open(SignalKind::User1.as_set() | SignalKind::User2.as_set())
      .expect("open the wide watch");
    send_signal(SIGUSR1);
    let (got_a, got_b) = join(drv.signal_next(&sig_a), drv.signal_next(&sig_b)).await;
    assert_eq!(got_a.expect("narrow watch"), SignalKind::User1);
    assert_eq!(got_b.expect("wide watch"), SignalKind::User1);
    // Only the wide watch subscribed to SIGUSR2.
    send_signal(SIGUSR2);
    assert_eq!(
      drv.signal_next(&sig_b).await.expect("wide watch SIGUSR2"),
      SignalKind::User2
    );
    drv.signal_close(sig_a).expect("close the narrow watch");
    drv.signal_close(sig_b).expect("close the wide watch");
  });
}

#[test]
fn empty_and_unsupported_set_is_rejected() {
  let _lock = test_lock();
  let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("create the macOS driver");
  assert_eq!(
    driver
      .signal_open(SignalSet::EMPTY)
      .err()
      .expect("an empty set must be rejected")
      .kind(),
    io::ErrorKind::InvalidInput
  );
  // macOS has no `CTRL_CLOSE_EVENT` and no session-logoff signal.
  for kind in [SignalKind::Close, SignalKind::Logoff] {
    assert_eq!(
      driver
        .signal_open(kind.as_set())
        .err()
        .expect("the kind must be unsupported")
        .kind(),
      io::ErrorKind::Unsupported,
      "{kind:?} must be rejected"
    );
    assert!(
      !driver.cap().signal.contains(kind),
      "{kind:?} must not be advertised"
    );
  }
}

#[test]
fn hangup_is_delivered() {
  let _lock = test_lock();
  let exec = new_exec();
  exec.block_on(async {
    let drv = exec.driver();
    assert!(
      drv.cap().signal.contains(SignalKind::Hangup),
      "SIGHUP drives the reload path and must be supported"
    );
    let sig = drv.signal_open(SignalSet::RELOAD).expect("open SIGHUP");
    send_signal(SIGHUP);
    assert_eq!(
      drv.signal_next(&sig).await.expect("wait SIGHUP"),
      SignalKind::Hangup
    );
    drv.signal_close(sig).expect("close the watch");
  });
}

#[test]
fn drop_restores_previous_disposition() {
  let _lock = test_lock();
  let before = query_disposition(SIGALRM);

  // Closing the handle restores the saved disposition.
  let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("create the macOS driver");
  let sig = driver
    .signal_open(SignalKind::Alarm.as_set())
    .expect("open SIGALRM");
  assert_eq!(query_disposition(SIGALRM).sa_sigaction, SIG_IGN);
  driver.signal_close(sig).expect("close the watch");
  assert_eq!(query_disposition(SIGALRM).sa_sigaction, before.sa_sigaction);
  drop(driver);

  // Dropping the driver while the handle is alive also restores it.
  let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("create the macOS driver");
  let sig = driver
    .signal_open(SignalKind::Alarm.as_set())
    .expect("open SIGALRM");
  assert_eq!(query_disposition(SIGALRM).sa_sigaction, SIG_IGN);
  drop(driver);
  assert_eq!(query_disposition(SIGALRM).sa_sigaction, before.sa_sigaction);
  // A handle that outlives its loop is inert.
  drop(sig);
}

#[test]
fn cancelled_wait_is_safe() {
  let _lock = test_lock();
  let exec = new_exec();
  exec.block_on(async {
    let drv = exec.driver();
    let sig = drv
      .signal_open(SignalKind::User2.as_set())
      .expect("open SIGUSR2");
    let cancelled = timeout(Duration::from_millis(20), drv.signal_next(&sig)).await;
    assert!(
      cancelled.is_err(),
      "the wait must time out before any delivery"
    );
    // The cancelled future must not leave a stale waker or consume later work.
    send_signal(SIGUSR2);
    assert_eq!(
      drv.signal_next(&sig).await.expect("wait SIGUSR2"),
      SignalKind::User2
    );
    drv.signal_close(sig).expect("close the watch");
  });
}

#[test]
fn foreign_close_is_rejected_and_the_owner_releases_the_handle() {
  let _lock = test_lock();
  let before = query_disposition(SIGUSR1);
  let exec = new_exec();
  let (other, _wake) = MacDriver::new(&DriverCfg::new()).expect("create the other driver");
  exec.block_on(async {
    let home = exec.driver();
    let sig = home
      .signal_open(SignalKind::User1.as_set())
      .expect("open SIGUSR1 on the owning driver");
    let decoy = other
      .signal_open(SignalKind::User2.as_set())
      .expect("open SIGUSR2 on the other driver");
    assert_eq!(query_disposition(SIGUSR1).sa_sigaction, SIG_IGN);

    // A wait from the other loop is rejected before it registers anything.
    let err = other
      .signal_next(&sig)
      .await
      .expect_err("a wait from another driver must be rejected");
    assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

    let err = other
      .signal_close(sig)
      .expect_err("a close from another driver must be rejected");
    assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

    // The rejection left the other loop untouched, and the consumed handle was
    // released by its own loop on drop, restoring the disposition instead of
    // leaving SIG_IGN behind.
    assert_eq!(query_disposition(SIGUSR1).sa_sigaction, before.sa_sigaction);
    assert_eq!(query_disposition(SIGUSR2).sa_sigaction, SIG_IGN);

    // The owning loop keeps delivering after the rejected call.
    let again = home
      .signal_open(SignalKind::User1.as_set())
      .expect("reopen SIGUSR1 on the owning driver");
    send_signal(SIGUSR1);
    assert_eq!(
      home.signal_next(&again).await.expect("wait SIGUSR1"),
      SignalKind::User1
    );
    home.signal_close(again).expect("close the owning watch");
    other.signal_close(decoy).expect("close the other watch");
  });
}

#[test]
fn child_watch_keeps_waitpid_semantics() {
  let _lock = test_lock();
  let before = query_disposition(SIGCHLD);
  let exec = new_exec();
  exec.block_on(async {
    let drv = exec.driver();
    let sig = drv
      .signal_open(SignalKind::Child.as_set())
      .expect("open SIGCHLD");
    // `SIG_IGN` on `SIGCHLD` would make the kernel reap the child itself; the
    // installed handler must also restart the syscalls it interrupts.
    let armed = query_disposition(SIGCHLD);
    assert_ne!(
      armed.sa_sigaction, SIG_IGN,
      "SIGCHLD must not be ignored while a watch is armed"
    );
    assert!(
      armed.sa_flags & libc::SA_RESTART != 0,
      "the SIGCHLD handler must restart interrupted syscalls"
    );
    let mut child = Command::new("/bin/sh")
      .args(["-c", "exit 7"])
      .spawn()
      .expect("spawn a child process");
    assert_eq!(
      drv.signal_next(&sig).await.expect("wait SIGCHLD"),
      SignalKind::Child
    );
    // An ignored `SIGCHLD` would have the kernel reap the child itself, so this
    // `waitpid` would fail with `ECHILD` instead of reporting exit code 7.
    let status = child.wait().expect("SIGCHLD must leave the child reapable");
    assert_eq!(status.code(), Some(7));
    drv.signal_close(sig).expect("close the watch");
  });
  let after = query_disposition(SIGCHLD);
  assert_eq!(after.sa_sigaction, before.sa_sigaction);
  assert_eq!(after.sa_flags, before.sa_flags);
}

#![cfg(all(target_os = "windows", feature = "fs", feature = "watch"))]

//! A waker displaced by the watch or offload path drops after the borrow ends.
//!
//! `issue/018` settled the contract for every slot: a `RefCell` owner never
//! drops an external `Waker` while its borrow is live, because the destructor is
//! user code that may re-enter the same cell. `#083` applied it to the mock and
//! bare backends. These tests pin the Windows side: they park a probe waker in
//! each waker-owning path, drop the test's own handle so the parked clone is the
//! last reference, and then let the driver replace or abandon it. The probe
//! destructor reads the driver counters that borrow those same cells, so running
//! it under the borrow would panic with `BorrowMutError`.

use std::{
  cell::Cell,
  env,
  future::Future,
  mem,
  os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle},
  path::Path,
  pin::{Pin, pin},
  ptr::{self, NonNull},
  rc::Rc,
  task::{Context, Poll, RawWaker, RawWakerVTable, Waker},
  time::{Duration, Instant},
};

use hio_trait::{
  DriverCfg, FsDriver, IoDriver, MountWatchDriver, PathView, RawPollKind, WatchDriver,
};
use hio_win::WinDriver;
use windows_sys::Win32::System::Threading::{CreateEventW, SetEvent};

thread_local! {
  /// Driver the probe re-enters; installed only while a test drives it.
  static REENTER: Cell<Option<*const WinDriver>> = const { Cell::new(None) };
  /// Probe waker handles still alive.
  static LIVE_CNT: Cell<usize> = const { Cell::new(0) };
  /// Wakes observed so far.
  static WAKE_CNT: Cell<usize> = const { Cell::new(0) };
  /// Probe destructors run so far.
  static DROP_CNT: Cell<usize> = const { Cell::new(0) };
  /// Unregistrations the last probe destructor observed.
  static MOUNT_UNREG_AT_DROP: Cell<u64> = const { Cell::new(u64::MAX) };
}

/// Wall-clock bound of one asynchronous test step.
const TEST_TIMEOUT: Duration = Duration::from_secs(15);

/// One slice of a loop turn while waiting for a kernel report.
const POLL_SLICE: Duration = Duration::from_millis(20);

/// Reads the driver counters guarded by the cells a poll or a drop borrows.
fn reenter() {
  let Some(driver) = REENTER.get() else {
    return;
  };
  // SAFETY: each test installs the pointer of the driver it owns on its own
  // thread, clears it before that driver drops, and never moves a probe across
  // a thread boundary, so the pointer stays valid for every callback.
  let driver = unsafe { &*driver };
  let _ = driver.wait_packet_cnt();
  let _ = driver.fs_offload_pending_cnt();
  MOUNT_UNREG_AT_DROP.set(driver.mount_unregister_cnt());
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

/// Builds a waker whose wake and drop callbacks re-enter the driver.
///
/// A `Waker` payload must be `Send + Sync` while [`WinDriver`] is `!Send`, so the
/// probe keeps no driver handle: the vtable ignores its data pointer and the
/// `!Send` pointer only lives in the thread-local above.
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

/// Polls `future` once with `waker`.
fn poll_once<F: Future>(mut future: Pin<&mut F>, waker: &Waker) -> Poll<F::Output> {
  future.as_mut().poll(&mut Context::from_waker(waker))
}

/// Runs loop turns until `done` holds.
fn turn_until(driver: &WinDriver, done: impl Fn() -> bool) {
  let deadline = Instant::now() + TEST_TIMEOUT;
  while !done() {
    assert!(
      Instant::now() < deadline,
      "the loop never reached the expected state"
    );
    driver
      .submit_wait(Some(POLL_SLICE))
      .expect("drive the loop");
  }
}

/// Drives the already-pinned `future` on `driver` until it is ready.
fn drive<F: Future>(driver: &WinDriver, mut future: Pin<&mut F>) -> F::Output {
  let deadline = Instant::now() + TEST_TIMEOUT;
  loop {
    if let Poll::Ready(out) = poll_once(future.as_mut(), Waker::noop()) {
      return out;
    }
    let remain = deadline.saturating_duration_since(Instant::now());
    assert!(!remain.is_zero(), "an operation exceeded the test deadline");
    driver.submit_wait(Some(remain)).expect("drive the loop");
  }
}

/// Creates one private manual-reset event.
fn create_event() -> OwnedHandle {
  // SAFETY: a null attribute and name request a private manual-reset event.
  let raw = unsafe { CreateEventW(ptr::null(), 1, 0, ptr::null()) };
  assert!(!raw.is_null(), "create the wait event");
  // SAFETY: the event handle is fresh and adopted exactly once.
  unsafe { OwnedHandle::from_raw_handle(raw) }
}

/// Signals `event`.
fn signal(event: &OwnedHandle) {
  // SAFETY: the handle is a live manual-reset event; setting it only changes its
  // state.
  let ok = unsafe { SetEvent(event.as_raw_handle()) };
  assert_ne!(ok, 0, "signal the event");
}

/// Borrows a path as the byte view the driver contract takes.
fn vp(path: &Path) -> PathView<'_> {
  PathView::try_from(path).expect("test path is valid UTF-8")
}

#[test]
fn wait_packet_replacement_drops_outside_the_borrow() {
  let (driver, _wake) = WinDriver::new(&DriverCfg::new()).expect("create the Windows driver");
  let event = create_event();
  REENTER.set(Some(Rc::as_ptr(&driver)));
  {
    let mut future = pin!(driver.raw_fd_wait(event.as_raw_handle(), RawPollKind::Read));
    let probe = probe_waker();
    assert!(
      poll_once(future.as_mut(), &probe).is_pending(),
      "an unsignalled event must park the wait"
    );
    assert_eq!(LIVE_CNT.get(), 2, "the slot holds a clone of the probe");
    probe.wake_by_ref();
    assert_eq!(
      WAKE_CNT.get(),
      1,
      "waking the parked probe must re-enter the driver"
    );

    // The slot keeps the only remaining handle, so the second poll is what
    // destroys the probe while `wait_table` is mutably borrowed.
    drop(probe);
    assert_eq!(DROP_CNT.get(), 0, "the slot still owns the probe");
    assert!(
      poll_once(future.as_mut(), Waker::noop()).is_pending(),
      "a replacement waker must keep the wait parked"
    );
    assert_eq!(
      DROP_CNT.get(),
      1,
      "the displaced probe must drop exactly once, after the borrow"
    );

    // The replacement waker must really be the one the harvest wakes, otherwise
    // the replacement would silently lose the wake-up.
    let last = probe_waker();
    assert!(
      poll_once(future.as_mut(), &last).is_pending(),
      "the wait must stay parked for the harvest"
    );
    drop(last);
    signal(&event);
    turn_until(&driver, || WAKE_CNT.get() == 2);
    assert_eq!(
      DROP_CNT.get(),
      2,
      "the woken probe must drop exactly once as well"
    );
    assert!(
      matches!(
        poll_once(future.as_mut(), Waker::noop()),
        Poll::Ready(Ok(_))
      ),
      "the signalled wait must complete"
    );
  }
  REENTER.set(None);
  turn_until(&driver, || driver.wait_packet_cnt() == 0);
}

#[test]
fn wait_settlement_displaces_the_waker_outside_the_borrow() {
  let (driver, _wake) = WinDriver::new(&DriverCfg::new()).expect("create the Windows driver");
  let event = create_event();
  REENTER.set(Some(Rc::as_ptr(&driver)));
  let mut future = Box::pin(driver.raw_fd_wait(event.as_raw_handle(), RawPollKind::Read));
  let probe = probe_waker();
  assert!(
    poll_once(future.as_mut(), &probe).is_pending(),
    "an unsignalled event must park the wait"
  );
  drop(probe);
  assert_eq!(DROP_CNT.get(), 0, "the slot still owns the probe");
  // Signalling before the drop leaves the completion queued, so the settlement
  // either orphans the record or cancels the association; both branches hand the
  // parked waker back to `WaitPacketFuture::drop`.
  signal(&event);
  drop(future);
  assert_eq!(
    DROP_CNT.get(),
    1,
    "the settlement must release the parked probe exactly once"
  );
  REENTER.set(None);
  turn_until(&driver, || driver.wait_packet_cnt() == 0);
}

#[test]
fn offload_parked_waker_drops_outside_the_state_borrow() {
  let (driver, _wake) = WinDriver::new(&DriverCfg::new()).expect("create the Windows driver");
  let dir = env::temp_dir();
  REENTER.set(Some(Rc::as_ptr(&driver)));
  {
    let mut future = pin!(driver.fs_stat(vp(&dir)));
    let probe = probe_waker();
    assert!(
      poll_once(future.as_mut(), &probe).is_pending(),
      "the stat must wait for the offload worker"
    );
    assert_eq!(LIVE_CNT.get(), 2, "the slot holds a clone of the probe");
    probe.wake_by_ref();
    assert_eq!(
      WAKE_CNT.get(),
      1,
      "waking the parked probe must re-enter the driver"
    );

    // The slot keeps the only remaining handle, so the second poll is what
    // destroys the probe while the offload state is mutably borrowed.
    drop(probe);
    assert_eq!(DROP_CNT.get(), 0, "the slot still owns the probe");
    assert!(
      poll_once(future.as_mut(), Waker::noop()).is_pending(),
      "a replacement waker must keep the stat waiting"
    );
    assert_eq!(
      DROP_CNT.get(),
      1,
      "the displaced probe must drop exactly once, after the borrow"
    );

    assert!(
      drive(&driver, future.as_mut()).is_ok(),
      "the stat completes"
    );
  }
  REENTER.set(None);
  turn_until(&driver, || {
    driver.fs_offload_pending_cnt() == 0 && driver.fs_offload_orphan_cnt() == 0
  });
}

#[test]
fn offload_abandoned_waker_drops_outside_the_state_borrow() {
  let (driver, _wake) = WinDriver::new(&DriverCfg::new()).expect("create the Windows driver");
  let dir = env::temp_dir();
  REENTER.set(Some(Rc::as_ptr(&driver)));
  let mut future = Box::pin(driver.fs_stat(vp(&dir)));
  let probe = probe_waker();
  assert!(
    poll_once(future.as_mut(), &probe).is_pending(),
    "the stat must wait for the offload worker"
  );
  drop(probe);
  assert_eq!(DROP_CNT.get(), 0, "the slot still owns the probe");
  // The payload travels with the orphan slot, so the cancellation displaces the
  // parked probe instead of leaving it for a reader that no longer exists.
  drop(future);
  assert_eq!(
    DROP_CNT.get(),
    1,
    "the abandoned probe must drop exactly once, after the borrow"
  );
  REENTER.set(None);
  turn_until(&driver, || {
    driver.fs_offload_pending_cnt() == 0 && driver.fs_offload_orphan_cnt() == 0
  });
}

/// Closing the last watch unregisters the volume notification before a parked
/// user waker drops, so its destructor can never close the completion port
/// under `CM_Unregister_Notification`.
#[test]
fn mount_close_unregisters_before_the_parked_waker_drops() {
  let (driver, _wake) = WinDriver::new(&DriverCfg::new()).expect("create the Windows driver");
  REENTER.set(Some(Rc::as_ptr(&driver)));
  MOUNT_UNREG_AT_DROP.set(u64::MAX);
  let watch = driver.mount_watch_open().expect("open the mount watch");
  let mut out = Vec::new();
  {
    // Drain the initial snapshot first: a fresh slot is dirty, so the first read
    // queries the volumes instead of parking on the notification.
    let mut first = pin!(driver.mount_watch_next(&watch, &mut out));
    let _ = drive(&driver, first.as_mut());
  }
  out.clear();
  {
    let mut future = Box::pin(driver.mount_watch_next(&watch, &mut out));
    let probe = probe_waker();
    assert!(
      poll_once(future.as_mut(), &probe).is_pending(),
      "an unchanged mount table parks the read"
    );
    // Leak the future so its guard leaves the probe parked in the slot, which
    // is what a task destroyed outside its poll leaves behind for the close to
    // drain.
    mem::forget(future);
    drop(probe);
    assert_eq!(LIVE_CNT.get(), 1, "the slot keeps the parked probe alive");
  }

  driver
    .mount_watch_close(watch)
    .expect("close the parked watch");
  assert_eq!(DROP_CNT.get(), 1, "the close drains the parked probe");
  assert_eq!(
    MOUNT_UNREG_AT_DROP.get(),
    1,
    "the registration must be gone before the parked waker drops"
  );
  REENTER.set(None);
}

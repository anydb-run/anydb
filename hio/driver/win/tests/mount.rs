#![cfg(all(target_os = "windows", feature = "watch"))]

//! Integration tests for [`MountWatchDriver`] on Windows.
//!
//! The suite pins the live mount table snapshot and the reference-counted
//! volume-interface registration: no test spawns a watcher thread, because the
//! configuration-manager callback only posts a completion record into the same
//! loop that a production future would drive. The diff of two snapshots is
//! pinned directly as well, because it decides what `mount_watch_next` reports.

use std::{
  future::Future,
  pin::pin,
  rc::Rc,
  sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
  },
  task::{Context, Poll, Wake, Waker},
  time::{Duration, Instant},
};

use hio_trait::{
  DriverCfg, ErrorKind, IoDriver, MountEvent, MountEventKind, MountWatchDriver, PathOwned,
  VolumeInfo, diff_mount_li,
};
use hio_win::WinDriver;

/// Wall-clock bound of one asynchronous test step.
const TEST_TIMEOUT: Duration = Duration::from_secs(15);

/// Creates one driver whose completion port only this test harvests.
fn new_driver() -> Rc<WinDriver> {
  WinDriver::new(&DriverCfg::new())
    .expect("create the Windows driver")
    .0
}

/// Drives `future` on this core until it is ready.
fn block_on<F: Future>(driver: &WinDriver, future: F) -> F::Output {
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let mut future = pin!(future);
  let deadline = Instant::now() + TEST_TIMEOUT;
  loop {
    if let Poll::Ready(out) = future.as_mut().poll(&mut cx) {
      return out;
    }
    let remain = deadline.saturating_duration_since(Instant::now());
    assert!(!remain.is_zero(), "an operation exceeded the test deadline");
    driver.submit_wait(Some(remain)).expect("drive the loop");
  }
}

/// Builds one snapshot entry with the attributes the diff compares.
fn mount_event(kind: MountEventKind, mount_point: &str, fs_type: &str) -> MountEvent {
  MountEvent {
    kind,
    mount_point: PathOwned::from(mount_point),
    fs_type: String::from(fs_type),
    vol_info: VolumeInfo {
      block_size: 4096,
      ..VolumeInfo::default()
    },
  }
}

/// Collects the kinds reported for `mount_point`.
fn kind_of(event_li: &[MountEvent], mount_point: &str) -> Option<MountEventKind> {
  event_li
    .iter()
    .find(|event| event.mount_point.as_bytes() == mount_point.as_bytes())
    .map(|event| event.kind)
}

/// Wakes a parked future and counts the calls.
struct CountWake(Arc<AtomicUsize>);

impl Wake for CountWake {
  fn wake(self: Arc<Self>) {
    self.0.fetch_add(1, Ordering::Relaxed);
  }
}

/// Builds one counting waker.
fn count_waker(cnt: &Arc<AtomicUsize>) -> Waker {
  Waker::from(Arc::new(CountWake(Arc::clone(cnt))))
}

#[test]
fn mount_list_reports_a_mounted_drive() {
  let driver = new_driver();
  let event_li = block_on(&driver, driver.mount_list()).expect("snapshot the mount table");
  assert!(
    !event_li.is_empty(),
    "a Windows host always exposes at least one mounted drive"
  );
  for event in &event_li {
    assert_eq!(
      event.kind,
      MountEventKind::Mounted,
      "a snapshot entry is a mount: {event:?}"
    );
    assert!(
      !event.mount_point.is_empty(),
      "a mount point is never empty: {event:?}"
    );
    assert_eq!(
      event.mount_point.as_bytes().last(),
      Some(&b'\\'),
      "a drive root ends with a separator: {event:?}"
    );
    assert!(
      event.vol_info.block_size > 0,
      "a volume reports its transfer block size: {event:?}"
    );
  }
  let mut point_li: Vec<&[u8]> = event_li
    .iter()
    .map(|event| event.mount_point.as_bytes())
    .collect();
  point_li.sort_unstable();
  point_li.dedup();
  assert_eq!(
    point_li.len(),
    event_li.len(),
    "every drive appears exactly once"
  );
}

#[test]
fn mount_watch_refcount_open_close_and_drop() {
  let driver = new_driver();
  assert!(
    !driver.mount_notify_active(),
    "a fresh loop registers no volume notification"
  );

  let watch_a = driver
    .mount_watch_open()
    .expect("open the first mount watch");
  assert!(
    driver.mount_notify_active(),
    "the first watch registers the volume notification"
  );

  let watch_b = driver
    .mount_watch_open()
    .expect("open the second mount watch");

  driver
    .mount_watch_close(watch_a)
    .expect("close the first mount watch");
  assert!(
    driver.mount_notify_active(),
    "the registration lives while a watch remains"
  );

  // Dropping a watch must release its reference exactly like an explicit close.
  drop(watch_b);
  assert!(
    !driver.mount_notify_active(),
    "the last reference unregisters the volume notification"
  );

  // A fresh watch proves the 0 -> 1 transition registers again.
  let watch_c = driver
    .mount_watch_open()
    .expect("reopen after the registration closed");
  assert!(driver.mount_notify_active());
  driver
    .mount_watch_close(watch_c)
    .expect("close the reopened watch");
  assert!(!driver.mount_notify_active());
}

#[test]
fn mount_watch_close_is_idempotent_and_snapshot_survives() {
  let driver = new_driver();
  let watch = driver.mount_watch_open().expect("open the mount watch");
  driver
    .mount_watch_close(watch)
    .expect("close the mount watch once");
  assert!(!driver.mount_notify_active());

  // Closing the last watch must leave the driver fully usable for a scan.
  let event_li = block_on(&driver, driver.mount_list()).expect("snapshot after closing the watch");
  assert!(
    !event_li.is_empty(),
    "the mount table stays readable after the watch closes"
  );

  // A watch dropped without an explicit close also releases the registration.
  let watch = driver.mount_watch_open().expect("reopen the mount watch");
  assert!(driver.mount_notify_active());
  drop(watch);
  assert!(!driver.mount_notify_active());
}

#[test]
fn mount_watch_close_releases_parked_wait() {
  let driver = new_driver();
  let watch = driver.mount_watch_open().expect("open the mount watch");

  // The first read consumes the initial dirty slot and returns the full
  // snapshot, so the very next read has nothing to diff and parks.
  let mut out = Vec::new();
  let added = block_on(&driver, driver.mount_watch_next(&watch, &mut out))
    .expect("the initial snapshot read");
  assert_eq!(added, out.len(), "the first read reports the snapshot");

  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let mut parked_out = Vec::new();
  {
    let mut future = pin!(driver.mount_watch_next(&watch, &mut parked_out));
    assert!(
      future.as_mut().poll(&mut cx).is_pending(),
      "an unchanged mount table parks the watch"
    );
    // Dropping the parked read cancels the wait and clears its waker.
  }

  // Closing the parked watch must release both the slot and the registration.
  driver
    .mount_watch_close(watch)
    .expect("close the parked mount watch");
  assert!(
    !driver.mount_notify_active(),
    "closing the last parked watch unregisters the volume notification"
  );
}

/// Opens a watch and consumes its initial snapshot, so the next reads park.
fn parked_watch(driver: &Rc<WinDriver>) -> hio_win::WinMountWatch {
  let watch = driver.mount_watch_open().expect("open the mount watch");
  let mut out = Vec::new();
  let added =
    block_on(driver, driver.mount_watch_next(&watch, &mut out)).expect("the initial snapshot read");
  assert_eq!(added, out.len(), "the first read reports the snapshot");
  watch
}

/// Cancelling the first of two concurrent reads leaves the second wakeable.
#[test]
fn cancelled_first_wait_keeps_the_second() {
  let driver = new_driver();
  let watch = parked_watch(&driver);
  let (first_cnt, second_cnt) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
  let first_waker = count_waker(&first_cnt);
  let second_waker = count_waker(&second_cnt);
  let mut first_cx = Context::from_waker(&first_waker);
  let mut second_cx = Context::from_waker(&second_waker);
  {
    let mut first_out = Vec::new();
    let mut second_out = Vec::new();
    let mut first = Box::pin(driver.mount_watch_next(&watch, &mut first_out));
    let mut second = pin!(driver.mount_watch_next(&watch, &mut second_out));
    assert!(first.as_mut().poll(&mut first_cx).is_pending());
    assert!(second.as_mut().poll(&mut second_cx).is_pending());
    // Dropping the first read must remove only its own registration.
    drop(first);

    driver.mount_notify_test();
    assert_eq!(first_cnt.load(Ordering::Relaxed), 0);
    assert_eq!(
      second_cnt.load(Ordering::Relaxed),
      1,
      "the surviving read is woken"
    );
  }
  driver
    .mount_watch_close(watch)
    .expect("close the mount watch");
  assert!(!driver.mount_notify_active());
}

/// Cancelling the second of two concurrent reads leaves the first wakeable.
#[test]
fn cancelled_second_wait_keeps_the_first() {
  let driver = new_driver();
  let watch = parked_watch(&driver);
  let (first_cnt, second_cnt) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
  let first_waker = count_waker(&first_cnt);
  let mut first_cx = Context::from_waker(&first_waker);
  {
    let mut first_out = Vec::new();
    let mut first = pin!(driver.mount_watch_next(&watch, &mut first_out));
    assert!(first.as_mut().poll(&mut first_cx).is_pending());
    {
      let second_waker = count_waker(&second_cnt);
      let mut second_cx = Context::from_waker(&second_waker);
      let mut second_out = Vec::new();
      let mut second = pin!(driver.mount_watch_next(&watch, &mut second_out));
      assert!(second.as_mut().poll(&mut second_cx).is_pending());
      // The scope end cancels the second read, exactly like a dropped task.
    }

    driver.mount_notify_test();
    assert_eq!(
      first_cnt.load(Ordering::Relaxed),
      1,
      "the surviving read is woken"
    );
    assert_eq!(second_cnt.load(Ordering::Relaxed), 0);
    // The wake only starts a diff; the unchanged table parks the read again.
    assert!(first.as_mut().poll(&mut first_cx).is_pending());
  }
  driver
    .mount_watch_close(watch)
    .expect("close the mount watch");
  assert!(!driver.mount_notify_active());
}

#[test]
fn diff_reports_mount_unmount_and_remount() {
  let prev_li = vec![
    mount_event(MountEventKind::Mounted, "C:\\", "NTFS"),
    mount_event(MountEventKind::Mounted, "D:\\", "FAT32"),
  ];
  let cur_li = vec![
    mount_event(MountEventKind::Mounted, "C:\\", "NTFS"),
    mount_event(MountEventKind::Mounted, "E:\\", "exFAT"),
  ];
  let mut out_li = Vec::new();
  diff_mount_li(&prev_li, &cur_li, &mut out_li);
  assert_eq!(
    out_li.len(),
    2,
    "only the changed drives are reported: {out_li:?}"
  );
  assert_eq!(
    kind_of(&out_li, "D:\\"),
    Some(MountEventKind::Unmounted),
    "a vanished drive is unmounted"
  );
  assert_eq!(
    kind_of(&out_li, "E:\\"),
    Some(MountEventKind::Mounted),
    "a new drive is mounted"
  );

  let remount_li = vec![
    mount_event(MountEventKind::Mounted, "C:\\", "ReFS"),
    mount_event(MountEventKind::Mounted, "E:\\", "exFAT"),
  ];
  let mut out_li = Vec::new();
  diff_mount_li(&cur_li, &remount_li, &mut out_li);
  assert_eq!(
    out_li.len(),
    1,
    "an unchanged drive reports nothing: {out_li:?}"
  );
  assert_eq!(
    kind_of(&out_li, "C:\\"),
    Some(MountEventKind::Remounted),
    "a filesystem change of a surviving drive is a remount"
  );

  // Free and total capacity move on every write. Changing only those two
  // counters must produce no event at all, in particular no `Remounted`.
  let space_li = vec![
    MountEvent {
      vol_info: VolumeInfo {
        block_size: 4096,
        total_byte: 1 << 40,
        avail_byte: 1 << 39,
        ..VolumeInfo::default()
      },
      ..mount_event(MountEventKind::Mounted, "C:\\", "ReFS")
    },
    MountEvent {
      vol_info: VolumeInfo {
        block_size: 4096,
        total_byte: 1 << 41,
        avail_byte: 1 << 38,
        ..VolumeInfo::default()
      },
      ..mount_event(MountEventKind::Mounted, "E:\\", "exFAT")
    },
  ];
  let mut out_li = Vec::new();
  diff_mount_li(&remount_li, &space_li, &mut out_li);
  assert!(
    out_li.is_empty(),
    "capacity movement alone is not a remount: {out_li:?}"
  );
}

/// Cancelling an offload snapshot restores pending state, wakes any concurrent
/// waiter, and turns a collapsed mid-offload notification into an overflow.
#[test]
fn cancelled_offload_restores_dirty_and_wakes_concurrent_waiter() {
  let driver = new_driver();
  let watch = driver.mount_watch_open().expect("open the mount watch");

  let second_cnt = Arc::new(AtomicUsize::new(0));
  let second_waker = count_waker(&second_cnt);
  let mut second_cx = Context::from_waker(&second_waker);
  let mut second_out = Vec::new();
  let added = {
    let mut second = pin!(driver.mount_watch_next(&watch, &mut second_out));

    {
      let noop = Waker::noop();
      let mut first_cx = Context::from_waker(noop);
      let mut first_out = Vec::new();
      let mut first = pin!(driver.mount_watch_next(&watch, &mut first_out));
      assert!(
        first.as_mut().poll(&mut first_cx).is_pending(),
        "initial snapshot parks on the offload worker"
      );
      assert!(
        second.as_mut().poll(&mut second_cx).is_pending(),
        "concurrent waiter parks while the slot is being snapshotted"
      );
      // Dropping `first` while awaiting offload must restore dirty and wake `second`.
    }
    assert_eq!(
      second_cnt.load(Ordering::Relaxed),
      1,
      "cancelling the offload future wakes the parked concurrent waiter"
    );

    // `second` must now observe the restored initial dirty flag and yield the
    // full mounted drive snapshot without waiting for a new device event.
    let deadline = Instant::now() + TEST_TIMEOUT;
    loop {
      if let Poll::Ready(res) = second.as_mut().poll(&mut second_cx) {
        break res.expect("second waiter completes with initial snapshot");
      }
      let remain = deadline.saturating_duration_since(Instant::now());
      assert!(!remain.is_zero(), "second waiter exceeded the deadline");
      driver.submit_wait(Some(remain)).expect("drive the loop");
    }
  };
  assert!(added > 0 && added == second_out.len());
  assert!(
    second_out
      .iter()
      .all(|event| event.kind == MountEventKind::Mounted),
    "restored initial poll delivers Mounted events: {second_out:?}"
  );

  // A notification consumed before offload, followed by a second notification
  // during offload and cancellation, must report Overflow on the next poll.
  driver.mount_notify_test();
  {
    let noop = Waker::noop();
    let mut third_cx = Context::from_waker(noop);
    let mut third_out = Vec::new();
    let mut third = pin!(driver.mount_watch_next(&watch, &mut third_out));
    assert!(
      third.as_mut().poll(&mut third_cx).is_pending(),
      "notification snapshot parks on the offload worker"
    );
    driver.mount_notify_test();
  }
  let mut overflow_out = Vec::new();
  let added = block_on(&driver, driver.mount_watch_next(&watch, &mut overflow_out))
    .expect("read after collapsed mid-offload notification");
  assert!(added >= 1);
  assert_eq!(
    overflow_out.first().map(|event| event.kind),
    Some(MountEventKind::Overflow),
    "collapsed mid-offload notification reports Overflow: {overflow_out:?}"
  );

  driver
    .mount_watch_close(watch)
    .expect("close the mount watch");
  assert!(!driver.mount_notify_active());
}

/// Cancelling two consecutive offload snapshots across two notifications without
/// any committed snapshot must fold into an `Overflow` event.
#[test]
fn cancelled_double_offload_reports_overflow() {
  let driver = new_driver();
  let watch = parked_watch(&driver);

  driver.mount_notify_test();
  {
    let noop = Waker::noop();
    let mut first_cx = Context::from_waker(noop);
    let mut first_out = Vec::new();
    let mut first = pin!(driver.mount_watch_next(&watch, &mut first_out));
    assert!(
      first.as_mut().poll(&mut first_cx).is_pending(),
      "first notification snapshot parks on the offload worker"
    );
  }

  {
    let noop = Waker::noop();
    let mut second_cx = Context::from_waker(noop);
    let mut second_out = Vec::new();
    let mut second = pin!(driver.mount_watch_next(&watch, &mut second_out));
    assert!(
      second.as_mut().poll(&mut second_cx).is_pending(),
      "retaken notification snapshot parks on the offload worker"
    );
    driver.mount_notify_test();
  }

  let mut overflow_out = Vec::new();
  let added = block_on(&driver, driver.mount_watch_next(&watch, &mut overflow_out))
    .expect("read after double-cancelled offload");
  assert!(added >= 1);
  assert_eq!(
    overflow_out.first().map(|event| event.kind),
    Some(MountEventKind::Overflow),
    "double-cancelled offloads across two notifications report Overflow: {overflow_out:?}"
  );

  driver
    .mount_watch_close(watch)
    .expect("close the mount watch");
  assert!(!driver.mount_notify_active());
}

/// Closing a mount watch through another driver is rejected with InvalidInput,
/// and the consumed handle still tears down on its owning driver.
#[test]
fn foreign_mount_watch_close_is_rejected() {
  let owner = new_driver();
  let other = new_driver();
  let watch = owner.mount_watch_open().expect("open mount watch");
  let err = other
    .mount_watch_close(watch)
    .expect_err("a foreign close must be rejected");
  assert_eq!(
    err.kind(),
    ErrorKind::InvalidInput,
    "a foreign close reports InvalidInput"
  );
  assert!(!owner.mount_notify_active());
}

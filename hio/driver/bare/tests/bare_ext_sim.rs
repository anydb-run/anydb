//! Host simulation of the bare-metal domain hooks.
//!
//! Every hook is a plain static that records its calls with atomics, so the
//! tests exercise the real driver paths without a board, a kernel or a reactor.
//! A process-wide mutex serializes the tests because the hooks are shared.

#![cfg(all(
  feature = "fs",
  feature = "watch",
  feature = "shm",
  feature = "proc",
  feature = "tty",
  feature = "signal"
))]
#![expect(
  clippy::disallowed_methods,
  reason = "the host simulation runs a device hook on a real thread"
)]
#![expect(
  clippy::disallowed_types,
  reason = "host simulator test harness protects shared ring/hook state with Mutex"
)]
use core::{
  future::Future,
  mem::ManuallyDrop,
  pin::{Pin, pin},
};
use std::{
  alloc::{Layout, alloc_zeroed, dealloc},
  cell::UnsafeCell,
  ptr::NonNull,
  rc::Rc,
  sync::{
    Arc, Mutex, MutexGuard,
    atomic::{AtomicBool, AtomicU8, AtomicU16, AtomicU32, AtomicU64, AtomicUsize, Ordering},
  },
  task::{Context, Poll, Wake, Waker},
  thread,
  time::{Duration, Instant},
};

use hio_bare::{
  BARE_SHM_ALIGN, BARE_SHM_ALIGN_MAX, BARE_TTY_EVENT_MAX, BareBlkVolumeHook, BareConsoleHook,
  BareDoneItem, BareDriver, BarePlatHook, BareProcHook, BareShmHook, BareShmPage, BareSignalHook,
  BareSubmitItem, BareTtyEvent, BareTtyEventKind, op,
};
use hio_trait::{
  BulkDirEntry, CoreId, DirEventKind, DriverCfg, ErrorKind, FsBulkDirDriver, IoDriver, IoError,
  IoResult, MountEvent, MountEventKind, MountWatchDriver, PathOwned, PathView, ProcExitStatus,
  ProcSignal, ProcSpawnDriver, RemoteWake, ShmDriver, ShmRegion, SignalDriver, SignalKind,
  SignalSet, SpawnOpt, SpawnedProc, StdioMode, TtyDriver, TtyInfo, VolumeInfo, WatchDriver,
  WatchFilter,
};

/// Serializes every test because the hooks are process-wide statics.
static TEST_LOCK: Mutex<()> = Mutex::new(());

fn test_lock() -> MutexGuard<'static, ()> {
  TEST_LOCK
    .lock()
    .unwrap_or_else(|poison| poison.into_inner())
}

/// Network completions posted by the simulated board.
static NET_DONE: Mutex<Vec<BareDoneItem>> = Mutex::new(Vec::new());

/// Boards the driver without owning any hardware.
struct TestPlat;

impl BarePlatHook for TestPlat {
  fn now_ns(&self) -> u64 {
    0
  }

  fn long_sleep_wfi(&self, _core: CoreId, _until_ns: Option<u64>) {}

  fn ipi_wake(&self, _core: CoreId) {}

  fn reap_blk_done_li(&self, _out_li: &mut [BareDoneItem]) -> usize {
    0
  }

  fn reap_net_done_li(&self, out_li: &mut [BareDoneItem]) -> usize {
    let mut queue = NET_DONE.lock().unwrap_or_else(|poison| poison.into_inner());
    let n = queue.len().min(out_li.len());
    for (dst, item) in out_li.iter_mut().zip(queue.drain(..n)) {
      *dst = item;
    }
    n
  }
}

fn driver_new() -> Rc<BareDriver> {
  BareDriver::new(&DriverCfg::new(), TestPlat)
    .expect("driver")
    .0
}

fn poll_fut<F: Future>(fut: Pin<&mut F>, waker: &Waker) -> Poll<F::Output> {
  let mut cx = Context::from_waker(waker);
  fut.poll(&mut cx)
}

/// Polls a future that is deliberately never dropped.
///
/// The close tests keep a wait's registration alive while they consume the
/// handle it waits on, so the future is held in a [`ManuallyDrop`] and polled in
/// place; it never moves and its destructor never touches the closed handle.
fn poll_parked<F: Future>(fut: &mut ManuallyDrop<F>, waker: &Waker) -> Poll<F::Output> {
  // SAFETY: `fut` stays at this address and is never moved out of its
  // `ManuallyDrop`, so the pinned reference remains valid for the poll.
  let mut pinned = unsafe { Pin::new_unchecked(&mut **fut) };
  poll_fut(pinned.as_mut(), waker)
}

fn ready_fut<F: Future>(fut: F) -> F::Output {
  let mut fut = pin!(fut);
  match poll_fut(fut.as_mut(), Waker::noop()) {
    Poll::Ready(out) => out,
    Poll::Pending => panic!("future did not complete"),
  }
}

/// Waker that counts how many times the driver raised it.
struct WakeCnt(AtomicUsize);

impl Wake for WakeCnt {
  fn wake(self: Arc<Self>) {
    self.0.fetch_add(1, Ordering::SeqCst);
  }

  fn wake_by_ref(self: &Arc<Self>) {
    self.0.fetch_add(1, Ordering::SeqCst);
  }
}

fn counting_waker() -> (Arc<WakeCnt>, Waker) {
  let cnt = Arc::new(WakeCnt(AtomicUsize::new(0)));
  let waker = Waker::from(Arc::clone(&cnt));
  (cnt, waker)
}

// ---------------------------------------------------------------------------
// Bulk directory and volume hook
// ---------------------------------------------------------------------------

struct TestBlkVol;

static BLK_VOL: TestBlkVol = TestBlkVol;

impl BareBlkVolumeHook for TestBlkVol {
  fn read_dir_bulk(&self, path: &[u8], out_li: &mut Vec<BulkDirEntry>) -> IoResult<()> {
    assert_eq!(path, b"/root".as_slice());
    out_li.push(BulkDirEntry {
      name: PathOwned::new(b"alpha.txt".to_vec()),
      size: 12,
      mtime_ns: 3,
      birthtime_ns: Some(2),
      ino: 7,
      mode: 0o100644,
      is_file: true,
      is_dir: false,
      is_symlink: false,
    });
    out_li.push(BulkDirEntry {
      name: PathOwned::new(b"sub".to_vec()),
      size: 0,
      mtime_ns: 4,
      birthtime_ns: None,
      ino: 8,
      mode: 0o040755,
      is_file: false,
      is_dir: true,
      is_symlink: false,
    });
    Ok(())
  }

  fn volume_info(&self, path: &[u8]) -> IoResult<VolumeInfo> {
    assert_eq!(path, b"/root".as_slice());
    Ok(VolumeInfo {
      case_insensitive: true,
      block_size: 4096,
      total_byte: 1 << 30,
      avail_byte: 1 << 29,
    })
  }

  fn mount_list(&self, out_li: &mut Vec<MountEvent>) -> IoResult<()> {
    out_li.push(mount_event(MountEventKind::Mounted, b"/", "barefs"));
    out_li.push(mount_event(MountEventKind::Mounted, b"/boot", "fat32"));
    Ok(())
  }
}

fn mount_event(kind: MountEventKind, point: &[u8], fs_type: &str) -> MountEvent {
  MountEvent {
    kind,
    mount_point: PathOwned::new(point.to_vec()),
    fs_type: fs_type.into(),
    vol_info: VolumeInfo {
      case_insensitive: false,
      block_size: 4096,
      total_byte: 1 << 20,
      avail_byte: 1 << 19,
    },
  }
}

#[test]
fn fs_bulk_reads_directory_and_volume() {
  let _guard = test_lock();
  let driver = driver_new();
  driver.set_blk_volume_hook(&BLK_VOL);

  let entry_li =
    ready_fut(driver.fs_read_dir_bulk(PathView::new(b"/root"))).expect("bulk directory");
  assert_eq!(entry_li.len(), 2);
  assert_eq!(entry_li[0].name.as_bytes(), b"alpha.txt");
  assert!(entry_li[0].is_file);
  assert_eq!(entry_li[1].name.as_bytes(), b"sub");
  assert!(entry_li[1].is_dir);

  let vol = ready_fut(driver.fs_volume_info(PathView::new(b"/root"))).expect("volume info");
  assert!(vol.case_insensitive);
  assert_eq!(vol.block_size, 4096);
  assert_eq!(vol.total_byte, 1 << 30);
}

#[test]
fn fs_bulk_without_hook_is_unsupported() {
  let _guard = test_lock();
  let driver = driver_new();
  let err = ready_fut(driver.fs_read_dir_bulk(PathView::new(b"/root"))).expect_err("no hook");
  assert_eq!(err.kind(), ErrorKind::Unsupported);
  let err = ready_fut(driver.fs_volume_info(PathView::new(b"/"))).expect_err("no hook");
  assert_eq!(err.kind(), ErrorKind::Unsupported);
  assert!(!driver.cap().shm);
}

// ---------------------------------------------------------------------------
// Mount watch
// ---------------------------------------------------------------------------

#[test]
fn mount_watch_snapshot_hotplug_and_close() {
  let _guard = test_lock();
  let driver = driver_new();
  driver.set_blk_volume_hook(&BLK_VOL);

  let watch = driver.mount_watch_open().expect("watch open");
  let snap = ready_fut(driver.mount_list()).expect("snapshot");
  assert_eq!(snap.len(), 2);
  assert_eq!(snap[1].mount_point.as_bytes(), b"/boot");
  assert_eq!(snap[1].fs_type, "fat32");

  let mut out_li = Vec::new();
  {
    let mut fut = pin!(driver.mount_watch_next(&watch, &mut out_li));
    assert!(poll_fut(fut.as_mut(), Waker::noop()).is_pending());
    driver.inject_mount_event(mount_event(MountEventKind::Mounted, b"/usb", "exfat"));
    match poll_fut(fut.as_mut(), Waker::noop()) {
      Poll::Ready(Ok(n)) => assert_eq!(n, 1),
      _ => panic!("hotplug event did not arrive"),
    }
  }
  assert_eq!(out_li.len(), 1);
  assert_eq!(out_li[0].kind, MountEventKind::Mounted);
  assert_eq!(out_li[0].mount_point.as_bytes(), b"/usb");

  let snap = ready_fut(driver.mount_list()).expect("snapshot after mount");
  assert_eq!(snap.len(), 3);

  out_li.clear();
  {
    let mut fut = pin!(driver.mount_watch_next(&watch, &mut out_li));
    assert!(poll_fut(fut.as_mut(), Waker::noop()).is_pending());
    driver.inject_mount_event(mount_event(MountEventKind::Unmounted, b"/usb", "exfat"));
    match poll_fut(fut.as_mut(), Waker::noop()) {
      Poll::Ready(Ok(n)) => assert_eq!(n, 1),
      _ => panic!("unmount event did not arrive"),
    }
  }
  let snap = ready_fut(driver.mount_list()).expect("snapshot after unmount");
  assert_eq!(snap.len(), 2);
  assert!(
    snap
      .iter()
      .all(|cur| cur.mount_point.as_bytes() != b"/usb".as_slice())
  );

  driver.mount_watch_close(watch).expect("watch close");
}

#[test]
fn mount_watch_overflow_collapses_to_one_record() {
  let _guard = test_lock();
  let driver = driver_new();
  driver.set_blk_volume_hook(&BLK_VOL);
  let watch = driver.mount_watch_open().expect("watch open");

  let mut out_li = Vec::new();
  {
    let mut fut = pin!(driver.mount_watch_next(&watch, &mut out_li));
    assert!(poll_fut(fut.as_mut(), Waker::noop()).is_pending());
    // One more than the per-watch bound collapses the queue.
    for idx in 0..9u32 {
      let point = format!("/vol{idx}");
      driver.inject_mount_event(mount_event(
        MountEventKind::Mounted,
        point.as_bytes(),
        "exfat",
      ));
    }
    // Events that arrive before the watch drains the overflow record must be
    // coalesced into it instead of growing the queue again.
    for idx in 9..11u32 {
      let point = format!("/vol{idx}");
      driver.inject_mount_event(mount_event(
        MountEventKind::Mounted,
        point.as_bytes(),
        "exfat",
      ));
    }
    match poll_fut(fut.as_mut(), Waker::noop()) {
      Poll::Ready(Ok(n)) => assert_eq!(n, 1),
      _ => panic!("overflow event did not arrive"),
    }
  }
  assert_eq!(out_li.len(), 1);
  assert_eq!(out_li[0].kind, MountEventKind::Overflow);

  // The snapshot still tracks every coalesced event and stays the authoritative
  // view after the overflow record is drained.
  let snap = ready_fut(driver.mount_list()).expect("snapshot after overflow");
  assert!(
    snap
      .iter()
      .any(|cur| cur.mount_point.as_bytes() == b"/vol9".as_slice())
  );
  assert!(
    snap
      .iter()
      .any(|cur| cur.mount_point.as_bytes() == b"/vol10".as_slice())
  );
  driver.mount_watch_close(watch).expect("watch close");
}

#[test]
fn mount_watch_drop_releases_slot() {
  let _guard = test_lock();
  let driver = driver_new();
  driver.set_blk_volume_hook(&BLK_VOL);
  {
    let _watch = driver.mount_watch_open().expect("watch open");
    assert_eq!(driver.mount_watch_cnt(), 1);
  }
  assert_eq!(driver.mount_watch_cnt(), 0);
}

#[test]
fn mount_watch_foreign_close_releases_owner_slot() {
  let _guard = test_lock();
  let driver_a = driver_new();
  driver_a.set_blk_volume_hook(&BLK_VOL);
  let watch = driver_a.mount_watch_open().expect("watch open");
  assert_eq!(driver_a.mount_watch_cnt(), 1);

  let driver_b = driver_new();
  driver_b.set_blk_volume_hook(&BLK_VOL);
  let err = driver_b
    .mount_watch_close(watch)
    .expect_err("foreign close");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);
  // The rejected handle still owns the slot of its creating driver, so its
  // destructor must release it there.
  assert_eq!(driver_a.mount_watch_cnt(), 0);
}

#[test]
fn mount_watch_rejects_foreign_handle() {
  let _guard = test_lock();
  let driver_a = driver_new();
  driver_a.set_blk_volume_hook(&BLK_VOL);
  let watch = driver_a.mount_watch_open().expect("watch open");

  let driver_b = driver_new();
  driver_b.set_blk_volume_hook(&BLK_VOL);
  let mut out_li = Vec::new();
  let err = ready_fut(driver_b.mount_watch_next(&watch, &mut out_li)).expect_err("foreign");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);
  let err = driver_b
    .mount_watch_close(watch)
    .expect_err("foreign close");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);
}

#[test]
fn mount_watch_cancelled_peer_keeps_the_survivor_woken() {
  let _guard = test_lock();
  // Independent wakers and one shared waker, cancelling either the first
  // (inline) or the second (slab) registration.
  for shared in [false, true] {
    for cancel_first in [false, true] {
      let driver = driver_new();
      driver.set_blk_volume_hook(&BLK_VOL);
      let watch = driver.mount_watch_open().expect("watch open");
      let (cnt_a, waker_a) = counting_waker();
      let (cnt_b, waker_b) = counting_waker();
      let waker_b = if shared { waker_a.clone() } else { waker_b };
      let mut out_a = Vec::new();
      let mut out_b = Vec::new();
      let mut fut_a = Box::pin(driver.mount_watch_next(&watch, &mut out_a));
      let mut fut_b = Box::pin(driver.mount_watch_next(&watch, &mut out_b));
      assert!(poll_fut(fut_a.as_mut(), &waker_a).is_pending());
      assert!(poll_fut(fut_b.as_mut(), &waker_b).is_pending());

      let mut survivor;
      let survivor_waker;
      let survivor_cnt;
      if cancel_first {
        drop(fut_a);
        survivor = fut_b;
        survivor_waker = &waker_b;
        survivor_cnt = if shared { &cnt_a } else { &cnt_b };
      } else {
        drop(fut_b);
        survivor = fut_a;
        survivor_waker = &waker_a;
        survivor_cnt = &cnt_a;
      }
      driver.inject_mount_event(mount_event(MountEventKind::Mounted, b"/m", "exfat"));
      assert_eq!(
        survivor_cnt.0.load(Ordering::SeqCst),
        1,
        "only the surviving mount wait is woken"
      );
      match poll_fut(survivor.as_mut(), survivor_waker) {
        Poll::Ready(Ok(n)) => assert_eq!(n, 1),
        _ => panic!("the surviving mount wait must consume the event"),
      }
      drop(survivor);
      let out_li = if cancel_first { &out_b } else { &out_a };
      assert_eq!(out_li.len(), 1);
      assert_eq!(out_li[0].mount_point.as_bytes(), b"/m");
      driver.mount_watch_close(watch).expect("watch close");
    }
  }
}

#[test]
fn mount_watch_close_wakes_every_parked_wait() {
  let _guard = test_lock();
  let driver = driver_new();
  driver.set_blk_volume_hook(&BLK_VOL);
  let watch = driver.mount_watch_open().expect("watch open");
  let (cnt_a, waker_a) = counting_waker();
  let (cnt_b, waker_b) = counting_waker();
  let mut out_a = Vec::new();
  let mut out_b = Vec::new();
  // The waits are never dropped, so their registrations stay parked while the
  // handle closes; closing must wake every one of them.
  let mut fut_a = ManuallyDrop::new(driver.mount_watch_next(&watch, &mut out_a));
  assert!(poll_parked(&mut fut_a, &waker_a).is_pending());
  let mut fut_b = ManuallyDrop::new(driver.mount_watch_next(&watch, &mut out_b));
  assert!(poll_parked(&mut fut_b, &waker_b).is_pending());

  driver.mount_watch_close(watch).expect("watch close");
  assert_eq!(cnt_a.0.load(Ordering::SeqCst), 1, "the first wait is woken");
  assert_eq!(
    cnt_b.0.load(Ordering::SeqCst),
    1,
    "the second wait is woken"
  );
}

#[test]
fn dir_watch_rejects_foreign_handle() {
  let _guard = test_lock();
  let driver_a = driver_new();
  let watch = driver_a
    .dir_watch_open(PathView::new(b"/proc"), WatchFilter::ALL)
    .expect("watch open");

  let driver_b = driver_new();
  let mut out_li = Vec::new();
  let err = ready_fut(driver_b.dir_watch_next(&watch, &mut out_li)).expect_err("foreign");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);
  let err = driver_b.dir_watch_close(watch).expect_err("foreign close");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);
}

#[test]
fn dir_watch_ignores_foreign_injection() {
  let _guard = test_lock();
  let driver_a = driver_new();
  let watch = driver_a
    .dir_watch_open(PathView::new(b"/proc"), WatchFilter::ALL)
    .expect("watch open");

  let driver_b = driver_new();
  let own = driver_b
    .dir_watch_open(PathView::new(b"/proc"), WatchFilter::ALL)
    .expect("watch open");
  // The two drivers mint the same packed key for their first slot, so the
  // foreign guard is what keeps the event out of B's queue.
  assert_eq!(watch.id(), own.id());
  driver_b.inject_dir_event(
    &watch,
    DirEventKind::Create,
    PathOwned::new(b"file".to_vec()),
  );
  let mut out_li = Vec::new();
  {
    let mut fut = pin!(driver_b.dir_watch_next(&own, &mut out_li));
    assert!(poll_fut(fut.as_mut(), Waker::noop()).is_pending());
  }
  assert!(out_li.is_empty());
}

#[test]
fn dir_watch_cancelled_peer_keeps_the_survivor_woken() {
  let _guard = test_lock();
  // Independent wakers and one shared waker, cancelling either the first
  // (inline) or the second (slab) registration.
  for shared in [false, true] {
    for cancel_first in [false, true] {
      let driver = driver_new();
      let watch = driver
        .dir_watch_open(PathView::new(b"/proc"), WatchFilter::ALL)
        .expect("watch open");
      let (cnt_a, waker_a) = counting_waker();
      let (cnt_b, waker_b) = counting_waker();
      let waker_b = if shared { waker_a.clone() } else { waker_b };
      let mut out_a = Vec::new();
      let mut out_b = Vec::new();
      let mut fut_a = Box::pin(driver.dir_watch_next(&watch, &mut out_a));
      let mut fut_b = Box::pin(driver.dir_watch_next(&watch, &mut out_b));
      assert!(poll_fut(fut_a.as_mut(), &waker_a).is_pending());
      assert!(poll_fut(fut_b.as_mut(), &waker_b).is_pending());

      let mut survivor;
      let survivor_waker;
      let survivor_cnt;
      if cancel_first {
        drop(fut_a);
        survivor = fut_b;
        survivor_waker = &waker_b;
        survivor_cnt = if shared { &cnt_a } else { &cnt_b };
      } else {
        drop(fut_b);
        survivor = fut_a;
        survivor_waker = &waker_a;
        survivor_cnt = &cnt_a;
      }
      driver.inject_dir_event(
        &watch,
        DirEventKind::Create,
        PathOwned::new(b"file".to_vec()),
      );
      assert_eq!(
        survivor_cnt.0.load(Ordering::SeqCst),
        1,
        "only the surviving directory wait is woken"
      );
      match poll_fut(survivor.as_mut(), survivor_waker) {
        Poll::Ready(Ok(n)) => assert_eq!(n, 1),
        _ => panic!("the surviving directory wait must consume the event"),
      }
      drop(survivor);
      let out_li = if cancel_first { &out_b } else { &out_a };
      assert_eq!(out_li.len(), 1);
      assert_eq!(out_li[0].kind, DirEventKind::Create);
      drop(watch);
    }
  }
}

#[test]
fn dir_watch_close_wakes_every_parked_wait() {
  let _guard = test_lock();
  let driver = driver_new();
  let watch = driver
    .dir_watch_open(PathView::new(b"/proc"), WatchFilter::ALL)
    .expect("watch open");
  let (cnt_a, waker_a) = counting_waker();
  let (cnt_b, waker_b) = counting_waker();
  let mut out_a = Vec::new();
  let mut out_b = Vec::new();
  // The waits are never dropped, so their registrations stay parked while the
  // handle closes; closing must wake every one of them.
  let mut fut_a = ManuallyDrop::new(driver.dir_watch_next(&watch, &mut out_a));
  assert!(poll_parked(&mut fut_a, &waker_a).is_pending());
  let mut fut_b = ManuallyDrop::new(driver.dir_watch_next(&watch, &mut out_b));
  assert!(poll_parked(&mut fut_b, &waker_b).is_pending());

  driver.dir_watch_close(watch).expect("watch close");
  assert_eq!(cnt_a.0.load(Ordering::SeqCst), 1, "the first wait is woken");
  assert_eq!(
    cnt_b.0.load(Ordering::SeqCst),
    1,
    "the second wait is woken"
  );
}

#[test]
fn mount_watch_without_hook_is_unsupported() {
  let _guard = test_lock();
  let driver = driver_new();
  let err = driver.mount_watch_open().expect_err("no hook");
  assert_eq!(err.kind(), ErrorKind::Unsupported);
  let err = ready_fut(driver.mount_list()).expect_err("no hook");
  assert_eq!(err.kind(), ErrorKind::Unsupported);
}

#[path = "bare_ext_sim/sys.rs"]
mod sys;

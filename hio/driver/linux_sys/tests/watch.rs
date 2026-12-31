#![cfg(all(target_os = "linux", feature = "watch"))]

//! Integration tests for the `inotify` event stream parser in `hio_linux_sys::watch`.
//!
//! The parser walks kernel event records, so every case feeds it one synthetic
//! record laid out exactly like the kernel reports it.

use hio_linux_sys::watch::LinuxDirWatch;
use hio_trait::PathView;

/// A removal the kernel performs itself closes the watch instead of leaving it
/// registered on a descriptor number it may reuse.
#[test]
fn kernel_ignored_watch_reports_closed() {
  use std::{env, fs, os::unix::ffi::OsStrExt, process, thread, time::Duration};

  use hio_trait::WatchFilter;

  let dir = env::temp_dir().join(format!("hio-watch-ignore-{}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir).expect("create watched directory");
  let byte_li = dir.as_os_str().as_bytes().to_vec();
  let watch =
    LinuxDirWatch::open(PathView::new(&byte_li), WatchFilter::ALL).expect("register the watch");
  assert!(!watch.is_closed(), "a fresh watch is live");
  // Removing the tree makes the kernel drop the watch and report `IN_IGNORED`.
  fs::remove_dir_all(&dir).expect("remove watched directory");
  let mut out_li = Vec::new();
  let mut closed = false;
  for _ in 0..100 {
    // A closed handle reports `EBADF`; a live one returns zero or more events.
    if watch.drain_event_li(&mut out_li).is_err() {
      closed = true;
      break;
    }
    if watch.is_closed() {
      closed = true;
      break;
    }
    thread::sleep(Duration::from_millis(5));
  }
  assert!(closed, "the kernel-ignored watch must report closed");
  assert!(
    watch.drain_event_li(&mut out_li).is_err(),
    "a dead watch must keep failing instead of spinning on an empty queue"
  );
}

#[test]
fn shared_wd_swap_remove_routes_until_last_close() {
  use std::{env, fs, process, rc::Rc};

  use hio_linux_sys::watch::InotifyMux;
  use hio_trait::{DirEventKind, WatchFilter};

  let dir = env::temp_dir().join(format!("hio-watch-swap-{}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir).expect("create watched directory");
  let view = PathView::new(dir.as_os_str().as_encoded_bytes());
  let mux = Rc::new(InotifyMux::open().expect("open mux"));
  let mut watch_li: Vec<_> = (0..8)
    .map(|_| mux.add_watch(view, WatchFilter::ALL).expect("watch"))
    .collect();

  // Close from front, middle, and back to exercise swap_remove with and without moves.
  watch_li.remove(0).close();
  watch_li.remove(2).close();
  watch_li.pop().expect("last").close();

  let child = dir.join("ok");
  fs::write(&child, b"ok").expect("create child file");
  let mut out = Vec::new();
  watch_li[0]
    .drain_event_li(&mut out)
    .expect("drain survivor");
  assert!(
    out.iter().any(|ev| ev.kind == DirEventKind::Create),
    "surviving sibling must still receive events after partial close"
  );
  for watch in &watch_li[1..] {
    let mut sibling_out = Vec::new();
    watch
      .drain_event_li(&mut sibling_out)
      .expect("drain remaining sibling");
    assert!(
      sibling_out.iter().any(|ev| ev.kind == DirEventKind::Create),
      "all surviving siblings must stay routed"
    );
  }

  while let Some(w) = watch_li.pop() {
    w.close();
  }
  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn poller_handoff_and_reenter_drop_outside_borrow() {
  use std::{
    cell::Cell,
    env, fs,
    future::{Future, poll_fn},
    pin::pin,
    process, ptr,
    rc::Rc,
    task::{Context, Poll, RawWaker, RawWakerVTable, Waker},
  };

  use hio_linux_sys::watch::{InotifyMux, LinuxDirWatch, drive_dir_watch};
  use hio_trait::{DirEventKind, WatchFilter};

  let dir_a = env::temp_dir().join(format!("hio-watch-handoff-a-{}", process::id()));
  let dir_b = env::temp_dir().join(format!("hio-watch-handoff-b-{}", process::id()));
  let _ = fs::remove_dir_all(&dir_a);
  let _ = fs::remove_dir_all(&dir_b);
  fs::create_dir_all(&dir_a).expect("dir a");
  fs::create_dir_all(&dir_b).expect("dir b");

  let mux = Rc::new(InotifyMux::open().expect("open mux"));
  let watch_a = mux
    .add_watch(
      PathView::new(dir_a.as_os_str().as_encoded_bytes()),
      WatchFilter::ALL,
    )
    .expect("watch a");
  let watch_b = mux
    .add_watch(
      PathView::new(dir_b.as_os_str().as_encoded_bytes()),
      WatchFilter::ALL,
    )
    .expect("watch b");

  let woken = Cell::new(0usize);
  static VT: RawWakerVTable = RawWakerVTable::new(
    |p| RawWaker::new(p, &VT),
    |p| {
      // SAFETY: `p` points at `woken`, kept alive for the test.
      let c = unsafe { &*p.cast::<Cell<usize>>() };
      c.set(c.get() + 1);
    },
    |p| {
      // SAFETY: `p` points at `woken`, kept alive for the test.
      let c = unsafe { &*p.cast::<Cell<usize>>() };
      c.set(c.get() + 1);
    },
    |_| {},
  );
  // SAFETY: `VT` never frees `woken` and only reads/writes it while alive below.
  let count_waker = unsafe { Waker::from_raw(RawWaker::new(ptr::from_ref(&woken).cast(), &VT)) };

  let mut out_a = Vec::new();
  let mut out_b = Vec::new();
  {
    let mut fut_a = pin!(drive_dir_watch(&watch_a, &mut out_a, || {
      poll_fn(|_| Poll::<hio_trait::IoResult<()>>::Pending)
    }));
    let mut fut_b = pin!(drive_dir_watch(&watch_b, &mut out_b, || {
      poll_fn(|_| Poll::<hio_trait::IoResult<()>>::Pending)
    }));

    // Task A claims leadership and parks on `poll_readable`; task B parks in queue.
    assert!(
      fut_a
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
        .is_pending()
    );
    assert!(
      fut_b
        .as_mut()
        .poll(&mut Context::from_waker(&count_waker))
        .is_pending()
    );

    // Closing the active poller wakes A; re-polling A hands leadership to B.
    watch_a.close();
    assert!(
      fut_a
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
        .is_ready()
    );
    assert_eq!(
      woken.get(),
      1,
      "releasing active poller must hand off to waiter"
    );

    // Re-poll B so it becomes the active poller.
    assert!(
      fut_b
        .as_mut()
        .poll(&mut Context::from_waker(&count_waker))
        .is_pending()
    );
  }

  // Replaced waker dropping inside `drive_dir_watch` closes `watch_b` safely outside borrow.
  struct Reenter(*const LinuxDirWatch);
  static RE_VT: RawWakerVTable = RawWakerVTable::new(
    |p| RawWaker::new(p, &RE_VT),
    |_| {},
    |_| {},
    |p| {
      // SAFETY: `p` points at live `Reenter` whose watch outlives the waker.
      let watch = unsafe { &*(*p.cast::<Reenter>()).0 };
      watch.close();
    },
  );
  let watch_hold = mux
    .add_watch(
      PathView::new(dir_b.as_os_str().as_encoded_bytes()),
      WatchFilter::ALL,
    )
    .expect("watch hold");
  let watch_c = mux
    .add_watch(
      PathView::new(dir_b.as_os_str().as_encoded_bytes()),
      WatchFilter::ALL,
    )
    .expect("watch c");
  let re = Reenter(&raw const watch_c);
  let mut out_hold = Vec::new();
  {
    let mut fut_hold = pin!(drive_dir_watch(&watch_hold, &mut out_hold, || {
      poll_fn(|_| Poll::<hio_trait::IoResult<()>>::Pending)
    }));
    assert!(
      fut_hold
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
        .is_pending()
    );
    let mut out_c = Vec::new();
    let mut fut_c = pin!(drive_dir_watch(&watch_c, &mut out_c, || {
      poll_fn(|_| Poll::<hio_trait::IoResult<()>>::Pending)
    }));
    // SAFETY: `re` outlives `re_waker`.
    let re_waker = unsafe { Waker::from_raw(RawWaker::new(ptr::from_ref(&re).cast(), &RE_VT)) };
    assert!(
      fut_c
        .as_mut()
        .poll(&mut Context::from_waker(&re_waker))
        .is_pending()
    );
    // Keep `re_waker` alive until after `poll(Waker::noop())` so only the
    // parked clone drops inside `wait_ready_guard` (after the mux borrow ends).
    assert!(
      fut_c
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
        .is_pending()
    );
    assert!(watch_c.is_closed());
    drop(re_waker);
  }
  watch_hold.close();

  // Overflow coalescing when more than WATCH_CAP events queue on an unread sibling.
  let watch_d = mux
    .add_watch(
      PathView::new(dir_b.as_os_str().as_encoded_bytes()),
      WatchFilter::ALL,
    )
    .expect("watch d");
  let watch_e = mux
    .add_watch(
      PathView::new(dir_b.as_os_str().as_encoded_bytes()),
      WatchFilter::ALL,
    )
    .expect("watch e");
  for idx in 0..1030 {
    fs::write(dir_b.join(format!("f_{idx}")), b"x").expect("write overflow file");
  }
  let mut sink = Vec::new();
  while watch_d.drain_event_li(&mut sink).expect("drain d") > 0 {
    sink.clear();
  }
  let mut ov = Vec::new();
  let n = watch_e.drain_event_li(&mut ov).expect("drain overflow");
  assert_eq!(n, 1);
  assert_eq!(ov[0].kind, DirEventKind::Overflow);

  let _ = fs::remove_dir_all(&dir_a);
  let _ = fs::remove_dir_all(&dir_b);
}

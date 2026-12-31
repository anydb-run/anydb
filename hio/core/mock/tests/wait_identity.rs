//! Concurrent waits on one mock watch target: each pending wait keeps its own
//! registration, so a cancellation only removes that wait and an injected event
//! still wakes every survivor.

use std::{
  cell::Cell,
  path::Path,
  pin::pin,
  task::{Context, Poll, RawWaker, RawWakerVTable, Waker},
};

use hio_mock::MockDriver;
use hio_trait::{
  DirEvent, DirEventKind, DriverCfg, IntoPathView, MountEvent, MountEventKind, MountWatchDriver,
  PathOwned, PathView, ProcExitStatus, RawPollKind, RawPollReady, VolumeInfo, WatchDriver,
  WatchFilter,
};

thread_local! {
  /// Wake counts of the probes; one test owns a few ids at a time.
  static WAKE_CNT: [Cell<usize>; 8] = const { [const { Cell::new(0) }; 8] };
}

/// One stable byte per probe id; its address tags the probe waker.
///
/// A pointer into this array carries real provenance, so the probe works under
/// strict-provenance Miri instead of fabricating an address from an integer.
static PROBE_TAG: [u8; 8] = [0; 8];

fn note_wake(id: usize) {
  WAKE_CNT.with(|cnt_li| cnt_li[id].set(cnt_li[id].get() + 1));
}

fn wake_cnt(id: usize) -> usize {
  WAKE_CNT.with(|cnt_li| cnt_li[id].get())
}

/// Builds a waker tagged with `id` whose `wake` bumps that probe's count.
///
/// A shared `Waker` payload must be `Send + Sync`, so the probe keeps no shared
/// state: the vtable never dereferences its data pointer, which only carries the
/// probe id as a tagged non-zero address.
fn probe(id: usize) -> Waker {
  fn raw(id: usize) -> RawWaker {
    let tag = PROBE_TAG.as_ptr().wrapping_add(id);
    RawWaker::new(tag.cast(), &VTABLE)
  }
  fn id_of(data: *const ()) -> usize {
    data as usize - PROBE_TAG.as_ptr() as usize
  }
  fn clone_fn(data: *const ()) -> RawWaker {
    raw(id_of(data))
  }
  fn wake_fn(data: *const ()) {
    note_wake(id_of(data));
  }
  fn wake_by_ref_fn(data: *const ()) {
    note_wake(id_of(data));
  }
  fn drop_fn(_data: *const ()) {}
  static VTABLE: RawWakerVTable = RawWakerVTable::new(clone_fn, wake_fn, wake_by_ref_fn, drop_fn);
  // SAFETY: every method above only recovers the index of a `PROBE_TAG` byte
  // from its address, and the tag array outlives every waker.
  unsafe { Waker::from_raw(raw(id)) }
}

fn dir_event(kind: DirEventKind) -> DirEvent {
  DirEvent {
    kind,
    name: PathOwned::from("x"),
  }
}

fn dir_path() -> PathView<'static> {
  Path::new("/dir").into_path_view()
}

#[test]
fn dir_survivor_is_woken_after_the_other_wait_is_cancelled() {
  let (drv, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");
  let watch = drv
    .dir_watch_open(dir_path(), WatchFilter::CREATE | WatchFilter::WRITE)
    .expect("dir_watch_open");

  // Cancel the second waiter: the first registration must survive.
  {
    let waker_a = probe(0);
    let mut cx_a = Context::from_waker(&waker_a);
    let mut out_a = Vec::new();
    let fut_a = drv.dir_watch_next(&watch, &mut out_a);
    let mut fut_a = pin!(fut_a);
    assert!(matches!(fut_a.as_mut().poll(&mut cx_a), Poll::Pending));
    {
      let waker_b = probe(1);
      let mut cx_b = Context::from_waker(&waker_b);
      let mut out_b = Vec::new();
      let mut fut_b = pin!(drv.dir_watch_next(&watch, &mut out_b));
      assert!(matches!(fut_b.as_mut().poll(&mut cx_b), Poll::Pending));
    }

    drv.push_dir_event(dir_path(), dir_event(DirEventKind::Create));
    assert_eq!(wake_cnt(0), 1, "the surviving wait is woken");
    assert_eq!(wake_cnt(1), 0, "the cancelled wait is not woken");
    assert!(matches!(fut_a.as_mut().poll(&mut cx_a), Poll::Ready(Ok(1))));
  }

  // Cancel the first waiter: the second registration must survive.
  {
    let waker_d = probe(3);
    let mut cx_d = Context::from_waker(&waker_d);
    let mut out_d = Vec::new();
    let mut fut_d = pin!(drv.dir_watch_next(&watch, &mut out_d));
    assert!(matches!(fut_d.as_mut().poll(&mut cx_d), Poll::Pending));
    {
      let waker_c = probe(2);
      let mut cx_c = Context::from_waker(&waker_c);
      let mut out_c = Vec::new();
      let mut fut_c = pin!(drv.dir_watch_next(&watch, &mut out_c));
      assert!(matches!(fut_c.as_mut().poll(&mut cx_c), Poll::Pending));
    }

    drv.push_dir_event(dir_path(), dir_event(DirEventKind::Write));
    assert_eq!(wake_cnt(2), 0, "a cancelled wait is not woken");
    assert_eq!(wake_cnt(3), 1, "the live wait is woken");
    assert!(matches!(fut_d.as_mut().poll(&mut cx_d), Poll::Ready(Ok(1))));
  }

  drv.dir_watch_close(watch).expect("close");
}

#[test]
fn dir_waits_sharing_a_waker_cancel_independently() {
  for cancel_inline in [true, false] {
    let (drv, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");
    let watch = drv
      .dir_watch_open(dir_path(), WatchFilter::CREATE)
      .expect("dir_watch_open");
    let id = usize::from(!cancel_inline);
    let waker = probe(id);
    let mut cx = Context::from_waker(&waker);

    if cancel_inline {
      // The second parker lives in the slab slot; cancelling it must leave the
      // inline registration of the first parker untouched.
      let mut out_a = Vec::new();
      let mut fut_a = pin!(drv.dir_watch_next(&watch, &mut out_a));
      assert!(matches!(fut_a.as_mut().poll(&mut cx), Poll::Pending));
      {
        let mut out_b = Vec::new();
        let mut fut_b = pin!(drv.dir_watch_next(&watch, &mut out_b));
        assert!(matches!(fut_b.as_mut().poll(&mut cx), Poll::Pending));
      }
      drv.push_dir_event(dir_path(), dir_event(DirEventKind::Create));
      assert_eq!(wake_cnt(id), 1, "only the surviving wait is woken");
      assert!(matches!(fut_a.as_mut().poll(&mut cx), Poll::Ready(Ok(1))));
    } else {
      // Cancel the first (inline) registration; the slab registration must
      // still receive the event wake.
      let mut out_b = Vec::new();
      let mut fut_b = pin!(drv.dir_watch_next(&watch, &mut out_b));
      assert!(matches!(fut_b.as_mut().poll(&mut cx), Poll::Pending));
      {
        let mut out_a = Vec::new();
        let mut fut_a = pin!(drv.dir_watch_next(&watch, &mut out_a));
        assert!(matches!(fut_a.as_mut().poll(&mut cx), Poll::Pending));
      }
      drv.push_dir_event(dir_path(), dir_event(DirEventKind::Create));
      assert_eq!(wake_cnt(id), 1, "only the surviving wait is woken");
      assert!(matches!(fut_b.as_mut().poll(&mut cx), Poll::Ready(Ok(1))));
    }
    drv.dir_watch_close(watch).expect("close");
  }
}

#[test]
fn mount_waiters_cancel_independently() {
  let (drv, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");
  let watch = drv.mount_watch_open().expect("mount_watch_open");
  {
    let waker_a = probe(0);
    let mut cx_a = Context::from_waker(&waker_a);
    let mut out_a = Vec::new();
    let mut fut_a = pin!(drv.mount_watch_next(&watch, &mut out_a));
    assert!(matches!(fut_a.as_mut().poll(&mut cx_a), Poll::Pending));
    {
      let waker_b = probe(1);
      let mut cx_b = Context::from_waker(&waker_b);
      let mut out_b = Vec::new();
      let mut fut_b = pin!(drv.mount_watch_next(&watch, &mut out_b));
      assert!(matches!(fut_b.as_mut().poll(&mut cx_b), Poll::Pending));
    }

    drv.push_mount_event(MountEvent {
      kind: MountEventKind::Mounted,
      mount_point: PathOwned::from("/m"),
      fs_type: String::from("mockfs"),
      vol_info: VolumeInfo::default(),
    });
    assert_eq!(wake_cnt(0), 1, "the surviving mount wait is woken");
    assert_eq!(wake_cnt(1), 0, "the cancelled mount wait is not woken");
    assert!(matches!(fut_a.as_mut().poll(&mut cx_a), Poll::Ready(Ok(1))));
  }
  drv.mount_watch_close(watch).expect("close");
}

#[test]
fn proc_survivor_receives_the_single_exit_status() {
  let (drv, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");
  let waker_b = probe(1);
  let mut cx_b = Context::from_waker(&waker_b);
  {
    let mut fut_b = pin!(drv.proc_wait_exit(99));
    assert!(matches!(fut_b.as_mut().poll(&mut cx_b), Poll::Pending));
    {
      let waker_a = probe(0);
      let mut cx_a = Context::from_waker(&waker_a);
      let mut fut_a = pin!(drv.proc_wait_exit(99));
      assert!(matches!(fut_a.as_mut().poll(&mut cx_a), Poll::Pending));
    }

    drv.set_proc_exit(99, ProcExitStatus::Exited(5));
    assert_eq!(wake_cnt(1), 1, "survivor is woken");
    assert_eq!(wake_cnt(0), 0, "cancelled wait is not woken");
    assert_eq!(
      fut_b.as_mut().poll(&mut cx_b),
      Poll::Ready(Ok(ProcExitStatus::Exited(5)))
    );
  }

  // The status is consumed exactly once even though a slot had several waiters.
  let mut fut_c = pin!(drv.proc_wait_exit(99));
  assert!(matches!(fut_c.as_mut().poll(&mut cx_b), Poll::Pending));
}

#[test]
fn raw_read_and_write_waits_both_complete() {
  let (drv, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");
  let waker_r = probe(0);
  let waker_w = probe(1);
  let mut cx_r = Context::from_waker(&waker_r);
  let mut cx_w = Context::from_waker(&waker_w);
  let mut fut_r = pin!(drv.raw_fd_wait(7, RawPollKind::Read));
  let mut fut_w = pin!(drv.raw_fd_wait(7, RawPollKind::Write));
  assert!(matches!(fut_r.as_mut().poll(&mut cx_r), Poll::Pending));
  assert!(matches!(fut_w.as_mut().poll(&mut cx_w), Poll::Pending));
  assert_eq!((wake_cnt(0), wake_cnt(1)), (0, 0));

  drv.set_raw_fd_ready(
    7,
    RawPollReady {
      readable: true,
      writable: false,
      hup: false,
      err: false,
    },
  );
  assert_eq!(wake_cnt(0), 1);
  assert_eq!(wake_cnt(1), 1, "the write wait also observes the event");
  assert!(matches!(
    fut_r.as_mut().poll(&mut cx_r),
    Poll::Ready(Ok(RawPollReady { readable: true, .. }))
  ));
  // Write does not match readable readiness and parks again.
  assert!(matches!(fut_w.as_mut().poll(&mut cx_w), Poll::Pending));

  drv.set_raw_fd_ready(
    7,
    RawPollReady {
      readable: false,
      writable: true,
      hup: false,
      err: false,
    },
  );
  assert!(matches!(
    fut_w.as_mut().poll(&mut cx_w),
    Poll::Ready(Ok(RawPollReady { writable: true, .. }))
  ));

  // Two directions injected before either waiter re-polls: the second
  // injection must add to the first instead of replacing it.
  let mut fut_r = pin!(drv.raw_fd_wait(8, RawPollKind::Read));
  let mut fut_w = pin!(drv.raw_fd_wait(8, RawPollKind::Write));
  assert!(matches!(fut_r.as_mut().poll(&mut cx_r), Poll::Pending));
  assert!(matches!(fut_w.as_mut().poll(&mut cx_w), Poll::Pending));
  drv.set_raw_fd_ready(
    8,
    RawPollReady {
      readable: true,
      writable: false,
      hup: false,
      err: false,
    },
  );
  drv.set_raw_fd_ready(
    8,
    RawPollReady {
      readable: false,
      writable: true,
      hup: false,
      err: false,
    },
  );
  assert!(matches!(
    fut_r.as_mut().poll(&mut cx_r),
    Poll::Ready(Ok(RawPollReady { readable: true, .. }))
  ));
  assert!(matches!(
    fut_w.as_mut().poll(&mut cx_w),
    Poll::Ready(Ok(RawPollReady { writable: true, .. }))
  ));
}

/// Consuming the last ready flag must clear the slot state, so cancelling the
/// remaining waiter reclaims the slot instead of leaking it.
#[test]
fn raw_slot_reclaimed_after_consumed_ready_then_cancel() {
  let (drv, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");
  let waker_w = probe(0);
  let mut cx_w = Context::from_waker(&waker_w);

  {
    let mut fut_w = pin!(drv.raw_fd_wait(7, RawPollKind::Write));
    assert!(matches!(fut_w.as_mut().poll(&mut cx_w), Poll::Pending));

    // Readability injected while the write wait stays parked: the read wait
    // consumes the only flag, but the slot must stay for the parked write.
    drv.set_raw_fd_ready(
      7,
      RawPollReady {
        readable: true,
        ..RawPollReady::default()
      },
    );
    // The write wait does not match readability and parks again, so the slot
    // still has a live waiter when the read wait consumes the flag.
    assert!(matches!(fut_w.as_mut().poll(&mut cx_w), Poll::Pending));
    let waker_r = probe(1);
    let mut cx_r = Context::from_waker(&waker_r);
    let mut fut_r = pin!(drv.raw_fd_wait(7, RawPollKind::Read));
    assert!(matches!(
      fut_r.as_mut().poll(&mut cx_r),
      Poll::Ready(Ok(RawPollReady { readable: true, .. }))
    ));
    assert_eq!(
      drv.raw_wait_slot_cnt(),
      1,
      "the parked write keeps the slot"
    );
  }

  // The write wait was dropped: the consumed slot must now be reclaimed.
  assert_eq!(drv.raw_wait_slot_cnt(), 0, "cancel must reclaim the slot");

  // The same handle still registers and observes a fresh write readiness.
  let mut fut_w = pin!(drv.raw_fd_wait(7, RawPollKind::Write));
  assert!(matches!(fut_w.as_mut().poll(&mut cx_w), Poll::Pending));
  drv.set_raw_fd_ready(
    7,
    RawPollReady {
      writable: true,
      ..RawPollReady::default()
    },
  );
  assert!(matches!(
    fut_w.as_mut().poll(&mut cx_w),
    Poll::Ready(Ok(RawPollReady { writable: true, .. }))
  ));
  assert_eq!(drv.raw_wait_slot_cnt(), 0, "the consumed slot is gone");
}

/// Injecting all-false readiness must not allocate an idle slot, wake parked
/// waiters, or leave an un-reclaimable slot behind after cancellation.
#[test]
fn empty_raw_ready_does_not_allocate_wake_or_leak_slot() {
  let (drv, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");
  drv.set_raw_fd_ready(7, RawPollReady::default());
  assert_eq!(
    drv.raw_wait_slot_cnt(),
    0,
    "empty readiness must not create an idle slot"
  );

  let id = 0;
  let waker = probe(id);
  let mut cx = Context::from_waker(&waker);
  {
    let mut fut = pin!(drv.raw_fd_wait(7, RawPollKind::Read));
    assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
    assert_eq!(drv.raw_wait_slot_cnt(), 1);

    let before = wake_cnt(id);
    drv.set_raw_fd_ready(7, RawPollReady::default());
    assert_eq!(
      wake_cnt(id),
      before,
      "empty readiness must not wake parked waiters"
    );
  }

  assert_eq!(
    drv.raw_wait_slot_cnt(),
    0,
    "cancelling the waiter must reclaim the slot"
  );
}

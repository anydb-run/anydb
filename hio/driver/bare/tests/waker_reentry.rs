//! A waker displaced by a slot poll drops after the table borrow ends.
//!
//! Replacing the waker of a waiting slot is the only moment the poll path drops
//! caller code. That destructor may re-enter the driver through the same
//! `RefCell`, so it must not run while the poll still holds the borrow.

#![cfg(feature = "net")]

use std::{
  cell::Cell,
  future::Future,
  hint::spin_loop,
  pin::pin,
  ptr::NonNull,
  rc::Rc,
  sync::{
    Arc,
    atomic::{AtomicBool, AtomicU64, Ordering},
  },
  task::{Context, RawWaker, RawWakerVTable, Waker},
  time::Duration,
};

use hio_bare::{BareDoneItem, BareDriver, BareNullHook, BarePlatHook, BareSubmitItem};
use hio_trait::{CoreId, Domain, DriverCfg, IoDriver, NetDriver, SockCfg, SockType};

thread_local! {
  /// Driver the probe re-enters; installed only while the test polls.
  static REENTER: Cell<Option<*const BareDriver>> = const { Cell::new(None) };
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
  let _ = unsafe { &*driver }.live_slot_cnt();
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
/// A shared `Waker` payload must be `Send + Sync`, while [`BareDriver`] is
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
fn displaced_waker_drops_outside_the_slot_borrow() {
  let (driver, _wake) = BareDriver::new(&DriverCfg::new(), BareNullHook).expect("driver");
  let sock = driver
    .sock_open(Domain::V4, SockType::Stream, &SockCfg::new())
    .and_then(|unbound| driver.sock_adopt(unbound))
    .expect("open socket");

  REENTER.set(Some(Rc::as_ptr(&driver)));
  {
    let probe = probe_waker();
    let mut fut = pin!(driver.sock_close(sock));
    let mut cx = Context::from_waker(&probe);
    assert!(
      fut.as_mut().poll(&mut cx).is_pending(),
      "the close waits for its completion"
    );
    assert_eq!(driver.live_slot_cnt(), 1, "the pending close owns one slot");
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
      "a replacement waker must not resolve the waiting close"
    );
    assert_eq!(
      DROP_CNT.get(),
      1,
      "the displaced probe must drop exactly once, after the borrow"
    );
  }
  REENTER.set(None);

  assert_eq!(
    driver.live_slot_cnt(),
    0,
    "the dropped close must release its slot"
  );
}

/// Minimal board hook that delivers one network completion on demand.
struct DoneHook {
  slot_key: AtomicU64,
  ready: AtomicBool,
}

impl DoneHook {
  fn new() -> Self {
    Self {
      slot_key: AtomicU64::new(0),
      ready: AtomicBool::new(false),
    }
  }

  fn push_net(&self, slot_key: u64) {
    self.slot_key.store(slot_key, Ordering::Relaxed);
    self.ready.store(true, Ordering::Release);
  }
}

impl BarePlatHook for DoneHook {
  fn now_ns(&self) -> u64 {
    0
  }

  fn long_sleep_wfi(&self, _core: CoreId, _until_ns: Option<u64>) {
    spin_loop();
  }

  fn ipi_wake(&self, _core: CoreId) {}

  fn reap_blk_done_li(&self, _out_li: &mut [BareDoneItem]) -> usize {
    0
  }

  fn reap_net_done_li(&self, out_li: &mut [BareDoneItem]) -> usize {
    if out_li.is_empty() || !self.ready.swap(false, Ordering::Acquire) {
      return 0;
    }
    out_li[0] = BareDoneItem {
      slot_key: self.slot_key.load(Ordering::Relaxed),
      res: 0,
      flag: 0,
    };
    1
  }
}

/// Polls one close to park the probe in the slot, then cancels it.
///
/// `drain` moves the descriptor to the board first, so the cancellation takes
/// the in-flight branch instead of the queued one.
fn assert_cancel_releases_probe(drain: bool) {
  let hook = drain.then(|| Arc::new(DoneHook::new()));
  let (driver, _wake) = match &hook {
    Some(hook) => BareDriver::with_shared_hook(
      &DriverCfg::new(),
      Arc::clone(hook) as Arc<dyn BarePlatHook>,
      CoreId(0),
    ),
    None => BareDriver::new(&DriverCfg::new(), BareNullHook),
  }
  .expect("driver");
  let sock = driver
    .sock_open(Domain::V4, SockType::Stream, &SockCfg::new())
    .and_then(|unbound| driver.sock_adopt(unbound))
    .expect("open socket");

  let probe = probe_waker();
  let mut fut = Box::pin(driver.sock_close(sock));
  let mut cx = Context::from_waker(&probe);
  assert!(
    fut.as_mut().poll(&mut cx).is_pending(),
    "the close waits for its completion"
  );
  assert_eq!(LIVE_CNT.get(), 2, "the slot holds a clone of the probe");
  let in_flight = hook.as_ref().map(|hook| {
    driver.flush_submit().expect("flush submit");
    let mut item_li = [BareSubmitItem::EMPTY; 4];
    let n = driver.drain_net_submit_li(&mut item_li);
    let close = item_li[..n]
      .iter()
      .find(|item| item.slot_key != 0)
      .expect("the close reaches the board");
    (hook, close.slot_key)
  });
  drop(probe);
  assert_eq!(DROP_CNT.get(), 0, "the slot owns the only probe handle");

  REENTER.set(Some(Rc::as_ptr(&driver)));
  drop(fut);
  assert_eq!(
    DROP_CNT.get(),
    1,
    "the cancelled waker must drop exactly once, after the borrow"
  );
  REENTER.set(None);

  if let Some((hook, slot_key)) = in_flight {
    // The slot stays orphaned until the board reports the close.
    assert_eq!(driver.live_slot_cnt(), 1, "the orphan keeps its slot");
    hook.push_net(slot_key);
    driver
      .submit_wait(Some(Duration::ZERO))
      .expect("reap orphan completion");
    assert_eq!(
      driver.live_slot_cnt(),
      0,
      "the completion releases the orphan"
    );
    assert_eq!(driver.orphan_cnt(), 1, "the orphan completion is counted");
  } else {
    assert_eq!(
      driver.live_slot_cnt(),
      0,
      "the queued close releases its slot"
    );
  }
}

#[test]
fn cancel_releases_waker_outside_the_borrow_when_queued() {
  assert_cancel_releases_probe(false);
}

#[test]
fn cancel_releases_waker_outside_the_borrow_when_in_flight() {
  assert_cancel_releases_probe(true);
}

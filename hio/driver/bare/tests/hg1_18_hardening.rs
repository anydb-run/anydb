//! Regression tests for `HG1_18`: panic-free re-polling, bounded reaping,
//! and parked-waker release on leaked-table teardown.

#![expect(
  clippy::disallowed_types,
  reason = "test hook uses Mutex to coordinate completion batches"
)]

#[cfg(feature = "net")]
use core::{
  future::Future,
  mem::forget,
  pin::Pin,
  sync::atomic::AtomicUsize,
  task::{Context, Poll, RawWaker, RawWakerVTable, Waker},
};
use core::{
  sync::atomic::{AtomicBool, Ordering},
  time::Duration,
};
use std::sync::{Arc, Mutex};

use hio_bare::{BareDoneItem, BareDriver, BarePlatHook};
#[cfg(feature = "net")]
use hio_bare::{BareSubmitItem, op, slot_leak_cnt};
use hio_trait::{CoreId, DriverCfg, IoDriver};
#[cfg(feature = "net")]
use hio_trait::{Domain, NetDriver, SockCfg, SockType};

struct OverflowReapHook {
  blk_done: Mutex<Vec<BareDoneItem>>,
  net_done: Mutex<Vec<BareDoneItem>>,
  blk_overflow: AtomicBool,
  net_overflow: AtomicBool,
}

impl OverflowReapHook {
  fn new() -> Self {
    Self {
      blk_done: Mutex::new(Vec::new()),
      net_done: Mutex::new(Vec::new()),
      blk_overflow: AtomicBool::new(false),
      net_overflow: AtomicBool::new(false),
    }
  }
}

impl BarePlatHook for OverflowReapHook {
  fn now_ns(&self) -> u64 {
    0
  }

  fn long_sleep_wfi(&self, _core: CoreId, _until_ns: Option<u64>) {}

  fn ipi_wake(&self, _core: CoreId) {}

  fn reap_blk_done_li(&self, out_li: &mut [BareDoneItem]) -> usize {
    let mut guard = self
      .blk_done
      .lock()
      .unwrap_or_else(|poison| poison.into_inner());
    let cnt = guard.len().min(out_li.len());
    for (dst, item) in out_li[..cnt].iter_mut().zip(guard.drain(..cnt)) {
      *dst = item;
    }
    if self.blk_overflow.swap(false, Ordering::AcqRel) {
      return out_li.len().saturating_add(16);
    }
    cnt
  }

  fn reap_net_done_li(&self, out_li: &mut [BareDoneItem]) -> usize {
    let mut guard = self
      .net_done
      .lock()
      .unwrap_or_else(|poison| poison.into_inner());
    let cnt = guard.len().min(out_li.len());
    for (dst, item) in out_li[..cnt].iter_mut().zip(guard.drain(..cnt)) {
      *dst = item;
    }
    if self.net_overflow.swap(false, Ordering::AcqRel) {
      return out_li.len().saturating_add(16);
    }
    cnt
  }
}

#[test]
fn reap_once_clamps_overflow_counts_from_platform_hook() {
  let hook = Arc::new(OverflowReapHook::new());
  hook.blk_overflow.store(true, Ordering::Release);
  hook.net_overflow.store(true, Ordering::Release);
  let (driver, _wake) = BareDriver::with_shared_hook(
    &DriverCfg::new(),
    Arc::clone(&hook) as Arc<dyn BarePlatHook>,
    CoreId(0),
  )
  .expect("bare driver");
  // Trigger `reap_once` via a non-blocking wait; returning `out_li.len() + 16`
  // must clamp safely to `BARE_REAP_MAX` without panicking.
  let _ = driver.submit_wait(Some(Duration::ZERO));
}

#[cfg(feature = "net")]
fn counted_waker(live_cnt: &Arc<AtomicUsize>) -> Waker {
  unsafe fn clone_fn(data: *const ()) -> RawWaker {
    // SAFETY: `data` points to an `Arc<AtomicUsize>` kept alive via refcount.
    let arc = unsafe { Arc::from_raw(data.cast::<AtomicUsize>()) };
    arc.fetch_add(1, Ordering::Relaxed);
    let cloned = Arc::clone(&arc);
    forget(arc);
    RawWaker::new(Arc::into_raw(cloned).cast(), &VTABLE)
  }
  unsafe fn wake_fn(data: *const ()) {
    // SAFETY: consumes one `Arc` ownership count from this raw waker.
    let arc = unsafe { Arc::from_raw(data.cast::<AtomicUsize>()) };
    arc.fetch_sub(1, Ordering::Relaxed);
  }
  unsafe fn wake_by_ref_fn(_data: *const ()) {}
  unsafe fn drop_fn(data: *const ()) {
    // SAFETY: consumes one `Arc` ownership count from this raw waker.
    let arc = unsafe { Arc::from_raw(data.cast::<AtomicUsize>()) };
    arc.fetch_sub(1, Ordering::Relaxed);
  }
  static VTABLE: RawWakerVTable = RawWakerVTable::new(clone_fn, wake_fn, wake_by_ref_fn, drop_fn);

  let arc = Arc::clone(live_cnt);
  arc.fetch_add(1, Ordering::Relaxed);
  // SAFETY: `Arc::into_raw` matches the `Arc::from_raw` pairs in `VTABLE`.
  unsafe { Waker::from_raw(RawWaker::new(Arc::into_raw(arc).cast(), &VTABLE)) }
}

#[cfg(feature = "net")]
fn drive_and_repoll<F: Future>(
  mut fut: Pin<Box<F>>,
  drive: impl FnOnce(),
  cx: &mut Context<'_>,
) -> F::Output {
  assert!(fut.as_mut().poll(cx).is_pending());
  drive();
  let out = match fut.as_mut().poll(cx) {
    Poll::Ready(out) => out,
    Poll::Pending => panic!("expected completed future"),
  };
  // Re-polling after completion stays safely pending without panicking.
  assert!(fut.as_mut().poll(cx).is_pending());
  out
}

#[cfg(feature = "net")]
#[test]
fn bare_future_repoll_after_ready_does_not_panic_and_drop_frees_parked_wakers() {
  let hook = Arc::new(OverflowReapHook::new());
  let (driver, _wake) = BareDriver::with_shared_hook(
    &DriverCfg::new(),
    Arc::clone(&hook) as Arc<dyn BarePlatHook>,
    CoreId(0),
  )
  .expect("bare driver");

  let sock = driver
    .sock_open(Domain::V4, SockType::Stream, &SockCfg::new())
    .and_then(|unbound| driver.sock_adopt(unbound))
    .expect("open socket");

  let waker = Waker::noop().clone();
  let mut cx = Context::from_waker(&waker);
  let fut = Box::pin(driver.sock_close(sock));
  let res = drive_and_repoll(
    fut,
    || {
      driver.flush_submit().expect("flush");
      let mut item = [BareSubmitItem::EMPTY; 4];
      let drained = driver.drain_net_submit_li(&mut item);
      assert_eq!(drained, 2);
      assert_eq!(item[0].op, op::SOCK_OPEN);
      assert_eq!(item[1].op, op::SOCK_CLOSE);

      {
        let mut net_done = hook
          .net_done
          .lock()
          .unwrap_or_else(|poison| poison.into_inner());
        net_done.push(BareDoneItem {
          slot_key: item[1].slot_key,
          res: 0,
          flag: 0,
        });
      }
      let _ = driver.submit_wait(Some(Duration::ZERO));
    },
    &mut cx,
  );
  assert!(res.is_ok());

  // Leave a parked waker inside a live slot when dropping `BareDriver`.
  let sock2 = driver
    .sock_open(Domain::V4, SockType::Stream, &SockCfg::new())
    .and_then(|unbound| driver.sock_adopt(unbound))
    .expect("open second socket");
  let live_wakers = Arc::new(AtomicUsize::new(0));
  let parked_waker = counted_waker(&live_wakers);
  let mut parked_cx = Context::from_waker(&parked_waker);
  let mut leaked_fut = Box::pin(driver.sock_close(sock2));
  assert!(leaked_fut.as_mut().poll(&mut parked_cx).is_pending());
  drop(parked_waker);
  assert_eq!(live_wakers.load(Ordering::Relaxed), 1);
  // Leak the future itself so the slot stays `Waiting` across driver teardown.
  forget(leaked_fut);

  let leak_before = slot_leak_cnt();
  drop(driver);
  assert_eq!(slot_leak_cnt(), leak_before + 1);
  assert_eq!(live_wakers.load(Ordering::Relaxed), 0);
}

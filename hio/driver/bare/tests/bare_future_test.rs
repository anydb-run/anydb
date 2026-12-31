//! Re-poll safety tests for `hio_bare` deferred transfer futures (`FsDriver::file_read_at`).

#![cfg(feature = "fs")]

use core::{
  future::Future,
  pin::{Pin, pin},
  sync::atomic::{AtomicBool, AtomicI32, AtomicU64, Ordering},
  task::{Context, Poll, Waker},
  time::Duration,
};
use std::sync::Arc;

use hio_bare::{BareDoneItem, BareDriver, BarePlatHook, BareSubmitItem};
use hio_trait::{CoreId, DriverCfg, FsDriver, IoDriver, OpenOpt, PathView};

struct SingleBlkHook {
  ready: AtomicBool,
  slot_key: AtomicU64,
  res: AtomicI32,
}

impl BarePlatHook for SingleBlkHook {
  fn now_ns(&self) -> u64 {
    0
  }

  fn long_sleep_wfi(&self, _core: CoreId, _until_ns: Option<u64>) {}

  fn ipi_wake(&self, _core: CoreId) {}

  fn reap_blk_done_li(&self, out_li: &mut [BareDoneItem]) -> usize {
    if out_li.is_empty() || !self.ready.swap(false, Ordering::AcqRel) {
      return 0;
    }
    out_li[0] = BareDoneItem {
      slot_key: self.slot_key.load(Ordering::Acquire),
      res: self.res.load(Ordering::Acquire),
      flag: 0,
    };
    1
  }

  fn reap_net_done_li(&self, _out_li: &mut [BareDoneItem]) -> usize {
    0
  }
}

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

fn complete_single_blk(driver: &BareDriver, hook: &SingleBlkHook, res: i32) {
  driver.flush_submit().expect("flush");
  let mut item = [BareSubmitItem::EMPTY; 2];
  assert_eq!(driver.drain_blk_submit_li(&mut item), 1);
  hook.slot_key.store(item[0].slot_key, Ordering::Release);
  hook.res.store(res, Ordering::Release);
  hook.ready.store(true, Ordering::Release);
  let _ = driver.submit_wait(Some(Duration::ZERO));
}

#[test]
fn bare_buf_future_repoll_after_ready_stays_pending() {
  let hook = Arc::new(SingleBlkHook {
    ready: AtomicBool::new(false),
    slot_key: AtomicU64::new(0),
    res: AtomicI32::new(0),
  });
  let (driver, _wake) = BareDriver::with_shared_hook(
    &DriverCfg::new(),
    Arc::clone(&hook) as Arc<dyn BarePlatHook>,
    CoreId(0),
  )
  .expect("bare driver");
  let waker = Waker::noop().clone();
  let mut cx = Context::from_waker(&waker);

  let mut open_fut =
    pin!(driver.file_open(PathView::new(b"/repoll"), OpenOpt::new().with_read(true)));
  assert!(open_fut.as_mut().poll(&mut cx).is_pending());
  complete_single_blk(&driver, &hook, 7);
  let file = match open_fut.as_mut().poll(&mut cx) {
    Poll::Ready(res) => res.expect("open ok"),
    Poll::Pending => panic!("expected open completion"),
  };

  let read_fut = Box::pin(driver.file_read_at(&file, vec![0_u8; 16], 0));
  let (res, out_buf) =
    drive_and_repoll(read_fut, || complete_single_blk(&driver, &hook, 4), &mut cx);
  assert_eq!(res.expect("read ok"), 4);
  assert_eq!(out_buf.len(), 4);
}

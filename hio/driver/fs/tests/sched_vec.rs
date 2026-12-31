//! Tests for cross-platform `IoSched` user-space I/O priority scheduler and
//! vectored file operations (`File::readv_at` / `File::writev_at`).

use core::{
  cell::RefCell,
  future::Future,
  num::{NonZeroU32, NonZeroU64},
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::{path::Path, rc::Rc};

use hio_exec::{CoreContext, Executor, JoinHandle, join, spawn_local};
use hio_fs::{IoClass, IoClassCfg, IoOpKind, IoSched, OpenOpt};
use hio_mock::MockDriver;
use hio_trait::DriverCfg;

/// Builds a scheduler config with a known non-zero share.
fn cfg(share: u32, base_cost: u64, read_unit: u64, write_unit: u64) -> IoClassCfg {
  IoClassCfg::new(
    NonZeroU32::new(share).expect("test share is non-zero"),
    base_cost,
    read_unit,
    write_unit,
  )
}

/// Non-zero scheduler budget used by the tests.
fn budget(v: u64) -> NonZeroU64 {
  NonZeroU64::new(v).unwrap()
}

/// Non-zero fair share used by the tests.
fn share(v: u32) -> NonZeroU32 {
  NonZeroU32::new(v).unwrap()
}

#[track_caller]
fn join_ok(jh: JoinHandle<()>) {
  let mut jh = pin!(jh);
  let mut cx = Context::from_waker(Waker::noop());
  assert!(matches!(jh.as_mut().poll(&mut cx), Poll::Ready(Ok(()))));
}

/// Class tag recorded by the contention tests.
const TAG_LATENCY: u8 = 0;
const TAG_BACKGROUND: u8 = 1;

#[test]
fn io_sched_latency_class_bypasses_queued_background_write() {
  let ctx = CoreContext::with_now_ns(0);
  let _enter = ctx.enter();

  let sched = Rc::new(IoSched::new(budget(8192)));
  sched.set_share(IoClass::LATENCY, share(1000));
  sched.set_share(IoClass::BACKGROUND, share(100));
  assert_eq!(sched.share(IoClass::LATENCY), 1000);

  // Saturate the budget so subsequent requests must wait.
  let order = Rc::new(RefCell::new(Vec::new()));

  let bg1 = spawn_local({
    let sched = Rc::clone(&sched);
    let order = Rc::clone(&order);
    async move {
      let p = sched
        .acquire(IoClass::BACKGROUND, IoOpKind::Write, 4096)
        .await;
      order.borrow_mut().push("bg1");
      drop(p);
    }
  });
  let bg2 = spawn_local({
    let sched = Rc::clone(&sched);
    let order = Rc::clone(&order);
    async move {
      let p = sched
        .acquire(IoClass::BACKGROUND, IoOpKind::Write, 4096)
        .await;
      order.borrow_mut().push("bg2");
      drop(p);
    }
  });

  // Hold the whole 8192-unit budget with one streaming read, so every spawned
  // background write (cost 20480) has to queue instead of racing the driver.
  let hold = {
    let mut fut = pin!(sched.acquire(IoClass::STREAMING, IoOpKind::Read, 4096));
    let mut cx = Context::from_waker(Waker::noop());
    match fut.as_mut().poll(&mut cx) {
      Poll::Ready(p) => p,
      Poll::Pending => panic!("initial hold must admit immediately"),
    }
  };
  assert!(sched.inflight_cost() > 0);

  ctx.drive_until_idle();
  // Both bg1 and bg2 should now be waiting behind `hold`.
  assert_eq!(sched.queued_cnt(), 2);

  // Enqueue high-share Latency read after bg1 & bg2; Latency has lower vcost growth and preempts backlog!
  let lat = spawn_local({
    let sched = Rc::clone(&sched);
    let order = Rc::clone(&order);
    async move {
      let p = sched.acquire(IoClass::LATENCY, IoOpKind::Read, 4096).await;
      order.borrow_mut().push("latency");
      drop(p);
    }
  });

  ctx.drive_until_idle();
  assert_eq!(sched.queued_cnt(), 3);

  drop(hold);
  ctx.drive_until_idle();
  join_ok(bg1);
  join_ok(bg2);
  join_ok(lat);

  let recorded = order.borrow();
  assert_eq!(recorded.len(), 3);
  assert_eq!(
    recorded[0], "latency",
    "high-share Latency request must wake ahead of queued Background traffic: {recorded:?}"
  );
}

#[test]
fn idle_background_class_consumes_full_budget() {
  let sched = IoSched::new(budget(500));
  sched.set_class_cfg(IoClass::BACKGROUND, cfg(100, 100, 0, 0));
  let mut cx = Context::from_waker(Waker::noop());

  // Five 100-unit background reads fill the budget with no competitor present.
  let mut permit_li = Vec::with_capacity(5);
  for _ in 0..5 {
    let permit = {
      let mut fut = pin!(sched.acquire(IoClass::BACKGROUND, IoOpKind::Read, 0));
      match fut.as_mut().poll(&mut cx) {
        Poll::Ready(p) => p,
        Poll::Pending => panic!("background read must use idle budget"),
      }
    };
    permit_li.push(permit);
  }
  assert_eq!(sched.inflight_cost(), sched.max_cost());
  assert_eq!(sched.inflight_cost(), 500);
  assert_eq!(sched.queued_cnt(), 0);

  // The next request cannot fit and queues.
  let mut extra = pin!(sched.acquire(IoClass::BACKGROUND, IoOpKind::Read, 0));
  assert!(extra.as_mut().poll(&mut cx).is_pending());
  assert_eq!(sched.queued_cnt(), 1);

  // Releasing one permit lets dispatch grant the queued request and restore a
  // fully used budget.
  drop(permit_li.pop());
  assert_eq!(sched.inflight_cost(), 500);
  assert_eq!(sched.queued_cnt(), 0);
  let permit = match extra.as_mut().poll(&mut cx) {
    Poll::Ready(p) => p,
    Poll::Pending => panic!("queued request must be granted after release"),
  };
  assert_eq!(permit.cost(), 100);

  drop(permit);
  drop(permit_li);
  assert_eq!(sched.inflight_cost(), 0);
}

#[test]
fn latency_share_converges_against_background_write() {
  let ctx = CoreContext::with_now_ns(0);
  let _enter = ctx.enter();

  // One 100-unit permit at a time, so grant order is exactly scheduler order.
  let sched = Rc::new(IoSched::new(budget(100)));
  sched.set_class_cfg(IoClass::LATENCY, cfg(600, 100, 0, 0));
  sched.set_class_cfg(IoClass::BACKGROUND, cfg(300, 100, 0, 0));
  sched.set_class_cfg(IoClass::STREAMING, cfg(1000, 100, 0, 0));

  // Hold the whole budget so every workload request has to queue.
  let hold = {
    let mut fut = pin!(sched.acquire(IoClass::STREAMING, IoOpKind::Read, 0));
    let mut cx = Context::from_waker(Waker::noop());
    match fut.as_mut().poll(&mut cx) {
      Poll::Ready(p) => p,
      Poll::Pending => panic!("hold must admit immediately"),
    }
  };

  let order = Rc::new(RefCell::new(Vec::with_capacity(120)));
  let mut handle_li = Vec::with_capacity(120);
  for _ in 0..80 {
    let sched = Rc::clone(&sched);
    let order = Rc::clone(&order);
    handle_li.push(spawn_local(async move {
      let permit = sched.acquire(IoClass::LATENCY, IoOpKind::Read, 0).await;
      order.borrow_mut().push(TAG_LATENCY);
      drop(permit);
    }));
  }
  for _ in 0..40 {
    let sched = Rc::clone(&sched);
    let order = Rc::clone(&order);
    handle_li.push(spawn_local(async move {
      let permit = sched.acquire(IoClass::BACKGROUND, IoOpKind::Write, 0).await;
      order.borrow_mut().push(TAG_BACKGROUND);
      drop(permit);
    }));
  }

  ctx.drive_until_idle();
  assert_eq!(sched.queued_cnt(), 120);

  drop(hold);
  ctx.drive_until_idle();
  for handle in handle_li {
    join_ok(handle);
  }

  let order = order.borrow();
  assert_eq!(order.len(), 120);
  // Shares 600:300 mean latency must be served in a 2:1 ratio to background
  // writes at every prefix of the run, never merely on average.
  let (mut lat_n, mut bg_n) = (0_usize, 0_usize);
  for &tag in order.iter() {
    if tag == TAG_LATENCY {
      lat_n += 1;
    } else {
      bg_n += 1;
    }
    assert!(
      lat_n + 1 >= 2 * bg_n,
      "latency lagged its 2:1 share at ({lat_n} vs {bg_n}): {order:?}"
    );
  }
  assert_eq!((lat_n, bg_n), (80, 40));
}

#[test]
fn queued_permit_drop_unlinks_and_preserves_fifo_grant() {
  let sched = IoSched::new(budget(100));
  sched.set_class_cfg(IoClass::LATENCY, cfg(1000, 100, 0, 0));
  sched.set_class_cfg(IoClass::STREAMING, cfg(1000, 100, 0, 0));
  let mut cx = Context::from_waker(Waker::noop());

  let hold = {
    let mut fut = pin!(sched.acquire(IoClass::STREAMING, IoOpKind::Read, 0));
    match fut.as_mut().poll(&mut cx) {
      Poll::Ready(p) => p,
      Poll::Pending => panic!("hold must admit immediately"),
    }
  };
  assert_eq!(sched.inflight_cost(), 100);

  let mut first = pin!(sched.acquire(IoClass::LATENCY, IoOpKind::Read, 0));
  // `cancelled` must be dropped mid-test, so it needs its own heap pin.
  let mut cancelled = Box::pin(sched.acquire(IoClass::LATENCY, IoOpKind::Read, 0));
  let mut last = pin!(sched.acquire(IoClass::LATENCY, IoOpKind::Read, 0));
  assert!(first.as_mut().poll(&mut cx).is_pending());
  assert!(cancelled.as_mut().poll(&mut cx).is_pending());
  assert!(last.as_mut().poll(&mut cx).is_pending());
  assert_eq!(sched.queued_cnt(), 3);

  // Cancelling a middle waiter must unlink it without touching inflight cost.
  drop(cancelled);
  assert_eq!(sched.queued_cnt(), 2);
  assert_eq!(sched.inflight_cost(), 100);

  // Releasing the hold grants only the head, keeping the remaining waiter queued.
  drop(hold);
  assert_eq!(sched.inflight_cost(), 100);
  assert_eq!(sched.queued_cnt(), 1);
  assert!(last.as_mut().poll(&mut cx).is_pending());

  let first_permit = match first.as_mut().poll(&mut cx) {
    Poll::Ready(p) => p,
    Poll::Pending => panic!("head waiter must be granted after release"),
  };
  assert_eq!(first_permit.cost(), 100);
  assert_eq!(sched.queued_cnt(), 1);

  // Dropping the granted permit frees the budget for the surviving tail waiter.
  drop(first_permit);
  assert_eq!(sched.inflight_cost(), 100);
  assert_eq!(sched.queued_cnt(), 0);
  let last_permit = match last.as_mut().poll(&mut cx) {
    Poll::Ready(p) => p,
    Poll::Pending => panic!("tail waiter must follow the cancelled middle"),
  };
  drop(last_permit);
  assert_eq!(sched.inflight_cost(), 0);
}

/// A fully idle gap (no class queued, nothing in flight) must clear fair-share
/// debt, so a later `Latency` request does not keep paying for an old busy window.
#[test]
fn idle_window_resets_virtual_cost_for_latency() {
  let sched = IoSched::new(budget(100));
  sched.set_class_cfg(IoClass::LATENCY, cfg(100, 100, 0, 0));
  sched.set_class_cfg(IoClass::STREAMING, cfg(100, 100, 0, 0));
  sched.set_class_cfg(IoClass::BACKGROUND, cfg(100, 100, 0, 0));
  let mut cx = Context::from_waker(Waker::noop());

  // Busy window: hold the whole budget, then serve two queued Latency requests.
  // Each grant charges Latency virtual cost while the class stays active.
  let hold = {
    let mut fut = pin!(sched.acquire(IoClass::LATENCY, IoOpKind::Read, 0));
    match fut.as_mut().poll(&mut cx) {
      Poll::Ready(p) => p,
      Poll::Pending => panic!("hold must admit immediately"),
    }
  };
  let mut first = pin!(sched.acquire(IoClass::LATENCY, IoOpKind::Read, 0));
  let mut second = pin!(sched.acquire(IoClass::LATENCY, IoOpKind::Read, 0));
  assert!(first.as_mut().poll(&mut cx).is_pending());
  assert!(second.as_mut().poll(&mut cx).is_pending());
  assert_eq!(sched.queued_cnt(), 2);

  drop(hold);
  let first_permit = match first.as_mut().poll(&mut cx) {
    Poll::Ready(p) => p,
    Poll::Pending => panic!("head waiter must be granted after release"),
  };
  drop(first_permit);
  let second_permit = match second.as_mut().poll(&mut cx) {
    Poll::Ready(p) => p,
    Poll::Pending => panic!("tail waiter must be granted after release"),
  };
  drop(second_permit);
  // Fully idle again: no permit, no queued waiter, no active class.
  assert_eq!(sched.inflight_cost(), 0);
  assert_eq!(sched.queued_cnt(), 0);

  // Fresh window: Background queues before Latency. With the stale Latency debt
  // cleared by the idle gap, the zero-cost tie must favour Latency (index 0);
  // keeping the old debt would grant the queued Background request first.
  let hold = {
    let mut fut = pin!(sched.acquire(IoClass::STREAMING, IoOpKind::Read, 0));
    match fut.as_mut().poll(&mut cx) {
      Poll::Ready(p) => p,
      Poll::Pending => panic!("fresh hold must admit immediately"),
    }
  };
  let mut bg = pin!(sched.acquire(IoClass::BACKGROUND, IoOpKind::Read, 0));
  let mut lat = pin!(sched.acquire(IoClass::LATENCY, IoOpKind::Read, 0));
  assert!(bg.as_mut().poll(&mut cx).is_pending());
  assert!(lat.as_mut().poll(&mut cx).is_pending());

  drop(hold);
  assert!(
    bg.as_mut().poll(&mut cx).is_pending(),
    "stale Latency debt must not outrank the high-priority class after an idle gap"
  );
  let lat_permit = match lat.as_mut().poll(&mut cx) {
    Poll::Ready(p) => p,
    Poll::Pending => panic!("Latency must win the zero-cost tie after an idle window"),
  };
  drop(lat_permit);
  assert!(matches!(bg.as_mut().poll(&mut cx), Poll::Ready(_)));
}

#[test]
fn vectored_write_and_read_on_mock_and_io_sched() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::default()).expect("mock driver");
  let exec = Executor::new(Rc::clone(&driver));

  let path = Path::new("/hio_fs_sched_vec_test.bin");
  exec.block_on(async move {
    let sched = IoSched::with_default();
    let file = OpenOpt::new(Rc::clone(&driver))
      .read(true)
      .write(true)
      .create(true)
      .truncate(true)
      .open(path)
      .await
      .expect("open mock file");

    let part_li = vec![
      b"hello-".to_vec(),
      b"vectored-".to_vec(),
      b"world!".to_vec(),
    ];
    let (res, _part_li) = sched.writev_at(IoClass::STREAMING, &file, part_li, 0).await;
    assert_eq!(res.expect("writev_at"), 21);

    let out_part_li = vec![vec![0u8; 6], vec![0u8; 9], vec![0u8; 6]];
    let (res, out_part_li) = sched
      .readv_at(IoClass::LATENCY, &file, out_part_li, 0)
      .await;
    assert_eq!(res.expect("readv_at"), 21);
    assert_eq!(&out_part_li[0], b"hello-");
    assert_eq!(&out_part_li[1], b"vectored-");
    assert_eq!(&out_part_li[2], b"world!");

    file.close().await.expect("close");
  });
}

/// `IoSched::write_at` must borrow the file shared, exactly like `read_at`,
/// `readv_at` and `writev_at`: two scheduled writes at distinct offsets can be
/// in flight in one `join`, and the second one extends the file on its own gap.
#[test]
fn write_at_and_read_at_share_the_file() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::default()).expect("mock driver");
  let exec = Executor::new(Rc::clone(&driver));

  let path = Path::new("/hio_fs_sched_write_at_test.bin");
  exec.block_on(async move {
    let sched = IoSched::with_default();
    let file = OpenOpt::new(Rc::clone(&driver))
      .read(true)
      .write(true)
      .create(true)
      .truncate(true)
      .open(path)
      .await
      .expect("open mock file");

    // Both futures hold `&file`, so this only compiles while the receiver is shared.
    let (head, tail) = join(
      sched.write_at(IoClass::STREAMING, &file, b"aa".to_vec(), 0),
      sched.write_at(IoClass::LATENCY, &file, b"bb".to_vec(), 8),
    )
    .await;
    assert_eq!(head.0.expect("write_at head"), 2);
    assert_eq!(tail.0.expect("write_at tail"), 2);

    let (res, out) = sched
      .read_at(IoClass::LATENCY, &file, vec![0_u8; 10], 0)
      .await;
    assert_eq!(res.expect("read_at"), 10);
    assert_eq!(
      &out[..2],
      b"aa",
      "head write must stay at offset 0: {out:?}"
    );
    assert_eq!(&out[2..8], [0; 6], "gap must stay untouched: {out:?}");
    assert_eq!(
      &out[8..],
      b"bb",
      "tail write must stay at offset 8: {out:?}"
    );

    file.close().await.expect("close");
  });
}

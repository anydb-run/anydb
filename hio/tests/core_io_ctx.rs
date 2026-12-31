#![cfg(all(feature = "fs", feature = "net", not(target_os = "none")))]

use core::{num::NonZeroU32, task::Poll};
use std::{
  pin::pin,
  rc::Rc,
  task::{Context, Waker},
};

use hio::{
  CoreIoCtxCfg, RuntimeBuilder, current_io_ctx, current_net_core,
  fs::{IoClass, IoClassCfg, IoOpKind},
  try_current_io_ctx,
};

#[test]
fn eight_consumers_share_one_core_io_ctx() {
  let cfg = CoreIoCtxCfg::new().with_sched_max_cost(1024);
  let rt = RuntimeBuilder::new().io_ctx_cfg(cfg).build().unwrap();
  rt.block_on(async {
    let base = current_io_ctx();
    let net_base = current_net_core();
    let ctx_li: Vec<_> = (0..8).map(|_| current_io_ctx()).collect();
    for ctx in &ctx_li {
      assert!(ctx.ptr_eq(&base));
      assert!(Rc::ptr_eq(ctx.driver(), base.driver()));
      assert!(Rc::ptr_eq(ctx.io_sched(), base.io_sched()));
      assert!(Rc::ptr_eq(ctx.net_core().driver_rc(), net_base.driver_rc()));
    }
    assert_eq!(base.io_sched().max_cost(), 1024);
    assert_eq!(base.io_sched().inflight_cost(), 0);
  });
  assert!(try_current_io_ctx().is_none());
}

#[test]
fn distinct_cores_do_not_share_core_io_ctx() {
  let rt_main = RuntimeBuilder::new()
    .io_ctx_cfg(CoreIoCtxCfg::new().with_sched_max_cost(512))
    .build()
    .unwrap();
  let (a1, a2) = rt_main.block_on(async {
    let ctx1 = current_io_ctx();
    let addr1 = Rc::as_ptr(ctx1.io_sched()) as usize;
    assert_eq!(ctx1.io_sched().max_cost(), 512);
    let addr2 = rt_main
      .spawn_blocking(|| {
        let rt2 = RuntimeBuilder::new()
          .io_ctx_cfg(CoreIoCtxCfg::new().with_sched_max_cost(768))
          .build()
          .unwrap();
        rt2.block_on(async {
          let ctx2 = current_io_ctx();
          let addr = Rc::as_ptr(ctx2.io_sched()) as usize;
          assert_eq!(ctx2.io_sched().max_cost(), 768);
          addr
        })
      })
      .await
      .unwrap();
    (addr1, addr2)
  });
  assert_ne!(a1, a2);
}

#[test]
fn classes_share_hard_budget_and_cancel_returns_quota() {
  let unit_cfg = IoClassCfg::new(NonZeroU32::new(100).unwrap(), 0, 1, 1);
  let cfg = CoreIoCtxCfg::new()
    .with_sched_max_cost(100)
    .with_class_cfg(IoClass::LATENCY, unit_cfg)
    .with_class_cfg(IoClass::STREAMING, unit_cfg)
    .with_class_cfg(IoClass::BACKGROUND, unit_cfg);
  let rt = RuntimeBuilder::new().io_ctx_cfg(cfg).build().unwrap();
  rt.block_on(async {
    let ctx = current_io_ctx();
    let sched = ctx.io_sched();
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);

    let p_lat = {
      let mut fut = pin!(ctx.acquire_io(IoClass::LATENCY, IoOpKind::Read, 40));
      match fut.as_mut().poll(&mut cx) {
        Poll::Ready(p) => p,
        Poll::Pending => panic!("latency 40 must fit in 100"),
      }
    };
    let p_str = {
      let mut fut = pin!(ctx.acquire_io(IoClass::STREAMING, IoOpKind::Write, 50));
      match fut.as_mut().poll(&mut cx) {
        Poll::Ready(p) => p,
        Poll::Pending => panic!("streaming 50 must fit in remaining 60"),
      }
    };
    assert_eq!(sched.inflight_cost(), 90);

    // Background 20 exceeds hard ceiling 100 and must queue.
    let mut bg_fut = Box::pin(ctx.acquire_io(IoClass::BACKGROUND, IoOpKind::Read, 20));
    assert!(matches!(bg_fut.as_mut().poll(&mut cx), Poll::Pending));
    assert_eq!(sched.inflight_cost(), 90);
    assert_eq!(sched.queued_cnt(), 1);

    // Cancel pending background waiter; queue must drain without leaking quota.
    drop(bg_fut);
    assert_eq!(sched.queued_cnt(), 0);
    assert_eq!(sched.inflight_cost(), 90);

    // Drop active permits; full 100 quota must return to zero in flight.
    drop(p_str);
    assert_eq!(sched.inflight_cost(), 40);
    drop(p_lat);
    assert_eq!(sched.inflight_cost(), 0);

    // Full budget is immediately reusable.
    let p_full = ctx
      .acquire_io(IoClass::BACKGROUND, IoOpKind::Write, 100)
      .await;
    assert_eq!(sched.inflight_cost(), 100);
    drop(p_full);
    assert_eq!(sched.inflight_cost(), 0);
  });
}

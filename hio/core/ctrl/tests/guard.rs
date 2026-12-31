//! Edge-case tests for `Guarded`.

use core::{
  cell::Cell,
  future::{Future, pending},
  pin::{Pin, pin},
  task::{Context, Poll, Waker},
  time::Duration,
};
use std::{rc::Rc, time::Instant};

use hio_ctrl::{Guarded, GuardedOut, now_instant};
use hio_exec::{CoreContext, Executor, now_instant as exec_now_instant, sleep, spawn_local};
use hio_mock::MockDriver;
use hio_sync::AbortSource;
use hio_trait::DriverCfg;

/// Future that stays pending and counts how often it was polled.
struct CountingPending<'a>(&'a Cell<usize>);

impl Future for CountingPending<'_> {
  type Output = ();

  fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
    self.0.set(self.0.get() + 1);
    Poll::Pending
  }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
  Statement,
  Transaction,
}

#[test]
fn guarded_reports_done_abort_and_expired_on_mock_clock() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(async move {
    // 1. A ready inner future wins over both signals.
    let src = AbortSource::new();
    let token = src.token();
    let out = Guarded::tagged(
      async { 7 },
      Some(&token),
      Some((Instant::now() + Duration::from_secs(10), Kind::Statement)),
    )
    .await;
    assert_eq!(out, GuardedOut::Done(7));

    // 2. An already-aborted token is reported after one poll of the inner future.
    src.abort();
    let poll_cnt = Cell::new(0);
    let out = Guarded::new(CountingPending(&poll_cnt), Some(&token), None).await;
    assert_eq!(out, GuardedOut::Aborted);
    assert_eq!(poll_cnt.get(), 1);

    // 3. An elapsed deadline reports its tag.
    let src = AbortSource::new();
    let token = src.token();
    let out = Guarded::tagged(
      CountingPending(&poll_cnt),
      Some(&token),
      Some((Instant::now() - Duration::from_millis(1), Kind::Transaction)),
    )
    .await;
    assert_eq!(out, GuardedOut::Expired(Kind::Transaction));
    assert_eq!(poll_cnt.get(), 2);

    // 4. An abort while pending stops the race without waiting for the deadline.
    let src = Rc::new(AbortSource::new());
    let token = src.token();
    let src_wake = Rc::clone(&src);
    let cancel_task = spawn_local(async move {
      sleep(Duration::from_millis(10)).await;
      src_wake.abort();
    });
    let out = Guarded::tagged(
      CountingPending(&poll_cnt),
      Some(&token),
      Some((Instant::now() + Duration::from_secs(10), Kind::Statement)),
    )
    .await;
    assert_eq!(out, GuardedOut::Aborted);
    cancel_task.await.expect("cancel task");

    // 5. The deadline elapses while the inner future stays pending.
    let src = AbortSource::new();
    let token = src.token();
    let out = Guarded::tagged(
      CountingPending(&poll_cnt),
      Some(&token),
      Some((Instant::now() + Duration::from_millis(10), Kind::Statement)),
    )
    .await;
    assert_eq!(out, GuardedOut::Expired(Kind::Statement));
    assert!(poll_cnt.get() >= 5);

    // 6. Without any signal the race is the inner future itself.
    let out = Guarded::new(async { 1 }, None, None).await;
    assert_eq!(out, GuardedOut::Done(1));
  });
}

/// Future that flips from `Pending` to `Ready` once `ready` becomes true.
struct FlagReady<'a>(&'a Cell<bool>);

impl Future for FlagReady<'_> {
  type Output = u32;

  fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<u32> {
    if self.0.get() {
      Poll::Ready(42)
    } else {
      Poll::Pending
    }
  }
}

#[test]
fn now_instant_matches_executor_anchor() {
  let ctx = CoreContext::with_now_ns(0);
  let _guard = ctx.enter();
  let base = now_instant();
  assert_eq!(base, exec_now_instant());

  ctx.advance_time(5_000_000);
  let moved = now_instant();
  assert_eq!(moved, exec_now_instant());
  assert_eq!(moved.duration_since(base), Duration::from_millis(5));
}

#[test]
fn guarded_new_elapsed_and_abort_wins_over_expired_and_deregisters_timer() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(async move {
    // 1. Untagged `Guarded::new` with an already-elapsed deadline returns `Expired(())`.
    let out = Guarded::new(
      pending::<()>(),
      None,
      Some(Instant::now() - Duration::from_millis(1)),
    )
    .await;
    assert_eq!(out, GuardedOut::Expired(()));

    // 2. When both abort token is aborted and deadline is already elapsed, `Aborted` wins.
    let src = AbortSource::new();
    let token = src.token();
    src.abort();
    let poll_cnt = Cell::new(0);
    let out = Guarded::tagged(
      CountingPending(&poll_cnt),
      Some(&token),
      Some((Instant::now() - Duration::from_millis(1), Kind::Transaction)),
    )
    .await;
    assert_eq!(out, GuardedOut::Aborted);
    assert_eq!(poll_cnt.get(), 1);
  });

  // 3. After `Guarded` finishes via `Done`, `Aborted`, or `Expired`, the timer wheel has no armed node
  //    even before `Guarded` is dropped.
  let ctx = CoreContext::new();
  let _guard = ctx.enter();
  ctx.set_clock_anchor(Instant::now(), ctx.now_ns());
  let mut cx = Context::from_waker(Waker::noop());

  // 3a. Ready inner future deregisters the armed timer immediately.
  {
    let ready_flag = Cell::new(false);
    let mut g_done = pin!(Guarded::new(
      FlagReady(&ready_flag),
      None,
      Some(Instant::now() + Duration::from_secs(10)),
    ));
    assert!(g_done.as_mut().poll(&mut cx).is_pending());
    assert!(
      ctx.next_deadline_ns().is_some(),
      "timer must be armed while pending"
    );
    ready_flag.set(true);
    assert_eq!(
      g_done.as_mut().poll(&mut cx),
      Poll::Ready(GuardedOut::Done(42))
    );
    assert!(
      ctx.next_deadline_ns().is_none(),
      "timer node must be empty immediately after Done"
    );
  }

  // 3b. Ready abort signal deregisters the armed timer immediately.
  {
    let src = AbortSource::new();
    let token = src.token();
    let mut g_abort = pin!(Guarded::new(
      pending::<()>(),
      Some(&token),
      Some(Instant::now() + Duration::from_secs(10)),
    ));
    assert!(g_abort.as_mut().poll(&mut cx).is_pending());
    assert!(
      ctx.next_deadline_ns().is_some(),
      "timer must be armed while pending"
    );
    src.abort();
    assert_eq!(
      g_abort.as_mut().poll(&mut cx),
      Poll::Ready(GuardedOut::Aborted)
    );
    assert!(
      ctx.next_deadline_ns().is_none(),
      "timer node must be empty immediately after Aborted"
    );
  }

  // 3c. Expired timer leaves the wheel empty.
  let mut g_exp = pin!(Guarded::new(
    pending::<()>(),
    None,
    Some(Instant::now() + Duration::from_millis(5)),
  ));
  assert!(g_exp.as_mut().poll(&mut cx).is_pending());
  let deadline = ctx.next_deadline_ns().expect("timer must be armed");
  ctx.advance_time(deadline.saturating_add(10_000_000));
  assert_eq!(
    g_exp.as_mut().poll(&mut cx),
    Poll::Ready(GuardedOut::Expired(()))
  );
  assert!(
    ctx.next_deadline_ns().is_none(),
    "timer node must be empty after Expired"
  );
}

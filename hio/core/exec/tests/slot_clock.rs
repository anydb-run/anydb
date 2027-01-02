//! Tests for `TimerSlot`, monotonic/wall clocks and post-park `WakeHook`.

use std::{
  cell::Cell,
  future::poll_fn,
  pin::pin,
  rc::Rc,
  task::{Context, Poll, Waker},
  thread::sleep as thread_sleep,
  time::{Duration, Instant},
};

use hio_exec::{
  CoreContext, Deadline, ExecError, Executor, TimerSlot, WakeHookId, now_instant, now_ms, now_ns,
  register_wake_hook, reset_wall_clock, set_wall_clock_us, sleep, try_cached_now_instant,
  try_cached_now_ms, try_cached_now_ns, try_now_instant, try_now_ms, try_now_ns,
  try_register_wake_hook, try_reset_wall_clock, try_set_wall_clock_us, try_wall_clock_ms,
  try_wall_clock_us, unregister_wake_hook, wall_clock_ms, wall_clock_us,
};
use hio_mock::MockDriver;
use hio_trait::{Clock, DriverCfg};

#[test]
fn free_clock_and_wake_hook_fail_without_entered_context() {
  assert_eq!(try_now_ns(), Err(ExecError::NoExecutor));
  assert_eq!(try_now_ms(), Err(ExecError::NoExecutor));
  assert_eq!(try_now_instant(), Err(ExecError::NoExecutor));
  assert_eq!(try_cached_now_ns(), None);
  assert_eq!(try_cached_now_ms(), None);
  assert_eq!(try_cached_now_instant(), None);
  assert_eq!(try_wall_clock_us(), Err(ExecError::NoExecutor));
  assert_eq!(try_wall_clock_ms(), Err(ExecError::NoExecutor));
  assert_eq!(try_set_wall_clock_us(100), Err(ExecError::NoExecutor));
  assert_eq!(try_reset_wall_clock(), Err(ExecError::NoExecutor));
  assert_eq!(
    try_register_wake_hook(Rc::new(|| {})),
    Err(ExecError::NoExecutor)
  );
}

#[test]
fn now_instant_follows_virtual_clock_and_installed_anchor() {
  let ctx = CoreContext::with_now_ns(0);
  let _enter = ctx.enter();
  let base = try_now_instant().expect("entered context");

  ctx.advance_time(12_000_000);
  let moved = try_now_instant().expect("entered context");
  assert_eq!(moved.duration_since(base), Duration::from_millis(12));
  assert_eq!(now_instant(), moved);

  let anchor = Instant::now();
  ctx.set_clock_anchor(anchor, 0);
  assert_eq!(
    try_now_instant().expect("entered context"),
    anchor + Duration::from_millis(12)
  );
  ctx.advance_time(20_000_000);
  assert_eq!(
    try_now_instant().expect("entered context"),
    anchor + Duration::from_millis(20)
  );
}

#[test]
fn now_instant_stays_monotonic_across_executor_exit() {
  let ctx = CoreContext::with_now_ns(0);
  let _enter = ctx.enter();
  let first = now_instant();

  // Virtual time jumps far into the future before the context is left.
  ctx.advance_time(5_000_000_000);
  let inside = now_instant();
  assert_eq!(inside.duration_since(first), Duration::from_secs(5));

  drop(_enter);
  thread_sleep(Duration::from_millis(5));
  let outside = now_instant();
  assert!(outside >= inside);
  assert!(outside.duration_since(inside) >= Duration::from_millis(5));

  // Repeated off-executor readings keep advancing monotonically.
  let later = now_instant();
  assert!(later >= outside);
}

#[test]
fn timer_slot_rearm_noop_and_cancel_semantics() {
  let ctx = CoreContext::with_now_ns(0);
  let _enter = ctx.enter();

  let mut slot = pin!(TimerSlot::new());
  assert!(!slot.is_armed());
  let mut noop_cx = Context::from_waker(Waker::noop());
  assert_eq!(slot.as_mut().poll_elapsed(&mut noop_cx), Poll::Pending);

  // First arm transitions Pending; identical rearm stays Pending without touching wheel.
  assert!(slot.as_mut().rearm(Deadline::Ns(20_000_000)));
  assert!(!slot.as_mut().rearm(Deadline::Ns(20_000_000)));
  assert_eq!(slot.deadline_ns(), Some(20_000_000));
  assert_eq!(slot.as_mut().poll_elapsed(&mut noop_cx), Poll::Pending);
  assert_eq!(ctx.next_deadline_ns(), Some(20_000_000));

  // Linked identical rearm is a no-op returning false.
  assert!(!slot.as_mut().rearm(Deadline::Ns(20_000_000)));
  assert_eq!(ctx.next_deadline_ns(), Some(20_000_000));

  // Rearm to later deadline unlinks old and updates wheel upon poll.
  assert!(slot.as_mut().rearm(Deadline::Ns(50_000_000)));
  assert_eq!(ctx.next_deadline_ns(), None);
  assert_eq!(slot.as_mut().poll_elapsed(&mut noop_cx), Poll::Pending);
  assert_eq!(ctx.next_deadline_ns(), Some(50_000_000));

  // Advance past old deadline (20ms) -- must not fire.
  ctx.advance_time(30_000_000);
  assert_eq!(slot.as_mut().poll_elapsed(&mut noop_cx), Poll::Pending);

  // Advance to 50ms -- fires once and returns to Disarmed.
  ctx.advance_time(50_000_000);
  assert_eq!(slot.as_mut().poll_elapsed(&mut noop_cx), Poll::Ready(()));
  assert!(!slot.is_armed());
  assert_eq!(slot.as_mut().poll_elapsed(&mut noop_cx), Poll::Pending);

  // Relative rearm + explicit disarm cleanup.
  assert!(slot.as_mut().rearm_after(Duration::from_millis(10)));
  assert_eq!(slot.deadline_ns(), Some(60_000_000));
  assert_eq!(slot.as_mut().poll_elapsed(&mut noop_cx), Poll::Pending);
  assert!(slot.as_mut().disarm());
  assert!(!slot.as_mut().disarm());
  assert_eq!(ctx.next_deadline_ns(), None);
}

#[test]
fn monotonic_and_lazy_wall_clock_cache() {
  let ctx = CoreContext::with_now_ns(0);
  let _enter = ctx.enter();

  ctx.advance_time(12_000_000);
  assert_eq!(now_ns(), 12_000_000);
  assert_eq!(now_ms(), 12);
  assert!(!ctx.is_wall_pinned());

  set_wall_clock_us(5_000_000);
  assert!(ctx.is_wall_pinned());
  assert_eq!(wall_clock_us(), 5_000_000);
  assert_eq!(wall_clock_ms(), 5_000);

  // Within 1 second window: advances monotonically at zero host clock calls.
  ctx.advance_time(262_000_000);
  assert_eq!(wall_clock_us(), 5_250_000);
  assert_eq!(wall_clock_ms(), 5_250);

  // Past 1 second threshold: an explicit pin keeps advancing without resetting to host time.
  ctx.advance_time(1_500_000_000);
  assert_eq!(wall_clock_us(), 6_488_000);

  // Clearing the pin restores automatic host-clock calibration and 1s resync.
  reset_wall_clock();
  assert!(!ctx.is_wall_pinned());
  #[cfg(not(miri))]
  {
    let host_us = wall_clock_us();
    assert!(host_us > 1_000_000_000_000);
    ctx.advance_time(2_000_000_000);
    assert_eq!(wall_clock_us(), host_us + 500_000);
    ctx.advance_time(2_600_000_000);
    assert_ne!(wall_clock_us(), host_us + 1_100_000);
  }
}

#[test]
fn wake_hook_preserves_tickless_and_runs_after_park() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  let exec = Executor::with_driver_clock(driver);

  let runs = Rc::new(Cell::new(0_u32));
  let runs_clone = Rc::clone(&runs);
  let id_slot: Rc<Cell<Option<WakeHookId>>> = Rc::new(Cell::new(None));
  let id_for_hook = Rc::clone(&id_slot);

  exec.block_on(async move {
    let hook_id = register_wake_hook(Rc::new(move || {
      runs_clone.set(runs_clone.get() + 1);
      if let Some(id) = id_for_hook.get() {
        unregister_wake_hook(id);
      }
    }));
    id_slot.set(Some(hook_id));

    // A pure WakeHook never introduces a timer deadline on its own.
    // Sleep 2ms causes executor to park in submit_wait and advance clock -> wakes up once -> hook fires once and unregisters itself.
    let before = runs.get();
    assert_eq!(before, 0);
    sleep(Duration::from_millis(2)).await;
    assert_eq!(runs.get(), 1);

    // Subsequent park does not invoke the unregistered hook.
    sleep(Duration::from_millis(2)).await;
    assert_eq!(runs.get(), 1);
  });
}

#[test]
fn executor_marks_wall_clock_stale_after_park() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  let exec = Executor::with_driver_clock(driver);

  exec.block_on(async {
    set_wall_clock_us(42_000);
    assert_eq!(wall_clock_us(), 42_000);

    // Yielding without parking keeps cached wall clock.
    let mut yielded = false;
    poll_fn(|cx| {
      if !yielded {
        yielded = true;
        cx.waker().wake_by_ref();
        Poll::Pending
      } else {
        Poll::Ready(())
      }
    })
    .await;
    assert_eq!(wall_clock_us(), 42_000);

    // A short park (< 10ms) keeps extrapolating from the cached wall clock.
    sleep(Duration::from_millis(2)).await;
    assert_eq!(wall_clock_us(), 44_000);

    // Crossing the 1s resync interval keeps an explicit pin monotonic until reset.
    sleep(Duration::from_millis(1_050)).await;
    assert_eq!(wall_clock_us(), 1_094_000);

    reset_wall_clock();
    #[cfg(not(miri))]
    assert!(wall_clock_us() > 1_000_000_000_000);
  });
}

#[test]
fn cached_now_instant_and_ms_follow_anchor_and_poll_step() {
  struct ManualClock(Rc<Cell<u64>>);
  impl Clock for ManualClock {
    fn now_ns(&self) -> u64 {
      self.0.get()
    }
  }

  assert_eq!(try_cached_now_ms(), None);
  assert_eq!(try_cached_now_instant(), None);

  let ctx = CoreContext::with_now_ns(1_000_000);
  let anchor = Instant::now();
  ctx.set_clock_anchor(anchor, 1_000_000);
  {
    let _enter = ctx.enter();
    assert_eq!(try_cached_now_ns(), Some(1_000_000));
    assert_eq!(try_cached_now_ms(), Some(1));
    assert_eq!(try_cached_now_instant(), Some(anchor));
    assert_eq!(now_instant(), anchor);

    ctx.advance_time(27_000_000);
    assert_eq!(try_cached_now_ns(), Some(27_000_000));
    assert_eq!(try_cached_now_ms(), Some(27));
    assert_eq!(
      try_cached_now_instant(),
      Some(anchor + Duration::from_millis(26))
    );
    assert_eq!(now_instant(), anchor + Duration::from_millis(26));
  }
  assert_eq!(try_cached_now_ms(), None);
  assert_eq!(try_cached_now_instant(), None);

  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let now = Rc::new(Cell::new(5_000_000_u64));
  let exec = Executor::with_clock(driver, ManualClock(Rc::clone(&now)));
  let step_anchor = Instant::now();
  exec.ctx().set_clock_anchor(step_anchor, 5_000_000);

  now.set(17_000_000);
  exec.poll_step(4).expect("poll step refreshes cache");
  let _enter = exec.enter();
  assert_eq!(try_cached_now_ns(), Some(17_000_000));
  assert_eq!(try_cached_now_ms(), Some(17));
  assert_eq!(
    try_cached_now_instant(),
    Some(step_anchor + Duration::from_millis(12))
  );
}

#[test]
fn clock_overflow_saturates_without_off_exec_fallback() {
  let base_host = Instant::now();
  let ctx = CoreContext::with_now_ns(0);
  // Install an anchor near Instant::MAX by anchoring at `base_host` then
  // stepping `now_ns` by `u64::MAX` via `advance_time`. On Linux/Windows
  // where `Instant` cannot add `u64::MAX` ns or at least exercises large bounds,
  // verify entered clock APIs never return `None` and never fall back to host.
  ctx.set_clock_anchor(base_host, 0);
  {
    let _enter = ctx.enter();
    ctx.advance_time(u64::MAX);
    let exact = try_now_instant().expect("entered context stays exact");
    let cached = try_cached_now_instant().expect("entered context never drops cache");
    assert_eq!(now_instant(), exact);
    assert_eq!(cached, exact);
    assert!(exact >= base_host);
    // An entered context must stay on its anchored saturated reading rather
    // than falling back to host `Instant::now()`.
    assert!(exact > Instant::now() + Duration::from_secs(3600));
  }
  // Exiting synchronizes saturating projected instant without panicking.
  assert!(now_instant() > Instant::now() + Duration::from_secs(3600));
}

#[test]
fn exact_now_instant_refreshes_during_timer_free_loop() {
  struct ManualClock(Rc<Cell<u64>>);
  impl Clock for ManualClock {
    fn now_ns(&self) -> u64 {
      self.0.get()
    }
  }

  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let now = Rc::new(Cell::new(10_000_000_u64));
  let exec = Executor::with_clock(driver, ManualClock(Rc::clone(&now)));
  let anchor = Instant::now();
  exec.ctx().set_clock_anchor(anchor, 10_000_000);

  let seen_cached = Rc::new(Cell::new(None));
  let seen_exact = Rc::new(Cell::new(None));
  let seen_cached_clone = Rc::clone(&seen_cached);
  let seen_exact_clone = Rc::clone(&seen_exact);
  let now_clone = Rc::clone(&now);

  exec.block_on(async move {
    let mut step = 0_u8;
    poll_fn(|cx| {
      step += 1;
      if step == 1 {
        now_clone.set(45_000_000);
        cx.waker().wake_by_ref();
        return Poll::Pending;
      }
      // On turn 2 (< 64 sample stride) in a timer-free loop, cached telemetry
      // may remain at the initial tick while exact `now_instant()` refreshes.
      seen_cached_clone.set(try_cached_now_instant());
      seen_exact_clone.set(Some(now_instant()));
      Poll::Ready(())
    })
    .await;
  });

  assert_eq!(seen_cached.get(), Some(anchor));
  assert_eq!(seen_exact.get(), Some(anchor + Duration::from_millis(35)));
}

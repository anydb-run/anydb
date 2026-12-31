//! Regression and edge-case tests for `0_base_r37b01` (`hio_exec`).

use core::{
  cell::{Cell, RefCell},
  future::poll_fn,
  num::NonZeroU32,
  pin::pin,
  task::{Context, Poll, Waker},
  time::Duration,
};
use std::rc::Rc;

use hio_exec::{
  CoreContext, Executor, RECLAIM_INTERVAL_NS, SchedGroup, WeakReclaim, set_preempt_slice_ns, sleep,
  spawn_local, spawn_local_in, yield_now,
};
use hio_mock::{MockDriver, MockWake};
use hio_trait::{Cap, Clock, DriverCfg, IoDriver, IoResult, ReclaimHook};

struct ManualClock(Rc<Cell<u64>>);

impl Clock for ManualClock {
  fn now_ns(&self) -> u64 {
    self.0.get()
  }
}

struct CountingClock {
  now: Rc<Cell<u64>>,
  calls: Rc<Cell<u64>>,
}

impl Clock for CountingClock {
  fn now_ns(&self) -> u64 {
    self.calls.set(self.calls.get() + 1);
    self.now.get()
  }
}

struct ParkWakeDriver {
  inner: Rc<MockDriver>,
  now: Rc<Cell<u64>>,
  wake_slot: RefCell<Option<Waker>>,
  step_ns: u64,
}

impl IoDriver for ParkWakeDriver {
  type Wake = MockWake;

  const CAP: Cap = MockDriver::CAP;

  fn cap(&self) -> Cap {
    self.inner.cap()
  }

  fn flush_submit(&self) -> IoResult<usize> {
    self.inner.flush_submit()
  }

  fn submit_wait(&self, _timeout: Option<Duration>) -> IoResult<usize> {
    self.now.set(self.now.get().saturating_add(self.step_ns));
    if let Some(waker) = self.wake_slot.borrow_mut().take() {
      waker.wake();
    }
    Ok(1)
  }

  fn reclaim_idle(&self) {
    self.inner.reclaim_idle();
  }

  fn local_wake(&self) -> Self::Wake {
    self.inner.local_wake()
  }
}

struct NoopHook;

impl ReclaimHook for NoopHook {
  fn on_reclaim(&self, _now_ns: u64) {}
}

#[test]
fn single_to_multi_group_wfq_transition_and_back() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::default()).expect("mock driver");
  let exec = Executor::with_driver_clock(driver);
  let g1 = SchedGroup::from_raw(1).expect("group 1");
  let g2 = SchedGroup::from_raw(2).expect("group 2");
  exec.set_group_share(g1, NonZeroU32::new(1000).expect("non-zero"));
  exec.set_group_share(g2, NonZeroU32::new(200).expect("non-zero"));

  let g1_steps = Rc::new(Cell::new(0_u64));
  let g2_steps = Rc::new(Cell::new(0_u64));
  let g0_steps = Rc::new(Cell::new(0_u64));

  let prev_slice = hio_exec::preempt_slice_ns();
  set_preempt_slice_ns(50_000);

  let (s0, s1, s2) = exec.block_on({
    let g1_steps = Rc::clone(&g1_steps);
    let g2_steps = Rc::clone(&g2_steps);
    let g0_steps = Rc::clone(&g0_steps);
    async move {
      // Phase 1: only group 1 is active (single-active-group fast path).
      let j1 = spawn_local_in(g1, {
        let g1_steps = Rc::clone(&g1_steps);
        let g2_steps = Rc::clone(&g2_steps);
        let g0_steps = Rc::clone(&g0_steps);
        async move {
          for _ in 0..8 {
            g1_steps.set(g1_steps.get() + 1);
            yield_now().await;
          }

          // Phase 2: transition 1 -> 2 -> 3 active groups mid-round.
          let j2 = spawn_local_in(g2, {
            let g2_steps = Rc::clone(&g2_steps);
            async move {
              for _ in 0..6 {
                g2_steps.set(g2_steps.get() + 1);
                yield_now().await;
              }
            }
          });
          let j0 = spawn_local({
            let g0_steps = Rc::clone(&g0_steps);
            async move {
              for _ in 0..6 {
                g0_steps.set(g0_steps.get() + 1);
                yield_now().await;
              }
            }
          });

          for _ in 0..8 {
            g1_steps.set(g1_steps.get() + 1);
            yield_now().await;
          }
          j2.await.expect("g2 join");
          j0.await.expect("g0 join");

          // Phase 3: back to single active group (group 1 alone).
          for _ in 0..8 {
            g1_steps.set(g1_steps.get() + 1);
            yield_now().await;
          }
        }
      });
      j1.await.expect("g1 join");
      (g0_steps.get(), g1_steps.get(), g2_steps.get())
    }
  });

  set_preempt_slice_ns(prev_slice);
  assert_eq!(s0, 6);
  assert_eq!(s1, 24);
  assert_eq!(s2, 6);
}

#[test]
fn reclaim_hook_register_unregister_expiry_and_next_wakeup_ns() {
  let ctx = CoreContext::with_now_ns(1_000_000);
  let _enter = ctx.enter();

  // Flush any leftover thread-local slab cache from prior tests in this binary.
  ctx.advance_time(1_000_000 + RECLAIM_INTERVAL_NS);
  ctx.advance_time(1_000_000 + 2 * RECLAIM_INTERVAL_NS);
  assert!(!ctx.has_dirty_reclaim());
  assert_eq!(ctx.next_wakeup_ns(), None);

  // Registering two hooks sets the 1 Hz wakeup deadline.
  let id_a = ctx.register_reclaim(Rc::new(NoopHook));
  let id_b = ctx.register_reclaim(Rc::new(NoopHook));
  assert!(ctx.has_dirty_reclaim());
  let expected_reclaim = 1_000_000 + 2 * RECLAIM_INTERVAL_NS + RECLAIM_INTERVAL_NS;
  assert_eq!(ctx.next_wakeup_ns(), Some(expected_reclaim));

  // Unregistering one keeps the second active; unregistering both clears it.
  assert!(ctx.unregister_reclaim(id_a));
  assert!(ctx.has_dirty_reclaim());
  assert_eq!(ctx.next_wakeup_ns(), Some(expected_reclaim));
  assert!(ctx.unregister_reclaim(id_b));
  assert!(!ctx.has_dirty_reclaim());
  assert_eq!(ctx.next_wakeup_ns(), None);

  // WeakReclaim owner drop + 1 Hz run_due expiry clears has_active_cache.
  let owner = Rc::new(NoopHook);
  let weak_id = ctx.register_reclaim(Rc::new(WeakReclaim::new(&owner)));
  assert!(ctx.next_wakeup_ns().is_some());
  drop(owner);
  assert!(!ctx.has_dirty_reclaim());
  assert_eq!(ctx.next_wakeup_ns(), None);
  assert!(ctx.unregister_reclaim(weak_id));

  // WeakReclaim dropped after advance_time is pruned automatically on next 1 Hz run_due.
  let owner2 = Rc::new(NoopHook);
  let weak_id2 = ctx.register_reclaim(Rc::new(WeakReclaim::new(&owner2)));
  let t0 = ctx.now_ns();
  ctx.advance_time(t0 + RECLAIM_INTERVAL_NS);
  assert!(ctx.next_wakeup_ns().is_some());
  drop(owner2);
  assert_eq!(ctx.advance_time(t0 + 2 * RECLAIM_INTERVAL_NS).reclaimed, 0);
  assert_eq!(ctx.next_wakeup_ns(), None);
  assert!(!ctx.unregister_reclaim(weak_id2));

  // Cached TaskSlab slot arms next_wakeup_ns, and 2 idle ticks release it.
  let j = ctx.spawn(async {});
  ctx.drive_until_idle();
  drop(j);
  let t1 = ctx.now_ns();
  assert!(ctx.next_wakeup_ns().is_some());
  ctx.advance_time(t1 + RECLAIM_INTERVAL_NS);
  ctx.advance_time(t1 + 2 * RECLAIM_INTERVAL_NS);
  assert_eq!(ctx.next_wakeup_ns(), None);

  // An earlier timer deadline takes priority over active reclaim hooks.
  let id_c = ctx.register_reclaim(Rc::new(NoopHook));
  let mut timer_fut = pin!(sleep(Duration::from_millis(5)));
  let mut cx = Context::from_waker(Waker::noop());
  assert!(timer_fut.as_mut().poll(&mut cx).is_pending());
  let t2 = ctx.now_ns();
  assert_eq!(ctx.next_wakeup_ns(), Some(t2 + 5_000_000));
  assert!(ctx.unregister_reclaim(id_c));
}

#[test]
fn park_unpark_unbounded_issues_one_clock_read_per_cycle() {
  let (mock, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let now = Rc::new(Cell::new(0_u64));
  let calls = Rc::new(Cell::new(0_u64));
  let driver = Rc::new(ParkWakeDriver {
    inner: mock,
    now: Rc::clone(&now),
    wake_slot: RefCell::new(None),
    step_ns: 1_000,
  });
  let clock = CountingClock {
    now: Rc::clone(&now),
    calls: Rc::clone(&calls),
  };
  let exec = Executor::with_clock(Rc::clone(&driver), clock);

  exec.block_on(async {
    // Warm up one cycle so any initial slab/reclaim state settles.
    let mut warmed = false;
    poll_fn(|cx| {
      if warmed {
        return Poll::Ready(());
      }
      warmed = true;
      *driver.wake_slot.borrow_mut() = Some(cx.waker().clone());
      Poll::Pending
    })
    .await;

    calls.set(0);
    let cycles = 10_u64;
    for _ in 0..cycles {
      let mut parked = false;
      poll_fn(|cx| {
        if parked {
          return Poll::Ready(());
        }
        parked = true;
        *driver.wake_slot.borrow_mut() = Some(cx.waker().clone());
        Poll::Pending
      })
      .await;
    }
    assert_eq!(
      calls.get(),
      cycles,
      "unbounded park/unpark must issue exactly 1 clock.now_ns() call per cycle"
    );
  });

  // Also test with ManualClock + bounded timer: at most 2 clock calls per cycle.
  let (mock2, _wake2) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let now2 = Rc::new(Cell::new(0_u64));
  let calls2 = Rc::new(Cell::new(0_u64));
  let driver2 = Rc::new(ParkWakeDriver {
    inner: mock2,
    now: Rc::clone(&now2),
    wake_slot: RefCell::new(None),
    step_ns: 1_000,
  });
  let clock2 = CountingClock {
    now: Rc::clone(&now2),
    calls: Rc::clone(&calls2),
  };
  let exec2 = Executor::with_clock(Rc::clone(&driver2), clock2);
  let _keep = ManualClock(Rc::clone(&now2));

  exec2.block_on(async {
    let _timer = exec2.spawn(async {
      sleep(Duration::from_secs(60)).await;
    });
    let mut warmed = false;
    poll_fn(|cx| {
      if warmed {
        return Poll::Ready(());
      }
      warmed = true;
      *driver2.wake_slot.borrow_mut() = Some(cx.waker().clone());
      Poll::Pending
    })
    .await;

    calls2.set(0);
    let cycles = 10_u64;
    for _ in 0..cycles {
      let mut parked = false;
      poll_fn(|cx| {
        if parked {
          return Poll::Ready(());
        }
        parked = true;
        *driver2.wake_slot.borrow_mut() = Some(cx.waker().clone());
        Poll::Pending
      })
      .await;
    }
    assert!(
      calls2.get() <= cycles * 2,
      "bounded park/unpark must issue at most 2 clock.now_ns() calls per cycle (got {})",
      calls2.get()
    );
  });
}

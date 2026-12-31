//! Microbenchmarks for `0_base_r37b01` (`hio_exec`).

use core::{
  cell::{Cell, RefCell},
  future::poll_fn,
  hint::black_box,
  pin::pin,
  task::{Context, Poll, Waker},
  time::Duration,
};
use std::{
  error::Error,
  io::{Write, stdout},
  rc::Rc,
  time::Instant,
};

use hio_exec::{CoreContext, Executor, SchedGroup, sleep, spawn_local_in, yield_now};
use hio_mock::{MockDriver, MockWake};
use hio_trait::{Cap, Clock, DriverCfg, IoDriver, IoResult, ReclaimHook};

/// Clock reading wrapper that counts every `Clock::now_ns` invocation.
struct CountingClock {
  now: Rc<Cell<u64>>,
  calls: Rc<Cell<u64>>,
}

impl Clock for CountingClock {
  #[inline]
  fn now_ns(&self) -> u64 {
    self.calls.set(self.calls.get() + 1);
    self.now.get()
  }
}

/// Driver wrapper that wakes the parked future inside `submit_wait`.
struct ParkCycleDriver {
  inner: Rc<MockDriver>,
  now: Rc<Cell<u64>>,
  wake_slot: RefCell<Option<Waker>>,
  step_ns: u64,
}

impl IoDriver for ParkCycleDriver {
  type Wake = MockWake;

  const CAP: Cap = MockDriver::CAP;

  #[inline]
  fn cap(&self) -> Cap {
    self.inner.cap()
  }

  #[inline]
  fn flush_submit(&self) -> IoResult<usize> {
    self.inner.flush_submit()
  }

  #[inline]
  fn submit_wait(&self, _timeout: Option<Duration>) -> IoResult<usize> {
    self.now.set(self.now.get().saturating_add(self.step_ns));
    if let Some(waker) = self.wake_slot.borrow_mut().take() {
      waker.wake();
    }
    Ok(1)
  }

  #[inline]
  fn reclaim_idle(&self) {
    self.inner.reclaim_idle();
  }

  #[inline]
  fn local_wake(&self) -> Self::Wake {
    self.inner.local_wake()
  }
}

struct NoopReclaim;

impl ReclaimHook for NoopReclaim {
  #[inline]
  fn on_reclaim(&self, _now_ns: u64) {}
}

type DynResult<T> = Result<T, Box<dyn Error>>;

fn bench_park_unpark(cycles: u64, with_timer: bool) -> DynResult<(f64, f64)> {
  let (mock, _wake) = MockDriver::new(&DriverCfg::new())?;
  let now = Rc::new(Cell::new(0_u64));
  let calls = Rc::new(Cell::new(0_u64));
  let driver = Rc::new(ParkCycleDriver {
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

  let warmup = 1_000_u64;
  exec.block_on(async {
    let _timer_guard = if with_timer {
      Some(exec.spawn(async {
        sleep(Duration::from_secs(3600)).await;
      }))
    } else {
      None
    };

    for _ in 0..warmup {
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

    calls.set(0);
    let start = Instant::now();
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
    let elapsed_ns = start.elapsed().as_nanos() as f64;
    let total_calls = calls.get() as f64;
    Ok((elapsed_ns / cycles as f64, total_calls / cycles as f64))
  })
}

fn bench_wfq_polls(tasks: usize, yields_per_task: usize, multi_group: bool) -> DynResult<f64> {
  let (mock, _wake) = MockDriver::new(&DriverCfg::new())?;
  let exec = Executor::with_driver_clock(mock);
  let g1 = SchedGroup::from_raw(1).ok_or("invalid group 1")?;
  let g2 = SchedGroup::from_raw(2).ok_or("invalid group 2")?;
  let total_polls = (tasks * yields_per_task) as f64;

  // Warmup
  exec.block_on(async move {
    let mut joins = Vec::with_capacity(tasks);
    for idx in 0..tasks {
      let grp = if multi_group && idx % 2 == 1 { g2 } else { g1 };
      joins.push(spawn_local_in(grp, async {
        for _ in 0..10 {
          yield_now().await;
        }
      }));
    }
    for j in joins {
      let _ = j.await;
    }
  });

  let start = Instant::now();
  exec.block_on(async move {
    let mut joins = Vec::with_capacity(tasks);
    for idx in 0..tasks {
      let grp = if multi_group && idx % 2 == 1 { g2 } else { g1 };
      joins.push(spawn_local_in(grp, async move {
        for _ in 0..yields_per_task {
          yield_now().await;
        }
      }));
    }
    for j in joins {
      let _ = j.await;
    }
  });
  let elapsed_ns = start.elapsed().as_nanos() as f64;
  Ok(elapsed_ns / total_polls)
}

fn bench_next_wakeup_ns(iters: u64, hooks: usize, cache_slab: bool, arm_timer: bool) -> f64 {
  let ctx = CoreContext::with_now_ns(1_000_000);
  let _guard = ctx.enter();

  let mut hook_ids = Vec::with_capacity(hooks);
  for _ in 0..hooks {
    hook_ids.push(ctx.register_reclaim(Rc::new(NoopReclaim)));
  }

  if cache_slab {
    let j = ctx.spawn(async {});
    ctx.drive_until_idle();
    drop(j);
  }

  let mut timer_fut = pin!(sleep(Duration::from_millis(10)));
  if arm_timer {
    let mut cx = Context::from_waker(Waker::noop());
    let _ = timer_fut.as_mut().poll(&mut cx);
  }

  for _ in 0..1_000 {
    black_box(ctx.next_wakeup_ns());
  }

  let start = Instant::now();
  for _ in 0..iters {
    black_box(ctx.next_wakeup_ns());
  }
  let elapsed_ns = start.elapsed().as_nanos() as f64;

  for id in hook_ids {
    let _ = ctx.unregister_reclaim(id);
  }
  elapsed_ns / iters as f64
}

fn main() -> DynResult<()> {
  let mut out = stdout().lock();
  let (unbounded_ns, unbounded_calls) = bench_park_unpark(200_000, false)?;
  let (bounded_ns, bounded_calls) = bench_park_unpark(200_000, true)?;
  writeln!(
    out,
    "exec/park_unpark_unbounded: {unbounded_ns:.2} ns/cycle, clock_now_calls={unbounded_calls:.3}/cycle"
  )?;
  writeln!(
    out,
    "exec/park_unpark_bounded:   {bounded_ns:.2} ns/cycle, clock_now_calls={bounded_calls:.3}/cycle"
  )?;

  let wfq_single_ns = bench_wfq_polls(16, 20_000, false)?;
  let wfq_multi_ns = bench_wfq_polls(16, 20_000, true)?;
  writeln!(
    out,
    "exec/wfq_single_group:      {wfq_single_ns:.2} ns/poll"
  )?;
  writeln!(out, "exec/wfq_multi_group:       {wfq_multi_ns:.2} ns/poll")?;

  let wakeup_clean_ns = bench_next_wakeup_ns(2_000_000, 0, false, false);
  let wakeup_hooks_ns = bench_next_wakeup_ns(2_000_000, 4, false, false);
  let wakeup_slab_ns = bench_next_wakeup_ns(2_000_000, 0, true, false);
  let wakeup_timer_all_ns = bench_next_wakeup_ns(2_000_000, 4, true, true);
  writeln!(
    out,
    "exec/next_wakeup_clean:     {wakeup_clean_ns:.2} ns/op"
  )?;
  writeln!(
    out,
    "exec/next_wakeup_4hooks:    {wakeup_hooks_ns:.2} ns/op"
  )?;
  writeln!(out, "exec/next_wakeup_slab:      {wakeup_slab_ns:.2} ns/op")?;
  writeln!(
    out,
    "exec/next_wakeup_timer_all: {wakeup_timer_all_ns:.2} ns/op"
  )?;

  Ok(())
}

//! Baseline and post-optimization microbenchmarks for `hio_ctrl`.

use core::{
  cell::Cell,
  future::Future,
  hint::black_box,
  pin::pin,
  ptr::null,
  task::{Context, Poll, RawWaker, RawWakerVTable, Waker},
  time::Duration,
};
use std::{
  alloc::{GlobalAlloc, Layout, System},
  io::{self, Write},
  time::Instant,
};

use hio_ctrl::{AbortableBackoff, DeadlineCheck, ExpBackoff, SingleFlight, WindowRateLimiter};
use hio_sync::AbortSource;

thread_local! {
  static ARMED: Cell<bool> = const { Cell::new(false) };
  static ALLOC_CNT: Cell<usize> = const { Cell::new(0) };
}

struct CountAlloc;

// SAFETY: forwards every allocation call unchanged to `System`.
unsafe impl GlobalAlloc for CountAlloc {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    // SAFETY: `layout` satisfies the caller contract.
    let ptr = unsafe { System.alloc(layout) };
    if !ptr.is_null() {
      ARMED.with(|armed| {
        if armed.get() {
          ALLOC_CNT.with(|c| c.set(c.get() + 1));
        }
      });
    }
    ptr
  }

  unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
    // SAFETY: `layout` satisfies the caller contract.
    let ptr = unsafe { System.alloc_zeroed(layout) };
    if !ptr.is_null() {
      ARMED.with(|armed| {
        if armed.get() {
          ALLOC_CNT.with(|c| c.set(c.get() + 1));
        }
      });
    }
    ptr
  }

  unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
    // SAFETY: caller upholds `GlobalAlloc::realloc` preconditions.
    let out = unsafe { System.realloc(ptr, layout, new_size) };
    if !out.is_null() {
      ARMED.with(|armed| {
        if armed.get() {
          ALLOC_CNT.with(|c| c.set(c.get() + 1));
        }
      });
    }
    out
  }

  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    // SAFETY: caller upholds `GlobalAlloc::dealloc` preconditions.
    unsafe { System.dealloc(ptr, layout) };
  }
}

#[global_allocator]
static GLOBAL_ALLOC: CountAlloc = CountAlloc;

fn count_allocs<T>(f: impl FnOnce() -> T) -> (T, usize) {
  ALLOC_CNT.with(|c| c.set(0));
  ARMED.with(|a| a.set(true));
  let out = f();
  ARMED.with(|a| a.set(false));
  (out, ALLOC_CNT.with(Cell::get))
}

fn noop_waker() -> Waker {
  unsafe fn clone(_: *const ()) -> RawWaker {
    RawWaker::new(null(), &VTABLE)
  }
  unsafe fn noop(_: *const ()) {}
  static VTABLE: RawWakerVTable = RawWakerVTable::new(clone, noop, noop, noop);
  // SAFETY: no-op vtable never dereferences null pointer.
  unsafe { Waker::from_raw(RawWaker::new(null(), &VTABLE)) }
}

fn poll_once_ready<F: Future>(fut: F) -> F::Output {
  let waker = noop_waker();
  let mut cx = Context::from_waker(&waker);
  let mut pinned = pin!(fut);
  match pinned.as_mut().poll(&mut cx) {
    Poll::Ready(v) => v,
    Poll::Pending => panic!("benchmark future unexpectedly pended"),
  }
}

fn bench_rate_limiter(out: &mut impl Write) -> io::Result<()> {
  // 1. Steady-state sliding window on 64 hot keys with limit=16 (evicts 1 old stamp per allow).
  let mut lim = WindowRateLimiter::<u64>::new(16, Duration::from_millis(10));
  for k in 0..64u64 {
    for step in 0..16u64 {
      lim.allow(k, step * 500_000);
    }
  }
  let iters = 200_000u64;
  let ((), allocs) = count_allocs(|| {
    let start = Instant::now();
    let mut allowed = 0u64;
    for i in 0..iters {
      let key = i & 63;
      let now_ns = 10_000_000 + i * 1_000_000;
      if lim.allow(black_box(key), black_box(now_ns)) {
        allowed += 1;
      }
    }
    let elapsed = start.elapsed();
    let ns_op = elapsed.as_nanos() as f64 / iters as f64;
    black_box(allowed);
    let _ = writeln!(
      out,
      "rate_allow_hot_key: iters={iters} total_ms={:.3} ns/op={ns_op:.2} allowed={allowed}",
      elapsed.as_secs_f64() * 1000.0
    );
  });
  writeln!(out, "rate_allow_hot_key_allocs={allocs}")?;

  // 2. Cold key insertion burst (limit=16 -> measures VecDeque growth allocs on Vacant).
  let cold_iters = 50_000u64;
  let mut cold = WindowRateLimiter::<u64>::new(16, Duration::from_secs(1));
  let (elapsed, cold_allocs) = count_allocs(|| {
    let start = Instant::now();
    for i in 0..cold_iters {
      for j in 0..16u64 {
        black_box(cold.allow(i, j * 100));
      }
    }
    start.elapsed()
  });
  writeln!(
    out,
    "rate_cold_fill16: keys={cold_iters} total_ms={:.3} ns/key={:.2} allocs={cold_allocs}",
    elapsed.as_secs_f64() * 1000.0,
    elapsed.as_nanos() as f64 / cold_iters as f64
  )?;
  Ok(())
}

fn bench_singleflight(out: &mut impl Write) -> io::Result<()> {
  let sf = SingleFlight::<u64>::new();
  // Warm up the map bucket once so steady-state measures per-call overhead.
  drop(sf.enter(1));

  let iters = 200_000u64;
  let (((), elapsed), allocs) = {
    let mut elapsed = Duration::ZERO;
    let ((), allocs) = count_allocs(|| {
      let start = Instant::now();
      for i in 0..iters {
        let guard = sf.enter(black_box(i & 63));
        black_box(&guard);
        drop(guard);
      }
      elapsed = start.elapsed();
    });
    (((), elapsed), allocs)
  };
  writeln!(
    out,
    "singleflight_uncontended_enter_drop: iters={iters} total_ms={:.3} ns/op={:.2} allocs={allocs}",
    elapsed.as_secs_f64() * 1000.0,
    elapsed.as_nanos() as f64 / iters as f64
  )?;

  // Contended wait when key has an active leader vs when already finished.
  let miss_iters = 200_000u64;
  let ((), miss_allocs) = count_allocs(|| {
    let start = Instant::now();
    for i in 0..miss_iters {
      poll_once_ready(sf.wait(black_box(&(i & 63))));
    }
    let e = start.elapsed();
    let _ = writeln!(
      out,
      "singleflight_wait_unlocked: iters={miss_iters} total_ms={:.3} ns/op={:.2}",
      e.as_secs_f64() * 1000.0,
      e.as_nanos() as f64 / miss_iters as f64
    );
  });
  writeln!(out, "singleflight_wait_unlocked_allocs={miss_allocs}")
}

fn bench_backoff_and_deadline(out: &mut impl Write) -> io::Result<()> {
  let mut state = ExpBackoff::cas().state();
  let iters = 1_000_000u64;
  let start = Instant::now();
  let mut sum = 0u64;
  for i in 0..iters {
    if (i & 7) == 0 {
      state.reset();
    }
    sum = sum.wrapping_add(state.next_delay().as_nanos() as u64);
  }
  let elapsed = start.elapsed();
  black_box(sum);
  writeln!(
    out,
    "exp_backoff_next_delay: iters={iters} total_ms={:.3} ns/op={:.2}",
    elapsed.as_secs_f64() * 1000.0,
    elapsed.as_nanos() as f64 / iters as f64
  )?;

  let now = Instant::now();
  let check = DeadlineCheck::at(now + Duration::from_secs(30));
  let start = Instant::now();
  let mut acc = 0u64;
  for i in 0..iters {
    let d = Duration::from_micros(i & 0xfff);
    let (clamped, hit) = check.clamp_delay(black_box(now), black_box(d));
    acc = acc.wrapping_add(clamped.as_micros() as u64 + u64::from(hit));
  }
  let elapsed = start.elapsed();
  black_box(acc);
  writeln!(
    out,
    "deadline_clamp_delay: iters={iters} total_ms={:.3} ns/op={:.2}",
    elapsed.as_secs_f64() * 1000.0,
    elapsed.as_nanos() as f64 / iters as f64
  )?;

  // Fast-expired / pre-aborted check overhead on AbortableBackoff::wait.
  let abort = AbortSource::new();
  let token = abort.token();
  let expired = Some(now - Duration::from_millis(1));
  let mut bo = AbortableBackoff::new(ExpBackoff::cas(), expired, &token);
  let start = Instant::now();
  let mut err_cnt = 0u64;
  for _ in 0..200_000u64 {
    if poll_once_ready(bo.wait()).is_err() {
      err_cnt += 1;
    }
  }
  let elapsed = start.elapsed();
  writeln!(
    out,
    "abortable_backoff_expired_fast_path: iters=200000 total_ms={:.3} ns/op={:.2} errs={err_cnt}",
    elapsed.as_secs_f64() * 1000.0,
    elapsed.as_nanos() as f64 / 200_000.0
  )
}

fn main() -> io::Result<()> {
  let stdout = io::stdout();
  let mut out = stdout.lock();
  writeln!(out, "=== hio_ctrl r37b03 benchmark ===")?;
  bench_rate_limiter(&mut out)?;
  bench_singleflight(&mut out)?;
  bench_backoff_and_deadline(&mut out)?;
  Ok(())
}

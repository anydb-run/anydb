//! Tests for calibrated user-space monotonic cycle clock and inline scalar budgets.

use core::{
  future::Future,
  hint::{black_box, spin_loop},
  num::NonZeroU32,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::{thread::sleep, time::Duration, time::Instant};

use anydb_base::{
  Error,
  cpu::{
    CpuMeter, FastClockKind, MonotonicClock, checkpoint, fast_clock_kind, fast_ns,
    is_thread_pinned, refresh_fast_clock,
  },
};

fn poll_ready<F: Future>(fut: F) -> F::Output {
  let mut cx = Context::from_waker(Waker::noop());
  match pin!(fut).as_mut().poll(&mut cx) {
    Poll::Ready(out) => out,
    Poll::Pending => unreachable!(),
  }
}

#[test]
fn fast_clock_is_monotonic_and_advances() {
  let kind = refresh_fast_clock();
  assert_eq!(kind, fast_clock_kind());
  let start = fast_ns().unwrap();
  let mut prev = start;
  for _ in 0..1_000 {
    let cur = fast_ns().unwrap();
    assert!(cur >= prev, "fast clock went backwards: {prev} -> {cur}");
    prev = cur;
  }
  while fast_ns().unwrap().saturating_sub(start) < 200_000 {
    spin_loop();
  }
  assert!(fast_ns().unwrap().saturating_sub(start) >= 200_000);
}

#[cfg(target_os = "linux")]
#[test]
fn pinned_thread_selects_hardware_counter_and_restores_affinity() {
  use core::mem::MaybeUninit;

  let mut saved = MaybeUninit::<libc::cpu_set_t>::zeroed();
  // SAFETY: `sched_getaffinity` writes the current thread's affinity mask into `saved`.
  let got = unsafe { libc::sched_getaffinity(0, size_of::<libc::cpu_set_t>(), saved.as_mut_ptr()) };
  if got != 0 {
    return;
  }
  // SAFETY: `sched_getaffinity` succeeded and initialized `saved`.
  let saved = unsafe { saved.assume_init() };
  let mut first_cpu = None;
  for cpu in 0..libc::CPU_SETSIZE as usize {
    // SAFETY: `cpu` is strictly below `CPU_SETSIZE` and `saved` is initialized.
    if unsafe { libc::CPU_ISSET(cpu, &saved) } {
      first_cpu = Some(cpu);
      break;
    }
  }
  let Some(cpu) = first_cpu else {
    return;
  };
  let pinned = MaybeUninit::<libc::cpu_set_t>::zeroed();
  // SAFETY: an all-zero `cpu_set_t` is a valid empty CPU mask.
  let mut pinned = unsafe { pinned.assume_init() };
  // SAFETY: `cpu < CPU_SETSIZE` and `pinned` is initialized.
  unsafe {
    libc::CPU_SET(cpu, &mut pinned);
  }
  // SAFETY: pinning the test thread to one allowed CPU is safe and restored below.
  if unsafe { libc::sched_setaffinity(0, size_of::<libc::cpu_set_t>(), &raw const pinned) } != 0 {
    return;
  }
  let kind = refresh_fast_clock();
  let is_pinned = is_thread_pinned();
  let t0 = fast_ns().unwrap();
  while fast_ns().unwrap().saturating_sub(t0) < 200_000 {
    spin_loop();
  }
  let elapsed = fast_ns().unwrap().saturating_sub(t0);
  // Restore the original affinity mask before asserting.
  // SAFETY: `saved` is the exact mask returned earlier by `sched_getaffinity`.
  let _ = unsafe { libc::sched_setaffinity(0, size_of::<libc::cpu_set_t>(), &raw const saved) };
  let _ = refresh_fast_clock();

  assert!(is_pinned);
  assert!(elapsed >= 200_000);
  #[cfg(target_arch = "x86_64")]
  assert!(matches!(kind, FastClockKind::Tsc | FastClockKind::Monotonic));
  #[cfg(target_arch = "aarch64")]
  assert!(matches!(
    kind,
    FastClockKind::Cntvct | FastClockKind::Monotonic
  ));
}

#[test]
fn inline_scalar_budget_allocates_shared_only_for_children_and_releases_when_idle() {
  let mut meter = CpuMeter::from_scalar(0, 10_000_000);
  assert!(!meter.has_shared());
  assert_eq!(meter.limit_ns(), 10_000_000);
  assert_eq!(meter.budget_used_ns(), 0);

  meter.charge_external(1_000_000);
  assert_eq!(meter.used_ns(), 1_000_000);
  assert_eq!(meter.budget_used_ns(), 1_000_000);
  assert!(!meter.has_shared());

  // Spawning a child allocates the shared handle on demand.
  let child = meter.child();
  assert!(meter.has_shared());
  assert!(child.has_shared());
  assert!(!meter.release_shared_if_idle());

  // External charge updates shared usage seen by live children.
  meter.charge_external(9_000_000);
  assert!(matches!(child.check(), Err(Error::CpuLimit)));

  // Reset while a child is still live retains the shared handle.
  meter.reset(NonZeroU32::new(5));
  assert!(meter.has_shared());
  assert!(child.check().is_ok());

  // Dropping the child lets release/reset reclaim the heap allocation immediately.
  drop(child);
  assert!(meter.release_shared_if_idle());
  assert!(!meter.has_shared());

  let child = meter.child();
  assert!(meter.has_shared());
  drop(child);
  meter.reset(NonZeroU32::new(10));
  assert!(!meter.has_shared());
}

#[test]
fn long_sleeping_slice_cross_checks_thread_cpu_time() {
  let mut meter = CpuMeter::new(NonZeroU32::new(30));
  poll_ready(meter.run(async {
    // Sleeping consumes wall time beyond the 30 ms limit but almost zero thread CPU.
    sleep(Duration::from_millis(45));
    checkpoint().unwrap();
  }))
  .unwrap();
  assert!(
    meter.used_ns() < 30_000_000,
    "sleeping time must be excluded by exact verification: {} ns",
    meter.used_ns()
  );
}

#[test]
fn hot_path_bill_and_poll_micro_benchmark() {
  const ITERS: u64 = 100_000;
  let mut meter = CpuMeter::with_clock::<MonotonicClock>(None);
  let t0 = Instant::now();
  let mut acc = 0_u64;
  for i in 0..ITERS {
    acc = acc.wrapping_add(meter.bill(|| black_box(i)).unwrap());
  }
  let bill_ns = t0.elapsed().as_nanos() as f64 / ITERS as f64;
  black_box(acc);

  let mut meter_poll = CpuMeter::with_clock::<MonotonicClock>(None);
  let t1 = Instant::now();
  for i in 0..ITERS {
    let v = poll_ready(meter_poll.track(async { black_box(i) })).unwrap();
    black_box(v);
  }
  let poll_ns = t1.elapsed().as_nanos() as f64 / ITERS as f64;

  // In optimized builds, both sampling paths stay sub-200ns even under unpinned vDSO.
  assert!(bill_ns.is_finite() && poll_ns.is_finite());
  #[cfg(not(debug_assertions))]
  assert!(
    bill_ns < 80.0 && poll_ns < 100.0,
    "unexpectedly slow sampling: bill={bill_ns:.1}ns poll={poll_ns:.1}ns"
  );
}

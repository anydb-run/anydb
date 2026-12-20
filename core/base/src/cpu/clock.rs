//! Calibrated per-thread user-space monotonic cycle counter with `CLOCK_MONOTONIC` fallback.

use core::{cell::Cell, mem::MaybeUninit};
use std::io;

use crate::Result;

/// Fixed-point shift used to convert hardware cycles to nanoseconds without floats.
#[cfg(any(target_arch = "x86_64", target_arch = "aarch64"))]
const SCALE_SHIFT: u32 = 32;
/// Minimum plausible hardware timer frequency accepted during calibration (1 MHz).
#[cfg(any(target_arch = "x86_64", target_arch = "aarch64"))]
const MIN_FREQ_HZ: u64 = 1_000_000;
/// Maximum plausible hardware timer frequency accepted during calibration (20 GHz).
#[cfg(any(target_arch = "x86_64", target_arch = "aarch64"))]
const MAX_FREQ_HZ: u64 = 20_000_000_000;
/// Calibration window when CPUID does not advertise an explicit TSC frequency (2 ms).
#[cfg(target_arch = "x86_64")]
const CALIBRATE_NS: u64 = 2_000_000;
/// Single-slice duration above which `CpuMeter` cross-checks `CLOCK_THREAD_CPUTIME_ID`.
pub(super) const VERIFY_SLICE_NS: u64 = 2_000_000;

/// Active clock source selected for the current thread.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FastClockKind {
  /// Calibrated invariant TSC (`rdtsc`) on a pinned x86_64 core.
  Tsc,
  /// Calibrated generic timer (`cntvct_el0`) on a pinned aarch64 core.
  Cntvct,
  /// `CLOCK_MONOTONIC` vDSO fallback when unpinned or hardware counter is unavailable.
  Monotonic,
}

#[derive(Clone, Copy)]
struct ClockState {
  kind: FastClockKind,
  /// Fixed-point multiplier: `ns = (delta_cycles * mult) >> SCALE_SHIFT`.
  mult: u64,
  /// Origin sample captured at calibration so deltas stay small.
  origin: u64,
}

thread_local! {
  static FAST_CLOCK: Cell<Option<ClockState>> = const { Cell::new(None) };
}

/// Reads `CLOCK_MONOTONIC` (vDSO user-space on Linux).
#[inline]
pub(super) fn monotonic_ns() -> Result<u64> {
  let mut time = MaybeUninit::<libc::timespec>::uninit();
  // SAFETY: `clock_gettime` writes one `timespec` to a valid, aligned output pointer.
  if unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, time.as_mut_ptr()) } != 0 {
    return Err(io::Error::last_os_error().into());
  }
  // SAFETY: the successful call initialized both `timespec` fields.
  let time = unsafe { time.assume_init() };
  Ok(
    (time.tv_sec as u64)
      .saturating_mul(1_000_000_000)
      .saturating_add(time.tv_nsec as u64),
  )
}

/// Returns whether the calling thread's CPU affinity mask is pinned to a single core.
#[cfg(target_os = "linux")]
pub fn is_thread_pinned() -> bool {
  let mut set = MaybeUninit::<libc::cpu_set_t>::zeroed();
  // SAFETY: `sched_getaffinity` writes the current thread's CPU mask into `set`.
  if unsafe { libc::sched_getaffinity(0, size_of::<libc::cpu_set_t>(), set.as_mut_ptr()) } != 0 {
    return false;
  }
  // SAFETY: `sched_getaffinity` succeeded and initialized the mask.
  let set = unsafe { set.assume_init() };
  // SAFETY: `CPU_COUNT` only inspects the initialized `cpu_set_t`.
  unsafe { libc::CPU_COUNT(&set) == 1 }
}

/// Returns whether the calling thread's CPU affinity mask is pinned to a single core.
#[cfg(not(target_os = "linux"))]
pub fn is_thread_pinned() -> bool {
  false
}

#[cfg(any(target_arch = "x86_64", target_arch = "aarch64"))]
fn scale_from_hz(freq_hz: u64) -> Option<u64> {
  if !(MIN_FREQ_HZ..=MAX_FREQ_HZ).contains(&freq_hz) {
    return None;
  }
  let mult = (1_000_000_000_u128 << SCALE_SHIFT) / u128::from(freq_hz);
  let mult = u64::try_from(mult).ok()?;
  (mult != 0).then_some(mult)
}

#[cfg(any(target_arch = "x86_64", target_arch = "aarch64"))]
#[inline]
fn cycles_to_ns(delta: u64, mult: u64) -> u64 {
  let ns = (u128::from(delta).saturating_mul(u128::from(mult))) >> SCALE_SHIFT;
  u64::try_from(ns).unwrap_or(u64::MAX)
}

#[cfg(target_arch = "x86_64")]
fn has_invariant_tsc() -> bool {
  use core::arch::x86_64::__cpuid;
  let max_ext = __cpuid(0x8000_0000).eax;
  if max_ext < 0x8000_0007 {
    return false;
  }
  let leaf = __cpuid(0x8000_0007);
  (leaf.edx & (1_u32 << 8)) != 0
}

#[cfg(target_arch = "x86_64")]
#[inline]
fn read_tsc() -> u64 {
  use core::arch::x86_64::_rdtsc;
  // SAFETY: `rdtsc` is architecturally guaranteed on x86_64; invariant TSC is
  // verified during calibration before selecting `FastClockKind::Tsc`.
  unsafe { _rdtsc() }
}

#[cfg(target_arch = "x86_64")]
fn cpuid_tsc_hz() -> Option<u64> {
  use core::arch::x86_64::{__cpuid, __cpuid_count};
  let max_basic = __cpuid(0).eax;
  if max_basic < 0x15 {
    return None;
  }
  let leaf15 = __cpuid_count(0x15, 0);
  if leaf15.eax == 0 || leaf15.ebx == 0 || leaf15.ecx == 0 {
    return None;
  }
  let hz =
    u128::from(leaf15.ecx).saturating_mul(u128::from(leaf15.ebx)) / u128::from(leaf15.eax);
  let hz = u64::try_from(hz).ok()?;
  (MIN_FREQ_HZ..=MAX_FREQ_HZ).contains(&hz).then_some(hz)
}

#[cfg(target_arch = "x86_64")]
fn measure_tsc_hz() -> Option<u64> {
  use core::hint::spin_loop;
  if let Some(hz) = cpuid_tsc_hz() {
    return Some(hz);
  }
  let m0 = monotonic_ns().ok()?;
  let t0 = read_tsc();
  let mut m1 = m0;
  while m1.saturating_sub(m0) < CALIBRATE_NS {
    spin_loop();
    m1 = monotonic_ns().ok()?;
  }
  let t1 = read_tsc();
  let dt_ns = m1.checked_sub(m0)?;
  let dt_cyc = t1.checked_sub(t0)?;
  if dt_ns == 0 || dt_cyc == 0 {
    return None;
  }
  let hz = u128::from(dt_cyc).saturating_mul(1_000_000_000) / u128::from(dt_ns);
  u64::try_from(hz).ok()
}

#[cfg(target_arch = "aarch64")]
#[inline]
fn read_cntvct() -> u64 {
  use core::arch::asm;
  let val: u64;
  // SAFETY: `cntvct_el0` is readable from EL0 on Linux aarch64.
  unsafe {
    asm!(
      "isb",
      "mrs {val}, cntvct_el0",
      val = out(reg) val,
      options(nomem, nostack, preserves_flags)
    );
  }
  val
}

#[cfg(target_arch = "aarch64")]
fn read_cntfrq() -> u64 {
  use core::arch::asm;
  let val: u64;
  // SAFETY: `cntfrq_el0` is readable from EL0 on Linux aarch64.
  unsafe {
    asm!(
      "mrs {val}, cntfrq_el0",
      val = out(reg) val,
      options(nomem, nostack, preserves_flags)
    );
  }
  val
}

fn calibrate_clock() -> ClockState {
  if is_thread_pinned() {
    #[cfg(target_arch = "x86_64")]
    if has_invariant_tsc()
      && let Some(hz) = measure_tsc_hz()
      && let Some(mult) = scale_from_hz(hz)
    {
      return ClockState {
        kind: FastClockKind::Tsc,
        mult,
        origin: read_tsc(),
      };
    }
    #[cfg(target_arch = "aarch64")]
    if let Some(mult) = scale_from_hz(read_cntfrq()) {
      return ClockState {
        kind: FastClockKind::Cntvct,
        mult,
        origin: read_cntvct(),
      };
    }
  }
  ClockState {
    kind: FastClockKind::Monotonic,
    mult: 0,
    origin: 0,
  }
}

#[inline]
fn current_clock() -> ClockState {
  FAST_CLOCK.with(|cell| match cell.get() {
    Some(state) => state,
    None => {
      let state = calibrate_clock();
      cell.set(Some(state));
      state
    }
  })
}

/// Re-evaluates thread pinning and hardware counter calibration for this thread.
pub fn refresh_fast_clock() -> FastClockKind {
  let state = calibrate_clock();
  FAST_CLOCK.with(|cell| cell.set(Some(state)));
  state.kind
}

/// Returns the clock source currently selected for this thread.
#[must_use]
pub fn fast_clock_kind() -> FastClockKind {
  current_clock().kind
}

/// Samples the calibrated per-thread user-space monotonic clock in nanoseconds.
///
/// Uses invariant TSC (`rdtsc`) on pinned x86_64 cores and `cntvct_el0` on
/// pinned aarch64 cores, falling back to `CLOCK_MONOTONIC` vDSO otherwise.
#[inline]
pub fn fast_ns() -> Result<u64> {
  let state = current_clock();
  match state.kind {
    #[cfg(target_arch = "x86_64")]
    FastClockKind::Tsc => {
      let delta = read_tsc().wrapping_sub(state.origin);
      Ok(cycles_to_ns(delta, state.mult))
    }
    #[cfg(target_arch = "aarch64")]
    FastClockKind::Cntvct => {
      let delta = read_cntvct().wrapping_sub(state.origin);
      Ok(cycles_to_ns(delta, state.mult))
    }
    FastClockKind::Monotonic => monotonic_ns(),
    #[cfg(not(target_arch = "x86_64"))]
    FastClockKind::Tsc => monotonic_ns(),
    #[cfg(not(target_arch = "aarch64"))]
    FastClockKind::Cntvct => monotonic_ns(),
  }
}

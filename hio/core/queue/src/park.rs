//! Process-local zero-allocation atomic `AtomicU32` futex park/wake primitives.

use core::{
  sync::atomic::{AtomicBool, AtomicU32, Ordering},
  time::Duration,
};
use std::sync::OnceLock;

#[cfg(any(
  all(target_os = "macos", not(miri)),
  all(target_os = "linux", not(miri))
))]
use hio_trait::SyncScope;
use hio_trait::WaitOutcome;

#[cfg(not(miri))]
use crate::park_shared::fallback_impl;
#[cfg(all(target_os = "linux", not(miri)))]
use crate::park_shared::linux_impl;
#[cfg(all(target_os = "macos", not(miri)))]
use crate::park_shared::mac_impl;
#[cfg(miri)]
use crate::park_shared::miri_impl;
#[cfg(all(target_os = "windows", not(miri)))]
use crate::park_shared::win_impl;
use crate::{barrier, pad::CachePad};

/// Startup capability probe for the native park/wake syscall.
static NATIVE_PARK_OK: OnceLock<bool> = OnceLock::new();
/// Runtime latch tripped if a native park call fails unexpectedly (e.g. seccomp).
static FORCE_FALLBACK: AtomicBool = AtomicBool::new(false);

fn probe_native() -> bool {
  #[cfg(miri)]
  {
    false
  }
  #[cfg(all(target_os = "linux", not(miri)))]
  {
    let probe = AtomicU32::new(0);
    linux_impl::wait_u32(SyncScope::ProcessLocal, &probe, 1, None).is_ok()
  }
  #[cfg(all(target_os = "macos", not(miri)))]
  {
    let Some(api) = mac_impl::api() else {
      return false;
    };
    let probe = AtomicU32::new(0);
    api
      .wait_u32(SyncScope::ProcessLocal, &probe, 1, None)
      .is_ok()
  }
  #[cfg(all(target_os = "windows", not(miri)))]
  {
    let probe = AtomicU32::new(0);
    win_impl::wait_local_u32(&probe, 1, None).is_ok()
  }
  #[cfg(all(
    not(miri),
    not(target_os = "macos"),
    not(target_os = "linux"),
    not(target_os = "windows"),
  ))]
  {
    false
  }
}

#[inline]
fn use_native() -> bool {
  !FORCE_FALLBACK.load(Ordering::Acquire) && *NATIVE_PARK_OK.get_or_init(probe_native)
}

#[cfg(not(miri))]
#[cold]
#[inline(never)]
fn wait_fallback(atom: &AtomicU32, expected: u32, timeout: Option<Duration>) -> WaitOutcome {
  FORCE_FALLBACK.store(true, Ordering::Release);
  match fallback_impl::wait_u32(atom, expected, timeout) {
    Ok(outcome) => outcome,
    Err(_err) => WaitOutcome::Woken,
  }
}

/// Blocks the current thread if `*atom == expected` until woken or spuriously released.
///
/// Falls back to the bounded bucket parker if the OS futex/wait-on-address
/// primitive is unavailable or blocked (e.g. `ENOSYS`/`EPERM` under seccomp).
#[inline]
pub fn wait(atom: &AtomicU32, expected: u32) {
  let _ = wait_inner(atom, expected, None);
}

/// Blocks if `*atom == expected` until woken or `dur` elapses; returns `false` on timeout.
#[inline]
pub fn wait_timeout(atom: &AtomicU32, expected: u32, dur: Duration) -> bool {
  if dur.is_zero() {
    return false;
  }
  !matches!(wait_inner(atom, expected, Some(dur)), WaitOutcome::TimedOut)
}

#[inline]
fn wait_inner(atom: &AtomicU32, expected: u32, timeout: Option<Duration>) -> WaitOutcome {
  #[cfg(miri)]
  {
    match miri_impl::wait_u32(atom, expected, timeout) {
      Ok(outcome) => outcome,
      Err(_err) => WaitOutcome::Woken,
    }
  }
  #[cfg(all(target_os = "macos", not(miri)))]
  {
    if use_native()
      && let Some(api) = mac_impl::api()
      && let Ok(outcome) = api.wait_u32(SyncScope::ProcessLocal, atom, expected, timeout)
    {
      return outcome;
    }
    wait_fallback(atom, expected, timeout)
  }
  #[cfg(all(target_os = "linux", not(miri)))]
  {
    if use_native()
      && let Ok(outcome) = linux_impl::wait_u32(SyncScope::ProcessLocal, atom, expected, timeout)
    {
      return outcome;
    }
    wait_fallback(atom, expected, timeout)
  }
  #[cfg(all(target_os = "windows", not(miri)))]
  {
    if use_native()
      && let Ok(outcome) = win_impl::wait_local_u32(atom, expected, timeout)
    {
      return outcome;
    }
    wait_fallback(atom, expected, timeout)
  }
  #[cfg(all(
    not(miri),
    not(target_os = "macos"),
    not(target_os = "linux"),
    not(target_os = "windows"),
  ))]
  {
    wait_fallback(atom, expected, timeout)
  }
}

/// Wakes the waiter blocked on `atom`.
///
/// The fallback parker shares one bucket per address hash and may wake every
/// waiter in that bucket, so the woken side must recheck the atomic value.
#[inline]
pub fn wake_one(atom: &AtomicU32) {
  #[cfg(miri)]
  {
    miri_impl::wake_bucket(atom);
  }
  #[cfg(all(target_os = "macos", not(miri)))]
  {
    if use_native()
      && let Some(api) = mac_impl::api()
      && api.wake_one(SyncScope::ProcessLocal, atom).is_err()
    {
      FORCE_FALLBACK.store(true, Ordering::Release);
    }
    if !use_native() {
      fallback_impl::wake_bucket(atom);
    }
  }
  #[cfg(all(target_os = "linux", not(miri)))]
  {
    if use_native() && linux_impl::wake_one(SyncScope::ProcessLocal, atom).is_err() {
      FORCE_FALLBACK.store(true, Ordering::Release);
    }
    if !use_native() {
      fallback_impl::wake_bucket(atom);
    }
  }
  #[cfg(all(target_os = "windows", not(miri)))]
  {
    if use_native() {
      win_impl::wake_local(atom, false);
    }
    if !use_native() {
      fallback_impl::wake_bucket(atom);
    }
  }
  #[cfg(all(
    not(miri),
    not(target_os = "macos"),
    not(target_os = "linux"),
    not(target_os = "windows"),
  ))]
  {
    fallback_impl::wake_bucket(atom);
  }
}

/// Wakes every waiter blocked on `atom`.
#[inline]
pub fn wake_all(atom: &AtomicU32) {
  #[cfg(miri)]
  {
    miri_impl::wake_bucket(atom);
  }
  #[cfg(all(target_os = "macos", not(miri)))]
  {
    if use_native()
      && let Some(api) = mac_impl::api()
      && api.wake_all(SyncScope::ProcessLocal, atom).is_err()
    {
      FORCE_FALLBACK.store(true, Ordering::Release);
    }
    if !use_native() {
      fallback_impl::wake_bucket(atom);
    }
  }
  #[cfg(all(target_os = "linux", not(miri)))]
  {
    if use_native() && linux_impl::wake_all(SyncScope::ProcessLocal, atom).is_err() {
      FORCE_FALLBACK.store(true, Ordering::Release);
    }
    if !use_native() {
      fallback_impl::wake_bucket(atom);
    }
  }
  #[cfg(all(target_os = "windows", not(miri)))]
  {
    if use_native() {
      win_impl::wake_local(atom, true);
    }
    if !use_native() {
      fallback_impl::wake_bucket(atom);
    }
  }
  #[cfg(all(
    not(miri),
    not(target_os = "macos"),
    not(target_os = "linux"),
    not(target_os = "windows"),
  ))]
  {
    fallback_impl::wake_bucket(atom);
  }
}

/// Worker parked on a cross-thread doorbell.
const BELL_SLEEPING: u32 = 1;
/// Worker running, so a producer needs no syscall.
const BELL_AWAKE: u32 = 0;

/// Cross-thread doorbell pairing an asymmetric barrier with the address wait.
///
/// A producer publishes its work, calls [`Self::ring`], and only reaches the
/// kernel when the worker was parked. The worker calls [`Self::arm`] before its
/// last recheck, then [`Self::park_until`] with the work predicate, and
/// [`Self::disarm`] after it wakes. Every state transition is cache-line padded,
/// so the producer never bounces the worker's own work lines.
pub struct Doorbell(CachePad<AtomicU32>);

impl Default for Doorbell {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl Doorbell {
  /// Creates an unarmed doorbell.
  #[inline]
  pub const fn new() -> Self {
    Self(CachePad::new(AtomicU32::new(BELL_AWAKE)))
  }

  /// Wakes the parked worker, doing nothing while it already runs.
  ///
  /// The light barrier pairs with the heavy barrier in [`Self::arm`], so the
  /// producer pays no StoreLoad fence on this hot path.
  #[inline]
  pub fn ring(&self) {
    // Hot path: a running worker needs no syscall, and `light_probe_u32` pairs
    // with `STLR`/`heavy_barrier` in [`Self::arm`] (using `LDAR` on `+rcpc` ARM64
    // behind the queue's `Release` publish to skip `dmb ish`).
    if barrier::light_probe_u32(&self.0.0) != BELL_SLEEPING {
      return;
    }
    if self.0.0.swap(BELL_AWAKE, Ordering::AcqRel) == BELL_SLEEPING {
      wake_one(&self.0.0);
    }
  }

  /// Marks the worker as about to sleep and publishes every earlier producer store.
  #[inline]
  pub fn arm(&self) {
    self.0.0.store(BELL_SLEEPING, Ordering::Release);
    barrier::heavy_barrier();
  }

  /// Marks the worker as running after it left the wait.
  #[inline]
  pub fn disarm(&self) {
    self.0.0.store(BELL_AWAKE, Ordering::Release);
  }

  /// Reports whether the worker is parked or about to park.
  #[inline]
  pub fn is_armed(&self) -> bool {
    self.0.0.load(Ordering::Acquire) == BELL_SLEEPING
  }

  /// Blocks once while armed and not yet woken by a producer.
  #[inline]
  pub fn wait_if_armed(&self) {
    if self.is_armed() {
      wait(&self.0.0, BELL_SLEEPING);
    }
  }

  /// Parks until `ready` reports work, the producer rings, or the wait wakes
  /// spuriously, then returns with the caller free to recheck its queue.
  ///
  /// The predicate is re-evaluated after every wake, so a ring that raced with
  /// [`Self::arm`] never leaves the worker asleep.
  #[inline]
  pub fn park_until(&self, ready: impl Fn() -> bool) {
    while self.is_armed() && !ready() {
      wait(&self.0.0, BELL_SLEEPING);
    }
  }
}

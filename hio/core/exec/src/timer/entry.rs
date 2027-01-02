//! Public timer entry points.

use alloc::rc::Rc;
use core::time::Duration;

use hio_trait::ReclaimHook;

use super::{
  reclaim::{ReclaimId, WakeHookId},
  wait::{Deadline, Interval, Sleep, SleepSpec, Timeout, dur_to_ns},
};
#[cfg(feature = "std")]
use crate::queue::{
  current_ctx_wall_clock_us, set_current_ctx_wall_clock_us, try_current_ctx_wall_clock_us,
};
use crate::{
  error::ExecError,
  queue::{
    current_ctx_now_ns, register_reclaim_current, register_wake_hook_current,
    try_current_ctx_cached_now_ns, try_current_ctx_now_ns, unregister_reclaim_owned,
    unregister_wake_hook_owned,
  },
};

/// Waits for `dur`.
///
/// # Panics
///
/// Polling the returned future panics with [`ExecError::NoExecutor`] when no
/// [`crate::CoreContext`] is entered.
#[inline]
pub fn sleep(dur: Duration) -> Sleep {
  Sleep::new(SleepSpec::RelNs(dur_to_ns(dur)))
}

/// Waits until `deadline`.
///
/// # Panics
///
/// Polling the returned future panics with [`ExecError::NoExecutor`] when no
/// [`crate::CoreContext`] is entered.
#[inline]
pub fn sleep_until(deadline: impl Into<Deadline>) -> Sleep {
  Sleep::new(match deadline.into() {
    #[cfg(feature = "std")]
    Deadline::Instant(instant) => SleepSpec::AbsInstant(instant),
    Deadline::Ns(ns) => SleepSpec::AbsNs(ns),
  })
}

/// Runs `fut` until it finishes or `dur` elapses.
///
/// # Panics
///
/// Polling the returned future panics with [`ExecError::NoExecutor`] when the
/// inner future is still pending and no [`crate::CoreContext`] is entered.
#[inline]
pub fn timeout<F>(dur: Duration, fut: F) -> Timeout<F> {
  Timeout {
    fut,
    sleep: sleep(dur),
  }
}

/// Runs `fut` until it finishes or `deadline` elapses.
///
/// # Panics
///
/// Polling the returned future panics with [`ExecError::NoExecutor`] when the
/// inner future is still pending and no [`crate::CoreContext`] is entered.
#[inline]
pub fn timeout_at<F>(deadline: impl Into<Deadline>, fut: F) -> Timeout<F> {
  Timeout {
    fut,
    sleep: sleep_until(deadline),
  }
}

/// Ticks once per `period`.
///
/// # Panics
///
/// Panics when `period` is zero.
#[inline]
#[track_caller]
pub fn interval(period: Duration) -> Interval {
  Interval::new(period)
}

/// Registers a reclaim hook on the entered context.
///
/// Returns [`ExecError::NoExecutor`] instead of panicking when no context is
/// entered.
pub fn try_register_reclaim(hook: Rc<dyn ReclaimHook>) -> Result<ReclaimId, ExecError> {
  register_reclaim_current(hook).ok_or(ExecError::NoExecutor)
}

/// Registers a reclaim hook on the entered context.
///
/// # Panics
///
/// Panics when no context is entered.
#[track_caller]
pub fn register_reclaim(hook: Rc<dyn ReclaimHook>) -> ReclaimId {
  match try_register_reclaim(hook) {
    Ok(id) => id,
    Err(err) => panic!("{err}"),
  }
}

/// Removes a reclaim hook from the context its handle names.
///
/// No context needs to be entered: the handle records the owner it was
/// registered on. Returns `false` once that owner is destroyed, because its
/// teardown already released every hook.
#[inline]
pub fn unregister_reclaim(id: ReclaimId) -> bool {
  unregister_reclaim_owned(id)
}

/// Registers a post-park wake hook on the entered context.
///
/// Returns [`ExecError::NoExecutor`] when no context is entered.
pub fn try_register_wake_hook(hook: Rc<dyn Fn()>) -> Result<WakeHookId, ExecError> {
  register_wake_hook_current(hook).ok_or(ExecError::NoExecutor)
}

/// Registers a post-park wake hook on the entered context.
///
/// # Panics
///
/// Panics when no context is entered.
#[track_caller]
pub fn register_wake_hook(hook: Rc<dyn Fn()>) -> WakeHookId {
  match try_register_wake_hook(hook) {
    Ok(id) => id,
    Err(err) => panic!("{err}"),
  }
}

/// Removes a post-park wake hook from the context its handle names.
#[inline]
pub fn unregister_wake_hook(id: WakeHookId) -> bool {
  unregister_wake_hook_owned(id)
}

/// Cached telemetry monotonic clock in nanoseconds with zero syscalls, or `None` if not entered.
///
/// May lag up to one sample stride (64 turns) in a timer-free loop; callers
/// needing an exact timeout reading should use [`try_now_ns`] or [`now_ns`].
#[inline]
pub fn try_cached_now_ns() -> Option<u64> {
  try_current_ctx_cached_now_ns()
}

/// Cached telemetry monotonic clock in milliseconds with zero syscalls, or `None` if not entered.
#[inline]
pub fn try_cached_now_ms() -> Option<u64> {
  try_cached_now_ns().map(|ns| ns / 1_000_000)
}

/// Cached telemetry monotonic clock in nanoseconds with zero syscalls.
///
/// # Panics
///
/// Panics when no context is entered.
#[inline]
#[track_caller]
pub fn cached_now_ns() -> u64 {
  match try_cached_now_ns() {
    Some(ns) => ns,
    None => panic!("{}", ExecError::NoExecutor),
  }
}

/// Exact monotonic timeout clock in nanoseconds, or `Err(ExecError::NoExecutor)` if not entered.
#[inline]
pub fn try_now_ns() -> Result<u64, ExecError> {
  try_current_ctx_now_ns().ok_or(ExecError::NoExecutor)
}

/// Exact monotonic timeout clock in nanoseconds.
///
/// # Panics
///
/// Panics when no context is entered.
#[inline]
#[track_caller]
pub fn now_ns() -> u64 {
  current_ctx_now_ns()
}

/// Exact monotonic timeout clock in milliseconds, or `Err(ExecError::NoExecutor)` if not entered.
#[inline]
pub fn try_now_ms() -> Result<u64, ExecError> {
  try_now_ns().map(|ns| ns / 1_000_000)
}

/// Exact monotonic timeout clock in milliseconds.
///
/// # Panics
///
/// Panics when no context is entered.
#[inline]
#[track_caller]
pub fn now_ms() -> u64 {
  now_ns() / 1_000_000
}

/// Cached Unix epoch wall clock in microseconds for the entered context.
#[cfg(feature = "std")]
#[inline]
pub fn try_wall_clock_us() -> Result<u64, ExecError> {
  try_current_ctx_wall_clock_us().ok_or(ExecError::NoExecutor)
}

/// Cached Unix epoch wall clock in microseconds for the entered context.
///
/// # Panics
///
/// Panics when no context is entered.
#[cfg(feature = "std")]
#[inline]
#[track_caller]
pub fn wall_clock_us() -> u64 {
  current_ctx_wall_clock_us()
}

/// Cached Unix epoch wall clock in milliseconds for the entered context.
#[cfg(feature = "std")]
#[inline]
pub fn try_wall_clock_ms() -> Result<u64, ExecError> {
  try_wall_clock_us().map(|us| us / 1_000)
}

/// Cached Unix epoch wall clock in milliseconds for the entered context.
///
/// # Panics
///
/// Panics when no context is entered.
#[cfg(feature = "std")]
#[inline]
#[track_caller]
pub fn wall_clock_ms() -> u64 {
  wall_clock_us() / 1_000
}

/// Anchors the cached wall clock of the entered context to `epoch_us`.
#[cfg(feature = "std")]
#[inline]
pub fn try_set_wall_clock_us(epoch_us: u64) -> Result<(), ExecError> {
  set_current_ctx_wall_clock_us(epoch_us).ok_or(ExecError::NoExecutor)
}

/// Anchors the cached wall clock of the entered context to `epoch_us`.
///
/// # Panics
///
/// Panics when no context is entered.
#[cfg(feature = "std")]
#[inline]
#[track_caller]
pub fn set_wall_clock_us(epoch_us: u64) {
  if let Err(err) = try_set_wall_clock_us(epoch_us) {
    panic!("{err}");
  }
}

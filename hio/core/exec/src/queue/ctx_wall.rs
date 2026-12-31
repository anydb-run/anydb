//! Wall-clock cache and override methods of `CoreContext`.

#[cfg(feature = "std")]
use std::time::{SystemTime, UNIX_EPOCH};

#[cfg(feature = "std")]
use super::{CoreContext, ctx::CoreInner, guard::current_ctx, sched::fresh_now_ns};
#[cfg(feature = "std")]
use crate::{error::ExecError, timer::RECLAIM_INTERVAL_NS};

/// Reads current host wall clock in microseconds since UNIX_EPOCH.
#[cfg(feature = "std")]
#[inline]
fn system_epoch_us() -> u64 {
  let micros = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |dur| dur.as_micros());
  // Microseconds since UNIX_EPOCH overflow u64 only past year 584,942; saturating
  // preserves monotonicity at the upper boundary.
  u64::try_from(micros).unwrap_or(u64::MAX)
}

/// Returns the cached wall clock in microseconds, resyncing when stale or expired.
#[cfg(feature = "std")]
#[inline]
pub(super) fn wall_clock_us_inner(inner: &CoreInner) -> u64 {
  let now_ns = fresh_now_ns(inner);
  let elapsed_ns = now_ns.saturating_sub(inner.wall_mono_ns.get());
  if !inner.wall_pinned.get()
    && (inner.wall_stale.replace(false) || elapsed_ns >= RECLAIM_INTERVAL_NS)
  {
    let epoch_us = system_epoch_us();
    inner.wall_epoch_us.set(epoch_us);
    inner.wall_mono_ns.set(now_ns);
    epoch_us
  } else {
    inner.wall_epoch_us.get().saturating_add(elapsed_ns / 1_000)
  }
}

/// Anchors the cached wall clock to `epoch_us` at the current monotonic reading.
///
/// While pinned, park and reclaim boundaries advance deterministically via the
/// monotonic clock without resetting back to host `SystemTime`.
#[cfg(feature = "std")]
#[inline]
pub(super) fn set_wall_clock_us_inner(inner: &CoreInner, epoch_us: u64) {
  let now_ns = fresh_now_ns(inner);
  inner.wall_epoch_us.set(epoch_us);
  inner.wall_mono_ns.set(now_ns);
  inner.wall_stale.set(false);
  inner.wall_pinned.set(true);
}

/// Clears any explicit wall-clock pin and marks the cache stale for host resync.
#[cfg(feature = "std")]
#[inline]
pub(super) fn reset_wall_clock_inner(inner: &CoreInner) {
  inner.wall_pinned.set(false);
  inner.wall_stale.set(true);
}

impl CoreContext {
  /// Lazily cached Unix epoch wall clock in microseconds.
  ///
  /// Refreshes via `SystemTime::now()` only after a blocking reactor park or
  /// once at least one second elapsed since the prior sync; intra-second turns
  /// advance deterministically via the monotonic clock at zero syscall cost.
  #[cfg(feature = "std")]
  #[inline]
  pub fn wall_clock_us(&self) -> u64 {
    wall_clock_us_inner(self.inner())
  }

  /// Lazily cached Unix epoch wall clock in milliseconds.
  #[cfg(feature = "std")]
  #[inline]
  pub fn wall_clock_ms(&self) -> u64 {
    self.wall_clock_us() / 1_000
  }

  /// Pins the cached wall clock to `epoch_us` at the current monotonic instant.
  #[cfg(feature = "std")]
  #[inline]
  pub fn set_wall_clock_us(&self, epoch_us: u64) {
    set_wall_clock_us_inner(self.inner(), epoch_us);
  }

  /// Clears any explicit wall-clock override and restores automatic host resync.
  #[cfg(feature = "std")]
  #[inline]
  pub fn reset_wall_clock(&self) {
    reset_wall_clock_inner(self.inner());
  }

  /// Reports whether the wall clock is pinned to an explicit override.
  #[cfg(feature = "std")]
  #[inline]
  pub fn is_wall_pinned(&self) -> bool {
    self.inner().wall_pinned.get()
  }

  /// Clears any explicit wall-clock override on the currently entered context.
  #[cfg(feature = "std")]
  #[inline]
  pub(crate) fn try_reset_current_wall_clock() -> Result<(), ExecError> {
    let ptr = current_ctx().ok_or(ExecError::NoExecutor)?;
    // SAFETY: an entered context block stays live for the duration of this call.
    reset_wall_clock_inner(unsafe { ptr.as_ref() });
    Ok(())
  }

  /// Marks the cached wall clock stale after exiting a blocking reactor park.
  #[cfg(feature = "std")]
  #[inline]
  pub(crate) fn mark_wall_stale(&self) {
    self.inner().wall_stale.set(true);
  }

  /// Reports whether the cached wall clock is already marked stale.
  #[cfg(feature = "std")]
  #[inline]
  pub(crate) fn is_wall_stale(&self) -> bool {
    self.inner().wall_stale.get()
  }

  /// Reports whether at least `threshold_ns` elapsed since the last wall sync.
  #[cfg(feature = "std")]
  #[inline]
  pub(crate) fn wall_elapsed_ge(&self, now_ns: u64, threshold_ns: u64) -> bool {
    now_ns.saturating_sub(self.inner().wall_mono_ns.get()) >= threshold_ns
  }
}

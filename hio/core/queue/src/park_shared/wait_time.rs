//! Platform-independent deadline arithmetic for finite OS waits.
//!
//! Separated from the Windows backend so the millisecond rounding and the
//! infinite-wait sentinel guard can be checked on any host.

use core::time::Duration;
use std::time::Instant;

/// Sentinel the OS reads as "wait forever".
pub const INFINITE_MS: u32 = u32::MAX;
/// Largest finite span honored per deadline; absurd durations saturate here
/// instead of collapsing into an infinite wait.
pub const MAX_WAIT: Duration = Duration::from_secs(INFINITE_MS as u64);
/// Largest finite millisecond value passed to a system call.
const MAX_FINITE_MS: u32 = INFINITE_MS - 1;
const NANOS_PER_MS: u128 = 1_000_000;

/// Converts a caller timeout into a deadline, saturating huge spans.
///
/// A finite `Duration` that the platform `Instant` cannot hold is clamped to
/// the largest representable span instead of degrading to `None`, which the
/// wait loops would read as "wait forever".
pub fn deadline_of(timeout: Option<Duration>) -> Option<Instant> {
  timeout.map(|dur| Instant::now() + dur.min(MAX_WAIT))
}

/// Milliseconds left until `deadline` (zero when past), or `None` when unbounded.
///
/// Rounding up keeps a sub-millisecond remainder parked for one tick, and the
/// saturation at `MAX_FINITE_MS` ensures a finite wait never reaches the
/// infinite sentinel no matter how far away the deadline is.
pub fn remaining_ms(deadline: Option<Instant>, now: Instant) -> Option<u32> {
  deadline.map(|dl| {
    let left = dl.saturating_duration_since(now);
    if left.is_zero() {
      return 0;
    }
    left
      .as_nanos()
      .div_ceil(NANOS_PER_MS)
      .clamp(1, u128::from(MAX_FINITE_MS)) as u32
  })
}

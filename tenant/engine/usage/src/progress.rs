//! Wall-clock settleable hour calculation with post-hour grace window.

use crate::HOUR_MS;

/// Default post-hour grace window (10 minutes) before an hour settles.
pub const SETTLE_GRACE_MS: u64 = 10 * 60_000;

/// Exclusive UTC hour safe for billing settlement given a physical clock and grace.
#[inline]
#[must_use]
pub const fn settleable_hour_from_ms(physical_now_ms: u64, grace_ms: u64) -> u64 {
  physical_now_ms.saturating_sub(grace_ms) / HOUR_MS
}

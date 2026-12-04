//! Coarse wall-clock helpers.

use coarsetime::Clock;

/// Microseconds since the Unix epoch from the coarse clock.
///
/// The value only moves forward and is cheap enough for cache expiry and
/// deadline checks; latency measurement uses [`std::time::Instant`] instead.
#[inline]
pub fn now_us() -> i64 {
  i64::try_from(Clock::now_since_epoch().as_micros()).unwrap_or(i64::MAX)
}

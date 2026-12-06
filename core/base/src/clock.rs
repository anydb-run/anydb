//! Coarse wall-clock helpers.
//!
//! [`now_us`] serves low-overhead Unix wall-clock reads: the infrastructure
//! core calls [`update_wall_clock`] periodically and every other caller reads
//! the cached value, which never panics on a misconfigured system clock.

use std::time::{SystemTime, UNIX_EPOCH};

use coarsetime::Clock;

/// Microseconds since the Unix epoch from the cached coarse wall clock.
///
/// The value is refreshed by [`update_wall_clock`] from the infrastructure
/// core. Before the first refresh it falls back to one `SystemTime::now()`
/// read and never panics on a clock set before 1970.
#[inline]
pub fn now_us() -> i64 {
  let cached = Clock::recent_since_epoch().as_micros();
  let micro = if cached == 0 {
    SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map_or(0, |elapsed| {
        u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX)
      })
  } else {
    cached
  };
  i64::try_from(micro).unwrap_or(i64::MAX)
}

/// Milliseconds since the Unix epoch from the cached coarse wall clock.
///
/// The cached value is refreshed by [`update_wall_clock`], so callers on a hot
/// path never issue a `SystemTime::now()` syscall per timestamp.
#[inline]
pub fn now_ms() -> u64 {
  u64::try_from(now_us()).unwrap_or(0) / 1000
}

/// Refreshes the cached coarse Unix wall clock.
///
/// The infrastructure core owns the cadence so hot paths never call
/// `SystemTime::now()`.
#[inline]
pub fn update_wall_clock() {
  Clock::update();
}

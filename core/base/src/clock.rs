//! Coarse monotonic and wall-clock helpers.
//!
//! Deadline checks, idle connection expiry and lease timeouts measure elapsed
//! monotonic time, so they use [`now_mono_us`] backed by
//! `coarsetime::Instant` (`CLOCK_MONOTONIC_COARSE` on Linux). [`now_us`] only
//! serves low-overhead Unix wall-clock reads: the infrastructure core calls
//! [`update_wall_clock`] periodically and every other caller reads the cached
//! value, which never panics on a misconfigured system clock.

use std::time::{SystemTime, UNIX_EPOCH};

use coarsetime::{Clock, Duration, Instant};

/// Microseconds since an unspecified monotonic origin from the coarse clock.
///
/// The value only moves forward, so it is safe for cache expiry, idle
/// connection deadlines and lease deadlines. It is never compared against a
/// wall-clock timestamp.
#[inline]
pub fn now_mono_us() -> i64 {
  let ticks = Instant::now().as_ticks();
  i64::try_from(Duration::from_ticks(ticks).as_micros()).unwrap_or(i64::MAX)
}

/// Microseconds since the Unix epoch from the cached coarse wall clock.
///
/// The value is refreshed by [`update_wall_clock`] from the infrastructure
/// core. Before the first refresh it falls back to one `SystemTime::now()`
/// read and never panics on a clock set before 1970. Use [`now_mono_us`] for
/// deadlines that must not be disturbed by NTP steps.
#[inline]
pub fn now_us() -> i64 {
  let cached = Clock::recent_since_epoch().as_micros();
  let micros = if cached == 0 {
    SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map_or(0, |elapsed| {
        u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX)
      })
  } else {
    cached
  };
  i64::try_from(micros).unwrap_or(i64::MAX)
}

/// Refreshes the cached coarse Unix wall clock.
///
/// The infrastructure core owns the cadence so hot paths never call
/// `SystemTime::now()`.
#[inline]
pub fn update_wall_clock() {
  Clock::update();
}

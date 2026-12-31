//! Coarse wall-clock helpers backed by the executor clock.
//!
//! The `hio` executor already maintains a lazily calibrated Unix wall clock
//! beside its monotonic wheel, so this module only forwards to it. A caller
//! outside any executor keeps working through a one-shot system read instead of
//! panicking, and the public signatures stay stable for every front end.

use std::time::{SystemTime, UNIX_EPOCH};

use hio_exec::{try_reset_wall_clock, try_wall_clock_us};

/// Reads the operating-system clock once, clamping a pre-1970 clock to zero.
fn system_epoch_us() -> u64 {
  SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |elapsed| {
      u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX)
    })
}

/// Microseconds since the Unix epoch from the executor's cached wall clock.
///
/// Inside a reactor the value costs no syscall; outside one it falls back to a
/// single `SystemTime::now()` and never panics on a clock set before 1970.
#[inline]
pub fn now_us() -> i64 {
  let micro = try_wall_clock_us().unwrap_or_else(|_| system_epoch_us());
  i64::try_from(micro).unwrap_or(i64::MAX)
}

/// Milliseconds since the Unix epoch from the executor's cached wall clock.
#[inline]
pub fn now_ms() -> u64 {
  u64::try_from(now_us()).unwrap_or(0) / 1000
}

/// Forces the executor's cached wall clock to the current system time.
///
/// The executor self-calibrates after a park or once a second has elapsed, so
/// this hook only matters for an infrastructure core that wants a fresh epoch
/// before publishing it. Outside a reactor it does nothing.
#[inline]
pub fn update_wall_clock() {
  if try_reset_wall_clock().is_ok() {
    let _ = try_wall_clock_us();
  }
}

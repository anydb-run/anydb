//! Pure tuning rules shared by the topology, loop and file layers.
//!
//! The rules here are allocation free and platform neutral, so the same code
//! runs on every host in a unit test. The macOS-only layers supply the probe
//! results and apply the decisions; a non-Darwin test host still pins the
//! rounding and fallback arithmetic.

use core::time::Duration;
use std::ffi::OsStr;

use hio_trait::NS_PER_SEC;

/// Smallest base page any supported target reports.
pub(crate) const MIN_PAGE_BYTE: u32 = 4096;

/// Quality-of-service class of interactive work, from `sys/qos.h`.
#[cfg(target_os = "macos")]
pub(crate) const QOS_USER_INTERACTIVE: u32 = 0x21;

/// Quality-of-service class of utility work, from `sys/qos.h`.
#[cfg(target_os = "macos")]
pub(crate) const QOS_UTILITY: u32 = 0x11;

/// Largest end offset Darwin's signed `off_t` can express.
///
/// This is the same bound `file_alloc` checks against before it calls
/// `F_PREALLOCATE`, so a widened span stays inside the syscall's own range.
#[cfg(feature = "fs")]
const MAX_OFF: u64 = i64::MAX as u64;

/// Quality-of-service class the event loop requests.
#[cfg(target_os = "macos")]
#[inline]
pub(crate) const fn event_loop_qos() -> u32 {
  QOS_USER_INTERACTIVE
}

/// Quality-of-service class a blocking or file worker requests.
///
/// Utility class keeps background worker activity below the loop's interactive
/// priority and matches [`crate::topo::apply_background_qos`].
#[cfg(target_os = "macos")]
#[inline]
pub(crate) const fn background_qos() -> u32 {
  QOS_UTILITY
}

/// Rounds a bounded wait up to a whole timer tick.
///
/// `kevent64` has no sub-tick timer of its own: a caller that asks for less than
/// one tick would wake before the wheel advanced and only burn a syscall, so the
/// wait is lengthened to the tick that will really expire. An unbounded or zero
/// wait stays untouched, and a rounding that overflows saturates instead of
/// wrapping.
pub(crate) fn wait_timeout(timeout: Duration, tick_ns: u64) -> Duration {
  if timeout.is_zero() || tick_ns == 0 {
    return timeout;
  }
  let tick = u128::from(tick_ns);
  let rounded = timeout.as_nanos().div_ceil(tick).saturating_mul(tick);
  let Ok(sec) = u64::try_from(rounded / u128::from(NS_PER_SEC)) else {
    return Duration::MAX;
  };
  // The remainder is below one second, so the nanosecond field always fits.
  let nsec = (rounded % u128::from(NS_PER_SEC)) as u32;
  Duration::new(sec, nsec)
}

/// Expands `[off, off + len)` to whole `align` granules within [`MAX_OFF`].
///
/// Returns `None` when the rounded end is not representable or exceeds the
/// signed `off_t` bound of the syscall, so the caller keeps the original span
/// instead of reserving one its syscall cannot express. Widening must never
/// turn a representable request into an unrepresentable one: a range that
/// already fits stays untouched when its rounded end would cross the bound.
#[cfg(feature = "fs")]
pub(crate) fn align_span(off: u64, len: u64, align: u64) -> Option<(u64, u64)> {
  if len == 0 || align <= 1 {
    return Some((off, len));
  }
  let start = off / align * align;
  let end = off.checked_add(len)?.checked_add(align - 1)? / align * align;
  (end <= MAX_OFF).then(|| (start, end - start))
}

/// Parses a boolean environment switch such as `HIO_LOW_POWER`.
///
/// Any non-empty value other than `0` turns the switch on, matching the runtime
/// builder, so both `1` and `true` work.
pub(crate) fn env_flag_os(value: Option<&OsStr>) -> bool {
  value.is_some_and(|text| !text.is_empty() && text != OsStr::new("0"))
}

/// Selects the base page from a raw sysctl answer and a cached fallback.
///
/// A missing or implausibly small sysctl result keeps the fallback, and both
/// paths stay at or above [`MIN_PAGE_BYTE`].
pub(crate) fn page_byte_from(raw: Option<u32>, fallback: u32) -> u32 {
  match raw {
    Some(size) if size >= MIN_PAGE_BYTE => size,
    _ => fallback.max(MIN_PAGE_BYTE),
  }
}

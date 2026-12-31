//! Shared HLC timestamp helpers for transaction watermarks.

use hlc_clock::HlcTs;

/// Returns the greatest timestamp strictly below `ts`, saturating at [`HlcTs::ZERO`].
///
/// A zero logical counter borrows from the previous millisecond, whose logical counter
/// starts at its maximum value. [`HlcTs::ZERO`] has no predecessor and maps to itself.
#[inline]
#[must_use]
pub const fn prev_ts(ts: HlcTs) -> HlcTs {
  if ts.logical > 0 {
    HlcTs::new(ts.physical_ms, ts.logical - 1)
  } else if ts.physical_ms > 0 {
    HlcTs::new(ts.physical_ms - 1, u32::MAX)
  } else {
    HlcTs::ZERO
  }
}

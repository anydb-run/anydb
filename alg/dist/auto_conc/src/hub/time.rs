//! Millisecond conversion helper.

use std::time::Duration;

#[inline]
pub(in crate::hub) fn duration_ms(d: Duration) -> u64 {
  d.as_millis().min(u128::from(u64::MAX)) as u64
}

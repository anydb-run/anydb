//! MariaDB `DATETIME(p)` / `TIMESTAMP(p)` fractional seconds precision.

use crate::error::{Error, Result};

/// Largest fractional seconds precision MariaDB accepts.
pub const MAX_FSP: u8 = 6;

/// Microseconds in one second.
const MICRO_PER_SEC: i64 = 1_000_000;

/// Validates a fractional seconds precision in `0..=6`.
pub const fn validate_fsp(fsp: u32) -> Result<u8> {
  if let 0..=6 = fsp {
    Ok(fsp as u8)
  } else {
    Err(Error::InvalidArgument(
      "fractional seconds precision must be 0..=6",
    ))
  }
}

/// Rounds a microsecond timestamp to `fsp` fractional digits.
///
/// Sub-precision microseconds are rounded half away from zero, matching the
/// rounding MariaDB applies when a value has more fractional digits than the
/// `DATETIME(p)` / `TIMESTAMP(p)` column stores.
pub fn round_micros(timestamp_micro: i64, fsp: u8) -> Result<i64> {
  let fsp = validate_fsp(u32::from(fsp))?;
  if fsp == MAX_FSP {
    return Ok(timestamp_micro);
  }
  let unit = 10_i64.pow(u32::from(MAX_FSP - fsp));
  let half = unit / 2;
  let rounded = if timestamp_micro >= 0 {
    timestamp_micro.saturating_add(half) / unit * unit
  } else {
    timestamp_micro.saturating_sub(half) / unit * unit
  };
  Ok(rounded)
}

/// Splits a microsecond timestamp into whole seconds and its fractional part.
pub fn split_micros(timestamp_micro: i64) -> (i64, i64) {
  (
    timestamp_micro.div_euclid(MICRO_PER_SEC),
    timestamp_micro.rem_euclid(MICRO_PER_SEC),
  )
}

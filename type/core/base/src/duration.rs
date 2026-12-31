//! Duration literals shared by CLI flags and SQL timeout GUCs.
//!
//! Both entry points historically parsed `500ms`, `1.5s` and `2min` with
//! slightly different rules. This module keeps one deterministic scan: no
//! regular expression, no locale folding, and an explicit overflow check so a
//! huge literal cannot wrap into a tiny timeout.

use crate::error::{Error, Result};

/// Parses a duration literal into whole milliseconds.
///
/// Accepted suffixes are `ms` (default), `s`, `m`/`min`, `h` and `d`, matched
/// ASCII case-insensitively. A bare number is milliseconds. Fractional values
/// are rounded to the nearest millisecond, and a positive value that rounds to
/// zero becomes one millisecond instead of silently disabling a timeout.
pub fn parse_duration_ms(value: &str) -> Result<u64> {
  let text = value
    .trim()
    .trim_matches(|ch: char| ch == '\'' || ch == ';')
    .trim();
  if text.is_empty() {
    return Err(Error::InvalidParameter("empty duration"));
  }
  let split = text
    .find(|ch: char| !ch.is_ascii_digit() && ch != '.')
    .unwrap_or(text.len());
  let (number, suffix) = text.split_at(split);
  if number.is_empty() || number == "." {
    return Err(Error::InvalidParameter("invalid duration"));
  }
  let unit_ms = match suffix.trim().to_ascii_lowercase().as_str() {
    "" | "ms" => 1_u64,
    "s" => 1_000,
    "m" | "min" => 60_000,
    "h" => 3_600_000,
    "d" => 86_400_000,
    _ => return Err(Error::InvalidParameter("unknown duration suffix")),
  };
  if number.bytes().all(|byte| byte.is_ascii_digit()) {
    let amount: u64 = number
      .parse()
      .map_err(|_| Error::InvalidParameter("invalid duration"))?;
    let ms = amount
      .checked_mul(unit_ms)
      .ok_or(Error::InvalidParameter("duration overflows milliseconds"))?;
    return Ok(if amount > 0 && ms == 0 { 1 } else { ms });
  }
  let amount: f64 = number
    .parse()
    .map_err(|_| Error::InvalidParameter("invalid duration"))?;
  if !amount.is_finite() || amount < 0.0 {
    return Err(Error::InvalidParameter("invalid duration"));
  }
  let total = amount * unit_ms as f64;
  if total > u64::MAX as f64 {
    return Err(Error::InvalidParameter("duration overflows milliseconds"));
  }
  let ms = total.round() as u64;
  Ok(if amount > 0.0 && ms == 0 { 1 } else { ms })
}

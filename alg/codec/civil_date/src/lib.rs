//! Zero-dependency `#![no_std]` proleptic Gregorian calendar primitives and
//! optional RFC 2822 / RFC 5322 UTC date formatting and parsing.

#![no_std]
#![forbid(unsafe_code)]
#![deny(missing_docs)]

#[cfg(feature = "rfc2822")]
mod rfc2822;

#[cfg(feature = "rfc2822")]
pub use rfc2822::{
  format_http_date_gmt, format_rfc2822_utc, is_valid_weekday_abbrev, parse_hms, parse_month_abbrev,
  parse_rfc2822_ms,
};

/// Returns `true` if `year` is a leap year in the proleptic Gregorian calendar.
#[inline]
#[must_use]
pub const fn is_leap_year(year: i64) -> bool {
  (year % 4 == 0 && year % 100 != 0) || year % 400 == 0
}

/// Returns the number of days in `(year, month)` (`1..=12`), or `0` for invalid months.
#[inline]
#[must_use]
pub const fn days_in_month(year: i64, month: u8) -> u8 {
  match month {
    1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
    4 | 6 | 9 | 11 => 30,
    2 => {
      if is_leap_year(year) {
        29
      } else {
        28
      }
    }
    _ => 0,
  }
}

/// Converts a proleptic Gregorian `(year, month, day)` date to days since `1970-01-01`.
///
/// Uses Howard Hinnant's `days_from_civil` integer algorithm.
///
/// Callers must pass `month` in `1..=12`, `day` in `1..=31`, and `year` within
/// the `i64`-representable day span (roughly `|year| <= 2.5e16`, which covers
/// all `i32` years and `i32` day counts without overflow).
#[inline]
#[must_use]
pub const fn days_from_civil(year: i64, month: u8, day: u8) -> i64 {
  let y = year - if month <= 2 { 1 } else { 0 };
  let era = y.div_euclid(400);
  let yoe = y - era * 400;
  let m = month as i64;
  let d = day as i64;
  let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
  let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
  era * 146_097 + doe - 719_468
}

/// Converts days since `1970-01-01` to a proleptic Gregorian `(year, month, day)` tuple.
///
/// Uses Howard Hinnant's `civil_from_days` integer algorithm.
///
/// Valid for `days <= i64::MAX - 719_468` (which covers the full `i32` day range
/// without `i64` overflow).
#[inline]
#[must_use]
pub const fn civil_from_days(days: i64) -> (i64, u8, u8) {
  let z = days + 719_468;
  let era = z.div_euclid(146_097);
  let doe = z - era * 146_097;
  let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
  let y = yoe + era * 400;
  let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
  let mp = (5 * doy + 2) / 153;
  let d = doy - (153 * mp + 2) / 5 + 1;
  let m = if mp < 10 { mp + 3 } else { mp - 9 };
  let year = y + if m <= 2 { 1 } else { 0 };
  (year, m as u8, d as u8)
}

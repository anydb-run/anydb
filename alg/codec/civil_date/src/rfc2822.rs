use core::fmt::{self, Write};

use crate::{civil_from_days, days_from_civil, days_in_month};

const WEEKDAYS: [&str; 7] = ["Thu", "Fri", "Sat", "Sun", "Mon", "Tue", "Wed"];
const MONTHS: [&str; 12] = [
  "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
];

fn format_utc_suffix(epoch_ms: u64, suffix: &str, out: &mut impl Write) -> fmt::Result {
  let secs = epoch_ms / 1_000;
  let day_secs = secs % 86_400;
  let hour = day_secs / 3_600;
  let min = (day_secs % 3_600) / 60;
  let sec = day_secs % 60;

  let days_u64 = secs / 86_400;
  let wday = WEEKDAYS[(days_u64 % 7) as usize];
  let days = days_u64 as i64;

  let (year, month, day) = civil_from_days(days);
  let mon = MONTHS[usize::from(month.saturating_sub(1).min(11))];

  write!(
    out,
    "{wday}, {day:02} {mon} {year:04} {hour:02}:{min:02}:{sec:02} {suffix}"
  )
}

/// Formats a millisecond Unix timestamp as an RFC 2822 / RFC 5322 UTC date string.
pub fn format_rfc2822_utc(epoch_ms: u64, out: &mut impl Write) -> fmt::Result {
  format_utc_suffix(epoch_ms, "+0000", out)
}

/// Formats a millisecond Unix timestamp as an HTTP IMF-fixdate (`GMT`) string.
pub fn format_http_date_gmt(epoch_ms: u64, out: &mut impl Write) -> fmt::Result {
  format_utc_suffix(epoch_ms, "GMT", out)
}

/// Parses an RFC 2822 / RFC 5322 date-time string into Unix epoch milliseconds.
///
/// Only ASCII horizontal whitespace (`' '` and `'\t'`) is accepted as field
/// whitespace (FWS). Validates calendar month lengths (including leap-year
/// February rules), balanced parenthesized trailing comments free of ASCII
/// control characters, and rejects dates whose UTC timestamp is before
/// `1970-01-01T00:00:00Z`.
///
/// An optional leading weekday prefix is checked to be a valid three-letter
/// English weekday abbreviation (`Mon`..`Sun`, case-insensitive), but is
/// intentionally not cross-checked against the computed calendar weekday for
/// compatibility with lenient mail headers.
#[must_use]
pub fn parse_rfc2822_ms(raw: &str) -> Option<u64> {
  let clean = match raw.split_once(',') {
    Some((wday, rest)) => {
      if !is_valid_weekday_abbrev(trim_ascii_fws(wday)) {
        return None;
      }
      trim_ascii_fws_start(rest)
    }
    None => trim_ascii_fws_start(raw),
  };

  let (day_str, rest) = next_ascii_token(clean)?;
  let (mon_str, rest) = next_ascii_token(rest)?;
  let (year_str, rest) = next_ascii_token(rest)?;
  let (time_str, rest) = next_ascii_token(rest)?;

  if !(1..=2).contains(&day_str.len()) {
    return None;
  }
  let day = u8::try_from(parse_ascii_digits(day_str)?).ok()?;
  let month = parse_month_abbrev(mon_str)?;
  if year_str.len() != 4 {
    return None;
  }
  let year = i64::from(parse_ascii_digits(year_str)?);
  if !(1969..=9999).contains(&year) {
    return None;
  }

  let max_day = days_in_month(year, month);
  if day == 0 || day > max_day {
    return None;
  }

  let (hour, min, sec) = parse_hms(time_str)?;

  let tail = trim_ascii_fws_start(rest);
  let tz_offset_secs = if tail.is_empty() {
    0
  } else if tail.starts_with('(') {
    if !is_valid_trailing_comments(tail) {
      return None;
    }
    0
  } else {
    let (tz_token, after_tz) = next_ascii_token(tail)?;
    let off = parse_tz_offset_secs(tz_token)?;
    let comment_tail = trim_ascii_fws_start(after_tz);
    if !comment_tail.is_empty() && !is_valid_trailing_comments(comment_tail) {
      return None;
    }
    off
  };

  let days = days_from_civil(year, month, day);
  let secs = days
    .checked_mul(86_400)?
    .checked_add(i64::from(hour) * 3_600 + i64::from(min) * 60 + i64::from(sec))?
    .checked_sub(tz_offset_secs)?;
  u64::try_from(secs).ok()?.checked_mul(1_000)
}

#[inline]
const fn is_ascii_fws(b: u8) -> bool {
  b == b' ' || b == b'\t'
}

fn trim_ascii_fws_start(s: &str) -> &str {
  let bytes = s.as_bytes();
  let mut i = 0;
  while i < bytes.len() && is_ascii_fws(bytes[i]) {
    i += 1;
  }
  &s[i..]
}

fn trim_ascii_fws(s: &str) -> &str {
  let s = trim_ascii_fws_start(s);
  let bytes = s.as_bytes();
  let mut end = bytes.len();
  while end > 0 && is_ascii_fws(bytes[end - 1]) {
    end -= 1;
  }
  &s[..end]
}

fn next_ascii_token(s: &str) -> Option<(&str, &str)> {
  let s = trim_ascii_fws_start(s);
  if s.is_empty() {
    return None;
  }
  let bytes = s.as_bytes();
  let mut i = 0;
  while i < bytes.len() && !is_ascii_fws(bytes[i]) {
    i += 1;
  }
  Some((&s[..i], &s[i..]))
}

/// Validates a three-letter English weekday abbreviation (`Mon`..`Sun`, case-insensitive).
#[must_use]
pub const fn is_valid_weekday_abbrev(raw: &str) -> bool {
  let b = raw.as_bytes();
  if b.len() != 3 {
    return false;
  }
  let lower = [
    b[0].to_ascii_lowercase(),
    b[1].to_ascii_lowercase(),
    b[2].to_ascii_lowercase(),
  ];
  matches!(
    &lower,
    b"mon" | b"tue" | b"wed" | b"thu" | b"fri" | b"sat" | b"sun"
  )
}

/// Parses a three-letter English month abbreviation (`Jan`..`Dec`, case-insensitive).
#[must_use]
pub const fn parse_month_abbrev(raw: &str) -> Option<u8> {
  let b = raw.as_bytes();
  if b.len() != 3 {
    return None;
  }
  let lower = [
    b[0].to_ascii_lowercase(),
    b[1].to_ascii_lowercase(),
    b[2].to_ascii_lowercase(),
  ];
  match &lower {
    b"jan" => Some(1),
    b"feb" => Some(2),
    b"mar" => Some(3),
    b"apr" => Some(4),
    b"may" => Some(5),
    b"jun" => Some(6),
    b"jul" => Some(7),
    b"aug" => Some(8),
    b"sep" => Some(9),
    b"oct" => Some(10),
    b"nov" => Some(11),
    b"dec" => Some(12),
    _ => None,
  }
}

fn parse_ascii_digits(s: &str) -> Option<u32> {
  if s.is_empty() {
    return None;
  }
  let mut val = 0_u32;
  for &b in s.as_bytes() {
    if !b.is_ascii_digit() {
      return None;
    }
    val = val.checked_mul(10)?.checked_add(u32::from(b - b'0'))?;
  }
  Some(val)
}

/// Parses an `HH:MM[:SS]` clock value into zero-allocation hour, minute, and second fields.
///
/// Hours accept one or two digits, minutes and optional seconds require two digits,
/// and leap seconds up to `60` are accepted for RFC 2822 compatibility.
#[must_use]
pub fn parse_hms(raw: &str) -> Option<(u8, u8, u8)> {
  let mut parts = raw.split(':');
  let hour_str = parts.next()?;
  let min_str = parts.next()?;
  let sec_str = parts.next();
  if parts.next().is_some() {
    return None;
  }
  if !(1..=2).contains(&hour_str.len()) || min_str.len() != 2 {
    return None;
  }
  let hour = u8::try_from(parse_ascii_digits(hour_str)?).ok()?;
  let min = u8::try_from(parse_ascii_digits(min_str)?).ok()?;
  let sec = match sec_str {
    Some(s) => {
      if s.len() != 2 {
        return None;
      }
      u8::try_from(parse_ascii_digits(s)?).ok()?
    }
    None => 0,
  };
  if hour >= 24 || min >= 60 || sec >= 61 {
    return None;
  }
  Some((hour, min, sec))
}

fn parse_tz_offset_secs(tz: &str) -> Option<i64> {
  let bytes = tz.as_bytes();
  if tz.is_ascii() && bytes.len() == 5 && (bytes[0] == b'+' || bytes[0] == b'-') {
    let th = i64::from(parse_ascii_digits(&tz[1..3])?);
    let tm = i64::from(parse_ascii_digits(&tz[3..5])?);
    if !(0..24).contains(&th) || !(0..60).contains(&tm) {
      return None;
    }
    let total = th * 3_600 + tm * 60;
    return Some(if bytes[0] == b'-' { -total } else { total });
  }
  if tz.eq_ignore_ascii_case("utc")
    || tz.eq_ignore_ascii_case("gmt")
    || tz.eq_ignore_ascii_case("ut")
    || tz.eq_ignore_ascii_case("z")
  {
    return Some(0);
  }
  if tz.eq_ignore_ascii_case("edt") {
    return Some(-4 * 3_600);
  }
  if tz.eq_ignore_ascii_case("est") || tz.eq_ignore_ascii_case("cdt") {
    return Some(-5 * 3_600);
  }
  if tz.eq_ignore_ascii_case("cst") || tz.eq_ignore_ascii_case("mdt") {
    return Some(-6 * 3_600);
  }
  if tz.eq_ignore_ascii_case("mst") || tz.eq_ignore_ascii_case("pdt") {
    return Some(-7 * 3_600);
  }
  if tz.eq_ignore_ascii_case("pst") {
    return Some(-8 * 3_600);
  }
  None
}

fn is_valid_trailing_comments(s: &str) -> bool {
  let mut depth = 0_u32;
  let mut saw_comment = false;
  for &b in s.as_bytes() {
    if (b < 0x20 && !is_ascii_fws(b)) || b == 0x7f {
      return false;
    }
    if depth == 0 {
      if is_ascii_fws(b) {
        continue;
      }
      if b == b'(' {
        depth = 1;
        saw_comment = true;
      } else {
        return false;
      }
    } else if b == b'(' {
      depth = depth.saturating_add(1);
    } else if b == b')' {
      depth -= 1;
    }
  }
  saw_comment && depth == 0
}

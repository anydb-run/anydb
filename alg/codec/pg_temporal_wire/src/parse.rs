//! PostgreSQL temporal text parsers for `date`, `time`, `timetz`, `timestamp`,
//! `timestamptz`, and `interval`.

use crate::{
  MICRO_PER_DAY, MICRO_PER_SEC, PgDate, PgTimestamp, day_from_civil,
  error::{Error, Result},
};

/// Largest proleptic Gregorian year magnitude accepted from untrusted text.
///
/// Covers the full PostgreSQL `date` range while keeping `i64` day arithmetic
/// well clear of overflow.
const YEAR_LIMIT: i64 = 6_000_000;

/// Maximum valid fixed UTC timezone offset magnitude in seconds (`15:59:59`).
pub(crate) const MAX_TZ_OFFSET_SEC: i32 = 15 * 3_600 + 59 * 60 + 59;

/// Parses a PostgreSQL `date` literal into [`PgDate`].
///
/// Supports `infinity`, `+infinity`, `-infinity`, trailing `BC`, and `YYYY-MM-DD`
/// with strict ASCII digit validation (rejecting illegal leading `+` signs on
/// numeric fields).
pub fn parse_date(text: &str) -> Result<PgDate> {
  let text = text.trim_ascii();
  if let Some(inf) = parse_infinity_kind(text) {
    return Ok(match inf {
      InfinitySign::Pos => PgDate::PosInfinity,
      InfinitySign::Neg => PgDate::NegInfinity,
    });
  }
  let (body, bc) = split_bc(text);
  let day = parse_civil_day(body, bc)?;
  let unix_day = i32::try_from(day).map_err(|_| Error::OutOfRange)?;
  PgDate::validate_unix_day(unix_day)?;
  Ok(PgDate::Finite(unix_day))
}

/// Parses a PostgreSQL `time` literal (`00:00:00` through `24:00:00`) into
/// microseconds since midnight, rounding fractional digits beyond six places.
pub fn parse_time(text: &str) -> Result<i64> {
  let micro = parse_clock_parts(text, false)?;
  if !(0..=MICRO_PER_DAY).contains(&micro) {
    return Err(Error::InvalidTime);
  }
  Ok(micro)
}

/// Parses a PostgreSQL `timetz` literal into `(micro_since_midnight, offset_sec_east)`.
pub fn parse_time_tz(text: &str) -> Result<(i64, i32)> {
  let text = text.trim_ascii();
  let (body, offset) = split_tz_offset(text)?;
  let micro = parse_time(body).map_err(|err| match err {
    Error::InvalidTime => Error::InvalidTimeTz,
    other => other,
  })?;
  Ok((micro, offset))
}

/// Parses a PostgreSQL `timestamp` (without time zone) literal into [`PgTimestamp`].
///
/// Any valid trailing numeric or `Z` zone offset is validated and ignored,
/// matching PostgreSQL's `timestamp without time zone` behavior.
pub fn parse_timestamp(text: &str) -> Result<PgTimestamp> {
  let text = text.trim_ascii();
  if let Some(inf) = parse_infinity_kind(text) {
    return Ok(match inf {
      InfinitySign::Pos => PgTimestamp::PosInfinity,
      InfinitySign::Neg => PgTimestamp::NegInfinity,
    });
  }
  let (body, bc, _offset_sec) = parse_timestamp_parts(text)?;
  let local = parse_local_timestamp_micro(body, bc, Error::InvalidTimestamp)?;
  let micro = i64::try_from(local).map_err(|_| Error::OutOfRange)?;
  PgTimestamp::validate_unix_micro(micro)?;
  Ok(PgTimestamp::Finite(micro))
}

/// Parses a PostgreSQL `timestamptz` (with time zone) literal into UTC [`PgTimestamp`].
pub fn parse_timestamp_tz(text: &str) -> Result<PgTimestamp> {
  let text = text.trim_ascii();
  if let Some(inf) = parse_infinity_kind(text) {
    return Ok(match inf {
      InfinitySign::Pos => PgTimestamp::PosInfinity,
      InfinitySign::Neg => PgTimestamp::NegInfinity,
    });
  }
  let (body, bc, offset_sec) = parse_timestamp_parts(text)?;
  let local = parse_local_timestamp_micro(body, bc, Error::InvalidTimestampTz)?;
  let utc_i128 = local - i128::from(offset_sec) * i128::from(MICRO_PER_SEC);
  let utc_micro = i64::try_from(utc_i128).map_err(|_| Error::OutOfRange)?;
  PgTimestamp::validate_unix_micro(utc_micro)?;
  Ok(PgTimestamp::Finite(utc_micro))
}

/// Splits a trailing numeric (`±H[H][:MM[:SS]]` / `±HHMM[SS]`) or `Z`/`z` UTC
/// zone offset from a date, time, or timestamp literal.
///
/// Returns `(body_without_offset, offset_seconds_east_of_utc)`.
pub fn split_tz_offset(text: &str) -> Result<(&str, i32)> {
  if let Some(body) = text.strip_suffix(['Z', 'z']) {
    let body = body.trim_ascii();
    if body.is_empty() {
      return Err(Error::InvalidTimeZoneOffset);
    }
    return Ok((body, 0));
  }
  let raw = text.as_bytes();
  let Some(index) = raw.iter().rposition(|&byte| byte == b'+' || byte == b'-') else {
    return Ok((text, 0));
  };
  // A zone offset only follows a time component; without a `:` before the
  // sign, `-` belongs to a date literal such as `2024-01-15`.
  if index == 0 || !text[..index].contains(':') {
    return Ok((text, 0));
  }
  let offset_text = &text[index + 1..];
  if offset_text.is_empty() {
    return Err(Error::InvalidTimeZoneOffset);
  }
  if !offset_text
    .bytes()
    .all(|byte| byte.is_ascii_digit() || byte == b':')
  {
    return Ok((text, 0));
  }
  let offset = parse_utc_offset(raw[index], offset_text)?;
  Ok((text[..index].trim_ascii(), offset))
}

#[derive(Clone, Copy)]
enum InfinitySign {
  Pos,
  Neg,
}

fn parse_infinity_kind(text: &str) -> Option<InfinitySign> {
  if text.eq_ignore_ascii_case("infinity") || text.eq_ignore_ascii_case("+infinity") {
    Some(InfinitySign::Pos)
  } else if text.eq_ignore_ascii_case("-infinity") {
    Some(InfinitySign::Neg)
  } else {
    None
  }
}

#[inline]
pub(crate) fn is_ascii_digit_run(text: &str) -> bool {
  !text.is_empty() && text.bytes().all(|byte| byte.is_ascii_digit())
}

fn split_bc(text: &str) -> (&str, bool) {
  match text.rsplit_once(' ') {
    Some((body, suffix)) if suffix.eq_ignore_ascii_case("BC") => (body.trim_ascii_end(), true),
    _ => (text, false),
  }
}

fn parse_civil_day(body: &str, bc: bool) -> Result<i64> {
  let mut part_iter = body.split('-');
  let year_text = part_iter.next().ok_or(Error::InvalidDate)?;
  let month_text = part_iter.next().ok_or(Error::InvalidDate)?;
  let day_text = part_iter.next().ok_or(Error::InvalidDate)?;
  if part_iter.next().is_some()
    || !is_ascii_digit_run(year_text)
    || !is_ascii_digit_run(month_text)
    || !is_ascii_digit_run(day_text)
    || month_text.len() > 2
    || day_text.len() > 2
  {
    return Err(Error::InvalidDate);
  }
  let year: i64 = year_text.parse().map_err(|_| Error::InvalidDate)?;
  let month: u32 = month_text.parse().map_err(|_| Error::InvalidDate)?;
  let day: u32 = day_text.parse().map_err(|_| Error::InvalidDate)?;
  // PostgreSQL has no year zero: the calendar runs 1 BC directly to 1 AD.
  if !(1..=YEAR_LIMIT).contains(&year) {
    return Err(Error::InvalidDate);
  }
  let civil_year = if bc {
    1_i64.checked_sub(year).ok_or(Error::InvalidDate)?
  } else {
    year
  };
  day_from_civil(civil_year, month, day).ok_or(Error::InvalidDate)
}

fn parse_timestamp_parts(text: &str) -> Result<(&str, bool, i32)> {
  let (rest, bc_after) = split_bc(text);
  let (body, offset_sec) = split_tz_offset(rest)?;
  if bc_after {
    return Ok((body, true, offset_sec));
  }
  let (body, bc_before) = split_bc(body);
  Ok((body, bc_before, offset_sec))
}

fn parse_local_timestamp_micro(body: &str, bc: bool, invalid_err: Error) -> Result<i128> {
  let (day, time) = match body.find(['T', 't', ' ']) {
    Some(idx) => {
      let date_part = body[..idx].trim_ascii_end();
      let time_part = body[idx + 1..].trim_ascii();
      let day = parse_civil_day(date_part, bc).map_err(|_| invalid_err)?;
      let time = parse_time(time_part).map_err(|_| invalid_err)?;
      (day, time)
    }
    None => (parse_civil_day(body, bc).map_err(|_| invalid_err)?, 0),
  };
  Ok(i128::from(day) * i128::from(MICRO_PER_DAY) + i128::from(time))
}

pub(crate) fn parse_clock_parts(text: &str, wide_hour: bool) -> Result<i64> {
  let invalid = if wide_hour {
    Error::InvalidInterval
  } else {
    Error::InvalidTime
  };
  let text = text.trim_ascii();
  let (negative, body) = match text.strip_prefix('-') {
    Some(_) if !wide_hour => return Err(invalid),
    Some(rest) => (true, rest),
    None => match text.strip_prefix('+') {
      Some(_) if !wide_hour => return Err(invalid),
      Some(rest) => (false, rest),
      None => (false, text),
    },
  };
  let (clock, fraction) = match body.split_once('.') {
    Some((clock, fraction)) => {
      if !is_ascii_digit_run(fraction) {
        return Err(invalid);
      }
      (clock, fraction)
    }
    None => (body, ""),
  };
  let mut part_iter = clock.split(':');
  let hour_text = part_iter.next().ok_or(invalid)?;
  let minute_text = part_iter.next().ok_or(invalid)?;
  let second_text = part_iter.next();
  if (!fraction.is_empty() && second_text.is_none())
    || part_iter.next().is_some()
    || !is_ascii_digit_run(hour_text)
    || !is_ascii_digit_run(minute_text)
    || minute_text.len() > 2
  {
    return Err(invalid);
  }
  if !wide_hour && hour_text.len() > 2 {
    return Err(invalid);
  }
  let minute: i64 = minute_text.parse().map_err(|_| invalid)?;
  let second: i64 = match second_text {
    Some(sec_str) => {
      if !is_ascii_digit_run(sec_str) || sec_str.len() > 2 {
        return Err(invalid);
      }
      sec_str.parse().map_err(|_| invalid)?
    }
    None => 0,
  };
  // PostgreSQL allows leap second `:60` (`0..=60`).
  if !(0..60).contains(&minute) || !(0..=60).contains(&second) {
    return Err(invalid);
  }
  let (fraction_micro, carry) = parse_fraction(fraction);
  if !wide_hour {
    let hour: i64 = hour_text.parse().map_err(|_| invalid)?;
    if hour > 24 {
      return Err(invalid);
    }
    if hour == 24 && (minute != 0 || second != 0 || fraction_micro != 0 || carry) {
      return Err(invalid);
    }
  }
  let hour: i128 = hour_text.parse().map_err(|_| Error::OutOfRange)?;
  let carry_us = if carry { i128::from(MICRO_PER_SEC) } else { 0 };
  let mag = hour
    .checked_mul(3_600_000_000)
    .and_then(|us| us.checked_add(i128::from(minute) * 60_000_000))
    .and_then(|us| us.checked_add(i128::from(second) * 1_000_000))
    .and_then(|us| us.checked_add(i128::from(fraction_micro)))
    .and_then(|us| us.checked_add(carry_us))
    .ok_or(Error::OutOfRange)?;
  let signed = if negative { -mag } else { mag };
  i64::try_from(signed).map_err(|_| Error::OutOfRange)
}

/// Parses fractional-second ASCII digits into microseconds, rounding half-up at
/// the 7th fractional digit to match PostgreSQL `TSROUND`.
fn parse_fraction(fraction: &str) -> (i64, bool) {
  let bytes = fraction.as_bytes();
  let mut micro = 0_i64;
  let mut scale = 100_000_i64;
  for &byte in bytes.iter().take(6) {
    micro += i64::from(byte - b'0') * scale;
    scale /= 10;
  }
  if let Some(&seventh) = bytes.get(6)
    && seventh >= b'5'
  {
    micro += 1;
    if micro == MICRO_PER_SEC {
      return (0, true);
    }
  }
  (micro, false)
}

fn parse_utc_offset(sign: u8, offset_text: &str) -> Result<i32> {
  let (hour, minute, second) = if offset_text.contains(':') {
    let mut part_iter = offset_text.split(':');
    let hour_text = part_iter.next().ok_or(Error::InvalidTimeZoneOffset)?;
    let minute_text = part_iter.next().ok_or(Error::InvalidTimeZoneOffset)?;
    let second_text = part_iter.next();
    if part_iter.next().is_some() {
      return Err(Error::InvalidTimeZoneOffset);
    }
    let hour = parse_offset_hour(hour_text)?;
    let minute = parse_offset_two_digits(minute_text)?;
    let second = match second_text {
      Some(text) => parse_offset_two_digits(text)?,
      None => 0,
    };
    (hour, minute, second)
  } else {
    match offset_text.len() {
      1 | 2 => (parse_offset_hour(offset_text)?, 0, 0),
      4 => (
        parse_offset_two_digits(&offset_text[..2])?,
        parse_offset_two_digits(&offset_text[2..4])?,
        0,
      ),
      6 => (
        parse_offset_two_digits(&offset_text[..2])?,
        parse_offset_two_digits(&offset_text[2..4])?,
        parse_offset_two_digits(&offset_text[4..6])?,
      ),
      _ => return Err(Error::InvalidTimeZoneOffset),
    }
  };
  if hour > 15 || minute > 59 || second > 59 {
    return Err(Error::InvalidTimeZoneOffset);
  }
  let total = hour * 3_600 + minute * 60 + second;
  if total > MAX_TZ_OFFSET_SEC {
    return Err(Error::InvalidTimeZoneOffset);
  }
  Ok(if sign == b'-' { -total } else { total })
}

fn parse_offset_hour(text: &str) -> Result<i32> {
  if text.is_empty() || text.len() > 2 || !is_ascii_digit_run(text) {
    return Err(Error::InvalidTimeZoneOffset);
  }
  text.parse().map_err(|_| Error::InvalidTimeZoneOffset)
}

fn parse_offset_two_digits(text: &str) -> Result<i32> {
  if text.len() != 2 || !is_ascii_digit_run(text) {
    return Err(Error::InvalidTimeZoneOffset);
  }
  text.parse().map_err(|_| Error::InvalidTimeZoneOffset)
}

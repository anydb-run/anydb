//! PostgreSQL temporal text parsers for `date`, `time`, `timetz`, `timestamp`,
//! `timestamptz`, and `interval`.

use crate::{
  MICRO_PER_DAY, MICRO_PER_SEC, PgDate, PgInterval, PgTimestamp, day_from_civil,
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
/// microseconds since midnight.
///
/// Rejects leading `+`/`-` signs and truncates fractional digits beyond six
/// places without rounding.
pub fn parse_time(text: &str) -> Result<i64> {
  let micro = parse_clock_parts(text, false).ok_or(Error::InvalidTime)?;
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
  let micro = parse_local_timestamp_micro(body, bc).ok_or(Error::InvalidTimestamp)?;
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
  let local = parse_local_timestamp_micro(body, bc).ok_or(Error::InvalidTimestampTz)?;
  let offset_micro = i64::from(offset_sec)
    .checked_mul(MICRO_PER_SEC)
    .ok_or(Error::OutOfRange)?;
  let utc_micro = local.checked_sub(offset_micro).ok_or(Error::OutOfRange)?;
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

/// Parses a PostgreSQL `interval` literal into [`PgInterval`].
///
/// Supports `year`/`years`, `mon`/`mons`/`month`/`months`, `day`/`days`,
/// `hour`/`hours`, `min`/`mins`/`minute`/`minutes`, `sec`/`secs`/`second`/`seconds`,
/// `millisecond`/`milliseconds`/`ms`, `microsecond`/`microseconds`/`us`, and
/// signed `HH:MM[:SS[.ffffff]]` clock tokens with checked overflow checks.
pub fn parse_interval(text: &str) -> Result<PgInterval> {
  let mut interval = PgInterval::default();
  let mut pending: Option<i64> = None;
  let mut saw_token = false;
  for token in text.split_ascii_whitespace() {
    saw_token = true;
    if token.contains(':') {
      if pending.is_some() {
        return Err(Error::InvalidInterval);
      }
      let micro = parse_clock_parts(token, true).ok_or(Error::InvalidInterval)?;
      interval.micro = interval.micro.checked_add(micro).ok_or(Error::OutOfRange)?;
      continue;
    }
    if let Ok(value) = token.parse::<i64>() {
      if pending.replace(value).is_some() {
        return Err(Error::InvalidInterval);
      }
      continue;
    }
    let value = pending.take().ok_or(Error::InvalidInterval)?;
    apply_interval_unit(&mut interval, token, value)?;
  }
  if pending.is_some() || !saw_token {
    return Err(Error::InvalidInterval);
  }
  Ok(interval)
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
fn is_ascii_digit_run(text: &str) -> bool {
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

fn parse_local_timestamp_micro(body: &str, bc: bool) -> Option<i64> {
  let (day, time) = match body.find(['T', 't', ' ']) {
    Some(idx) => {
      let date_part = body[..idx].trim_ascii_end();
      let time_part = body[idx + 1..].trim_ascii();
      let day = parse_civil_day(date_part, bc).ok()?;
      let time = parse_time(time_part).ok()?;
      (day, time)
    }
    None => (parse_civil_day(body, bc).ok()?, 0),
  };
  day.checked_mul(MICRO_PER_DAY)?.checked_add(time)
}

fn parse_clock_parts(text: &str, wide_hour: bool) -> Option<i64> {
  let text = text.trim_ascii();
  let (negative, body) = match text.strip_prefix('-') {
    Some(_) if !wide_hour => return None,
    Some(rest) => (true, rest),
    None => match text.strip_prefix('+') {
      Some(_) if !wide_hour => return None,
      Some(rest) => (false, rest),
      None => (false, text),
    },
  };
  let (clock, fraction) = match body.split_once('.') {
    Some((clock, fraction)) => {
      if !is_ascii_digit_run(fraction) {
        return None;
      }
      (clock, fraction)
    }
    None => (body, ""),
  };
  let mut part_iter = clock.split(':');
  let hour_text = part_iter.next()?;
  let minute_text = part_iter.next()?;
  let second_text = part_iter.next();
  if (!fraction.is_empty() && second_text.is_none())
    || part_iter.next().is_some()
    || !is_ascii_digit_run(hour_text)
    || !is_ascii_digit_run(minute_text)
    || minute_text.len() > 2
  {
    return None;
  }
  if !wide_hour && hour_text.len() > 2 {
    return None;
  }
  let hour: i64 = hour_text.parse().ok()?;
  let minute: i64 = minute_text.parse().ok()?;
  let second: i64 = match second_text {
    Some(sec_str) => {
      if !is_ascii_digit_run(sec_str) || sec_str.len() > 2 {
        return None;
      }
      sec_str.parse().ok()?
    }
    None => 0,
  };
  if !(0..60).contains(&minute) || !(0..60).contains(&second) {
    return None;
  }
  let fraction_micro = parse_fraction(fraction);
  if !wide_hour {
    if hour > 24 {
      return None;
    }
    if hour == 24 && (minute != 0 || second != 0 || fraction_micro != 0) {
      return None;
    }
  }
  let total = hour
    .checked_mul(3_600_000_000)?
    .checked_add(minute.checked_mul(60_000_000)?)?
    .checked_add(second.checked_mul(1_000_000)?)?
    .checked_add(fraction_micro)?;
  if negative {
    total.checked_neg()
  } else {
    Some(total)
  }
}

/// Parses fractional-second ASCII digits into microseconds, truncating beyond
/// six digits without rounding.
fn parse_fraction(fraction: &str) -> i64 {
  let mut micro = 0_i64;
  let mut scale = 100_000_i64;
  for byte in fraction.bytes() {
    if scale > 0 {
      micro += i64::from(byte - b'0') * scale;
      scale /= 10;
    }
  }
  micro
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

fn apply_interval_unit(interval: &mut PgInterval, unit: &str, value: i64) -> Result<()> {
  if unit.eq_ignore_ascii_case("year") || unit.eq_ignore_ascii_case("years") {
    add_interval_i32(&mut interval.month, value, 12)
  } else if unit.eq_ignore_ascii_case("mon")
    || unit.eq_ignore_ascii_case("mons")
    || unit.eq_ignore_ascii_case("month")
    || unit.eq_ignore_ascii_case("months")
  {
    add_interval_i32(&mut interval.month, value, 1)
  } else if unit.eq_ignore_ascii_case("day") || unit.eq_ignore_ascii_case("days") {
    add_interval_i32(&mut interval.day, value, 1)
  } else if unit.eq_ignore_ascii_case("hour") || unit.eq_ignore_ascii_case("hours") {
    add_interval_i64(&mut interval.micro, value, 3_600_000_000)
  } else if unit.eq_ignore_ascii_case("min")
    || unit.eq_ignore_ascii_case("mins")
    || unit.eq_ignore_ascii_case("minute")
    || unit.eq_ignore_ascii_case("minutes")
  {
    add_interval_i64(&mut interval.micro, value, 60_000_000)
  } else if unit.eq_ignore_ascii_case("sec")
    || unit.eq_ignore_ascii_case("secs")
    || unit.eq_ignore_ascii_case("second")
    || unit.eq_ignore_ascii_case("seconds")
  {
    add_interval_i64(&mut interval.micro, value, 1_000_000)
  } else if unit.eq_ignore_ascii_case("millisecond")
    || unit.eq_ignore_ascii_case("milliseconds")
    || unit.eq_ignore_ascii_case("ms")
  {
    add_interval_i64(&mut interval.micro, value, 1_000)
  } else if unit.eq_ignore_ascii_case("microsecond")
    || unit.eq_ignore_ascii_case("microseconds")
    || unit.eq_ignore_ascii_case("us")
  {
    add_interval_i64(&mut interval.micro, value, 1)
  } else {
    Err(Error::InvalidInterval)
  }
}

fn add_interval_i32(target: &mut i32, value: i64, factor: i64) -> Result<()> {
  let scaled = value
    .checked_mul(factor)
    .and_then(|product| i32::try_from(product).ok())
    .ok_or(Error::OutOfRange)?;
  *target = target.checked_add(scaled).ok_or(Error::OutOfRange)?;
  Ok(())
}

fn add_interval_i64(target: &mut i64, value: i64, factor: i64) -> Result<()> {
  let scaled = value.checked_mul(factor).ok_or(Error::OutOfRange)?;
  *target = target.checked_add(scaled).ok_or(Error::OutOfRange)?;
  Ok(())
}

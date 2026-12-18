//! Calendar, time and interval parsing primitives shared by array element
//! parsing and text rendering.

use crate::datum::{MICRO_PER_DAY, SqlInterval};

/// Largest year magnitude accepted from untrusted date text.
///
/// The limit keeps the civil-day arithmetic far inside `i64` while covering
/// every year that a PostgreSQL `date` or `timestamp` can represent.
const YEAR_LIMIT: i64 = 6_000_000;

/// Days from the Unix epoch for a proleptic Gregorian date.
fn unix_day_from_civil(year: i64, month: u32, day: u32) -> Option<i64> {
  if !(1..=12).contains(&month) || day == 0 || day > month_day_len(year, month) {
    return None;
  }
  let year = if month <= 2 {
    year.checked_sub(1)?
  } else {
    year
  };
  let era = if year >= 0 {
    year
  } else {
    year.checked_sub(399)?
  } / 400;
  let year_of_era = year.checked_sub(era.checked_mul(400)?)?;
  let month_prime = if month > 2 {
    i64::from(month - 3)
  } else {
    i64::from(month) + 9
  };
  let day_of_year = (153_i64.checked_mul(month_prime)?.checked_add(2)? / 5)
    .checked_add(i64::from(day))?
    .checked_sub(1)?;
  let day_of_era = year_of_era
    .checked_mul(365)?
    .checked_add(year_of_era / 4)?
    .checked_sub(year_of_era / 100)?
    .checked_add(day_of_year)?;
  era
    .checked_mul(146_097)?
    .checked_add(day_of_era)?
    .checked_sub(719_468)
}

fn month_day_len(year: i64, month: u32) -> u32 {
  match month {
    1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
    4 | 6 | 9 | 11 => 30,
    2 if (year % 4 == 0 && year % 100 != 0) || year % 400 == 0 => 29,
    2 => 28,
    _ => 0,
  }
}

/// Splits a trailing `BC` era suffix from a date or timestamp literal.
fn split_bc(text: &str) -> (&str, bool) {
  match text.rsplit_once(' ') {
    Some((body, suffix)) if suffix.eq_ignore_ascii_case("BC") => (body, true),
    _ => (text, false),
  }
}

/// Whether `text` is a non-empty run of ASCII digits.
///
/// `str::parse` also accepts a leading `+`, which PostgreSQL rejects inside
/// date and clock fields; validating the segment first keeps both in step.
fn ascii_digit_run(text: &str) -> bool {
  !text.is_empty() && text.bytes().all(|byte| byte.is_ascii_digit())
}

/// Parses `YYYY-MM-DD` into days from the Unix epoch, honouring the era flag.
fn parse_civil_day(body: &str, bc: bool) -> Option<i64> {
  let mut part_iter = body.split('-');
  let year_text = part_iter.next()?;
  let month_text = part_iter.next()?;
  let day_text = part_iter.next()?;
  if part_iter.next().is_some()
    || !ascii_digit_run(year_text)
    || !ascii_digit_run(month_text)
    || !ascii_digit_run(day_text)
  {
    return None;
  }
  let year: i64 = year_text.parse().ok()?;
  let month: u32 = month_text.parse().ok()?;
  let day: u32 = day_text.parse().ok()?;
  // PostgreSQL has no year zero: the calendar runs 1 BC, then 1 AD.
  if !(1..=YEAR_LIMIT).contains(&year) {
    return None;
  }
  let year = if bc { 1_i64.checked_sub(year)? } else { year };
  unix_day_from_civil(year, month, day)
}

/// Parses a PostgreSQL `date` literal into days from the Unix epoch.
pub(super) fn parse_date_day(text: &str) -> Option<i32> {
  if text.eq_ignore_ascii_case("infinity") || text.eq_ignore_ascii_case("+infinity") {
    return Some(i32::MAX);
  }
  if text.eq_ignore_ascii_case("-infinity") {
    return Some(i32::MIN);
  }
  let (body, bc) = split_bc(text);
  let day = parse_civil_day(body, bc)?;
  // A finite literal must never collide with the `infinity` sentinels.
  if day == i64::from(i32::MAX) || day == i64::from(i32::MIN) {
    return None;
  }
  i32::try_from(day).ok()
}

/// Parses `HH:MM[:SS[.ffffff]]` into microseconds since midnight.
pub(super) fn parse_time_micro(text: &str) -> Option<i64> {
  parse_clock_micro(text, false)
}

/// Parses a clock field, optionally allowing an arbitrary hour count for an
/// `interval` component.
fn parse_clock_micro(text: &str, wide_hour: bool) -> Option<i64> {
  let text = text.trim();
  let (body, negative) = match text.strip_prefix('-') {
    // A negative clock reading is only meaningful as an interval component.
    Some(_) if !wide_hour => return None,
    Some(rest) => (rest, true),
    None => (text.strip_prefix('+').unwrap_or(text), false),
  };
  let mut part_iter = body.split(':');
  let hour_text = part_iter.next()?;
  let minute_text = part_iter.next()?;
  // PostgreSQL accepts `HH:MM` and treats the omitted seconds as zero.
  let second_part = part_iter.next().unwrap_or("0");
  if part_iter.next().is_some() || !ascii_digit_run(hour_text) || !ascii_digit_run(minute_text) {
    return None;
  }
  let hour: i64 = hour_text.parse().ok()?;
  let minute: i64 = minute_text.parse().ok()?;
  let (second_text, fraction) = second_part
    .split_once('.')
    .map_or((second_part, ""), |(second, fraction)| (second, fraction));
  if !ascii_digit_run(second_text) {
    return None;
  }
  let second: i64 = second_text.parse().ok()?;
  if (!wide_hour && !(0..=24).contains(&hour))
    || hour < 0
    || !(0..60).contains(&minute)
    || !(0..60).contains(&second)
  {
    return None;
  }
  let mut micro = 0_i64;
  let mut scale = 100_000_i64;
  for byte in fraction.bytes() {
    if !byte.is_ascii_digit() {
      return None;
    }
    if scale > 0 {
      micro += i64::from(byte - b'0') * scale;
      scale /= 10;
    }
  }
  // `24:00:00` is the only accepted hour-24 form; any fraction is invalid.
  if !wide_hour && hour == 24 && (minute != 0 || second != 0 || micro != 0) {
    return None;
  }
  let total = hour
    .checked_mul(3_600_000_000)?
    .checked_add(minute.checked_mul(60_000_000)?)?
    .checked_add(second.checked_mul(1_000_000)?)?
    .checked_add(micro)?;
  Some(if negative { -total } else { total })
}

/// Splits a trailing numeric timezone offset in seconds east of UTC.
///
/// A trailing `Z` or `z` is the ISO-8601 spelling of the zero UTC offset.
pub(super) fn split_offset(text: &str) -> Option<(&str, i32)> {
  if let Some(body) = text.strip_suffix(['Z', 'z']) {
    return Some((body, 0));
  }
  let raw = text.as_bytes();
  let offset_pos = raw
    .iter()
    .enumerate()
    .skip(1)
    .find(|&(_, &byte)| byte == b'+' || byte == b'-')
    .map(|(pos, _)| pos)?;
  let (body, offset) = text.split_at(offset_pos);
  let negative = offset.starts_with('-');
  let mut part_iter = offset[1..].split(':');
  let hour_text = part_iter.next()?;
  let minute_text = part_iter.next();
  let second_text = part_iter.next();
  if part_iter.next().is_some()
    || !ascii_digit_run(hour_text)
    || minute_text.is_some_and(|text| !ascii_digit_run(text))
    || second_text.is_some_and(|text| !ascii_digit_run(text))
  {
    return None;
  }
  let hour: i32 = hour_text.parse().ok()?;
  let minute: i32 = match minute_text {
    Some(text) => text.parse().ok()?,
    None => 0,
  };
  let second: i32 = match second_text {
    Some(text) => text.parse().ok()?,
    None => 0,
  };
  if !(0..=15).contains(&hour) || !(0..60).contains(&minute) || !(0..60).contains(&second) {
    return None;
  }
  let magnitude = hour
    .checked_mul(3_600)?
    .checked_add(minute.checked_mul(60)?)?
    .checked_add(second)?;
  Some((body, if negative { -magnitude } else { magnitude }))
}

/// Parses `HH:MM:SS[.ffffff][+HH[:MM[:SS]]]` into time and offset.
pub(super) fn parse_time_tz(text: &str) -> Option<(i64, i32)> {
  match split_offset(text) {
    Some((body, offset)) => Some((parse_time_micro(body)?, offset)),
    None => Some((parse_time_micro(text)?, 0)),
  }
}

/// Parses a PostgreSQL `timestamp` literal into Unix-epoch microseconds.
///
/// Supports a trailing `BC` era marker and a `Z`/`z` UTC suffix.
pub(super) fn parse_timestamp_micro(text: &str) -> Option<i64> {
  let (body, bc) = split_bc(text);
  let split = body.find(['T', ' '])?;
  let day = parse_civil_day(&body[..split], bc)?;
  if day == i64::from(i32::MAX) || day == i64::from(i32::MIN) {
    return None;
  }
  let rest = body[split + 1..].trim();
  let (clock, offset) = split_offset(rest).unwrap_or((rest, 0));
  let time = parse_time_micro(clock)?;
  day
    .checked_mul(MICRO_PER_DAY)?
    .checked_add(time)?
    .checked_sub(i64::from(offset).checked_mul(1_000_000)?)
}

/// Parses the interval text produced by [`SqlInterval`] display.
pub(super) fn parse_interval(text: &str) -> Option<SqlInterval> {
  let mut token_iter = text.split_ascii_whitespace();
  let mut month = 0_i32;
  let mut day = 0_i32;
  let mut micro = 0_i64;
  let mut saw_token = false;
  while let Some(token) = token_iter.next() {
    saw_token = true;
    if token.contains(':') {
      micro = micro.checked_add(parse_clock_micro(token, true)?)?;
      continue;
    }
    let value: i32 = token.parse().ok()?;
    let unit = token_iter.next()?.to_ascii_lowercase();
    if unit.starts_with("year") {
      month = month.checked_add(value.checked_mul(12)?)?;
    } else if unit.starts_with("mon") {
      month = month.checked_add(value)?;
    } else if unit.starts_with("day") {
      day = day.checked_add(value)?;
    } else if unit.starts_with("hour") {
      micro = micro.checked_add(i64::from(value).checked_mul(3_600_000_000)?)?;
    } else if unit.starts_with("min") {
      micro = micro.checked_add(i64::from(value).checked_mul(60_000_000)?)?;
    } else if unit.starts_with("sec") {
      micro = micro.checked_add(i64::from(value).checked_mul(1_000_000)?)?;
    } else {
      return None;
    }
  }
  saw_token.then_some(SqlInterval { month, day, micro })
}

/// Parses a `[1.0,2.0]` vector literal.
pub(super) fn parse_vector(text: &str) -> Option<Vec<f32>> {
  let inner = text.strip_prefix('[')?.strip_suffix(']')?.trim();
  if inner.is_empty() {
    return Some(Vec::new());
  }
  inner
    .split(',')
    .map(|item| item.trim().parse::<f32>().ok())
    .collect()
}

/// Microseconds after UTC midnight for a `timetz` value and its offset.
#[inline]
pub(super) fn time_tz_utc(micro: i64, offset: i32) -> i128 {
  i128::from(micro) - i128::from(offset) * 1_000_000
}

/// Decodes `timetz` bytes into microseconds after UTC midnight.
pub(super) fn time_tz_utc_micro(raw: &[u8]) -> Option<i128> {
  let micro = i64::from_le_bytes(raw.get(..8)?.try_into().ok()?);
  let offset = i32::from_le_bytes(raw.get(8..12)?.try_into().ok()?);
  Some(time_tz_utc(micro, offset))
}

/// Decodes `interval` bytes into PostgreSQL's comparable microsecond span.
pub(super) fn interval_cmp_micro(raw: &[u8]) -> Option<i128> {
  let month = i32::from_le_bytes(raw.get(..4)?.try_into().ok()?);
  let day = i32::from_le_bytes(raw.get(4..8)?.try_into().ok()?);
  let micro = i64::from_le_bytes(raw.get(8..16)?.try_into().ok()?);
  Some(SqlInterval { month, day, micro }.cmp_micro())
}

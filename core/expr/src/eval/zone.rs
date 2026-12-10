//! Time-zone argument parsing shared by the calendar built-ins.

use anydb_base::{Datum, MICRO_PER_DAY, SqlInterval};
use jiff::tz::{Offset, TimeZone};

use super::op::type_name;
use crate::error::{Error, Result};

/// Parses a strict numeric UTC offset, including PostgreSQL's `UTC+8` and
/// `GMT-5` POSIX spellings.
///
/// Accepted forms are `[+-]H`, `[+-]HH`, `[+-]HHMM`, `[+-]H:MM` and
/// `[+-]H:MM:SS`. A minute or second segment must be two unsigned digits, so
/// `+08:-30` and a fourth `:`-separated segment are rejected, as PostgreSQL
/// requires.
pub(crate) fn parse_fixed_offset(raw: &str) -> Option<TimeZone> {
  let raw = strip_posix_prefix(raw);
  let (sign, rest) = if let Some(rest) = raw.strip_prefix('+') {
    (1_i32, rest)
  } else {
    (-1_i32, raw.strip_prefix('-')?)
  };
  let mut part_iter = rest.split(':');
  let hour_text = part_iter.next()?;
  let minute_text = part_iter.next();
  let second_text = part_iter.next();
  if part_iter.next().is_some() {
    return None;
  }
  let (hour, minute, second) = match (minute_text, second_text) {
    (None, None) if hour_text.len() == 4 && hour_text.bytes().all(|b| b.is_ascii_digit()) => (
      hour_text[..2].parse().ok()?,
      hour_text[2..].parse().ok()?,
      0,
    ),
    (None, None) => (parse_hour(hour_text)?, 0, 0),
    (Some(minute), None) => (parse_hour(hour_text)?, parse_two_digit(minute)?, 0),
    (Some(minute), Some(second)) => (
      parse_hour(hour_text)?,
      parse_two_digit(minute)?,
      parse_two_digit(second)?,
    ),
    (None, Some(_)) => return None,
  };
  // PostgreSQL caps a fixed offset at 15:59:59.
  if hour > 15 || minute > 59 || second > 59 {
    return None;
  }
  let total = sign * (hour * 3_600 + minute * 60 + second);
  Offset::from_seconds(total).ok().map(TimeZone::fixed)
}

/// Strips a leading `UTC`/`GMT` marker when a numeric offset follows it.
fn strip_posix_prefix(raw: &str) -> &str {
  let raw = raw.trim();
  for prefix in ["UTC", "GMT"] {
    if let Some(head) = raw.get(..prefix.len())
      && head.eq_ignore_ascii_case(prefix)
    {
      let rest = &raw[prefix.len()..];
      if rest.starts_with(['+', '-']) {
        return rest;
      }
    }
  }
  raw
}

/// Parses one or two unsigned hour digits.
fn parse_hour(text: &str) -> Option<i32> {
  if text.is_empty() || text.len() > 2 || !text.bytes().all(|byte| byte.is_ascii_digit()) {
    return None;
  }
  text.parse().ok()
}

/// Parses exactly two unsigned minute or second digits.
fn parse_two_digit(text: &str) -> Option<i32> {
  if text.len() != 2 || !text.bytes().all(|byte| byte.is_ascii_digit()) {
    return None;
  }
  text.parse().ok()
}

fn resolve_zone(zone: &str) -> Result<TimeZone> {
  if let Ok(tz) = TimeZone::get(zone) {
    return Ok(tz);
  }
  if let Some(tz) = parse_fixed_offset(zone) {
    return Ok(tz);
  }
  TimeZone::posix(zone).map_err(Error::Time)
}

/// Resolves a `time zone` argument that may be text or an interval offset.
pub(super) fn resolve_zone_datum(datum: Datum<'_>) -> Result<TimeZone> {
  match datum {
    Datum::Text(raw) => resolve_zone(raw),
    Datum::Interval(interval) => interval_zone(&interval),
    other => Err(Error::TypeMismatch {
      expected: "time zone",
      actual: type_name(other),
    }),
  }
}

/// Builds a fixed-offset zone from an `AT TIME ZONE INTERVAL` argument.
fn interval_zone(interval: &SqlInterval) -> Result<TimeZone> {
  if interval.month != 0 {
    return Err(Error::InvalidArgument(
      "time zone interval cannot contain months",
    ));
  }
  let micro = i128::from(interval.micro) + i128::from(interval.day) * i128::from(MICRO_PER_DAY);
  let sec = i32::try_from(micro / 1_000_000).map_err(|_| Error::NumericOutOfRange("time zone"))?;
  if !(-57_600..=57_600).contains(&sec) {
    return Err(Error::InvalidArgument("time zone offset out of range"));
  }
  Offset::from_seconds(sec)
    .ok()
    .map(TimeZone::fixed)
    .ok_or(Error::InvalidArgument("time zone offset out of range"))
}

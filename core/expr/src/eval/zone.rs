//! Time-zone argument parsing shared by the calendar built-ins.

use anydb_base::{Datum, MICRO_PER_DAY, SqlInterval};
use jiff::tz::{Offset, TimeZone};

use super::op::type_name;
use crate::error::{Error, Result};

fn parse_offset_zone(zone: &str) -> Option<TimeZone> {
  let (sign, rest) = if let Some(rest) = zone.strip_prefix('+') {
    (1_i32, rest)
  } else {
    let rest = zone.strip_prefix('-')?;
    (-1_i32, rest)
  };
  let mut iter = rest.split(':');
  let hour_str = iter.next()?;
  let min_str = iter.next();
  let sec_str = iter.next();
  if iter.next().is_some() {
    return None;
  }
  let (hour, min, sec): (i32, i32, i32) = match (min_str, sec_str) {
    (None, None) => {
      if hour_str.len() == 4 && hour_str.is_ascii() {
        (hour_str[..2].parse().ok()?, hour_str[2..].parse().ok()?, 0)
      } else {
        (hour_str.parse().ok()?, 0, 0)
      }
    }
    (Some(m), None) => (hour_str.parse().ok()?, m.parse().ok()?, 0),
    (Some(m), Some(s)) => (hour_str.parse().ok()?, m.parse().ok()?, s.parse().ok()?),
    (None, Some(_)) => return None,
  };
  if !(0..=23).contains(&hour) || !(0..=59).contains(&min) || !(0..=59).contains(&sec) {
    return None;
  }
  let total = sign * (hour * 3_600 + min * 60 + sec);
  Offset::from_seconds(total).ok().map(TimeZone::fixed)
}

fn resolve_zone(zone: &str) -> Result<TimeZone> {
  if let Ok(tz) = TimeZone::get(zone) {
    return Ok(tz);
  }
  if let Some(tz) = parse_offset_zone(zone) {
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
  let seconds =
    i32::try_from(micro / 1_000_000).map_err(|_| Error::NumericOutOfRange("time zone"))?;
  if !(-57_600..=57_600).contains(&seconds) {
    return Err(Error::InvalidArgument("time zone offset out of range"));
  }
  Offset::from_seconds(seconds)
    .ok()
    .map(TimeZone::fixed)
    .ok_or(Error::InvalidArgument("time zone offset out of range"))
}

//! Time-zone argument parsing shared by the calendar built-ins.

use anydb_base::{Datum, MICRO_PER_DAY, SqlInterval};
use jiff::tz::{Offset, TimeZone};

use super::op::type_name;
use crate::error::{Error, Result, TypeMismatchData};

/// Parses a strict numeric UTC offset in ISO form.
///
/// Accepted forms are `[+-]H`, `[+-]HH`, `[+-]HHMM`, `[+-]H:MM` and
/// `[+-]H:MM:SS`. A minute or second segment must be two unsigned digits, so
/// `+08:-30` and a fourth `:`-separated segment are rejected, as PostgreSQL
/// requires. The `UTC+8`/`GMT-5` spellings are POSIX zones with the opposite
/// sign convention and are handled by [`TimeZone::posix`] instead.
pub(crate) fn parse_fixed_offset(raw: &str) -> Option<TimeZone> {
  let total = anydb_base::parse_fixed_offset(raw)?;
  Offset::from_seconds(total).ok().map(TimeZone::fixed)
}

fn resolve_zone(zone: &str) -> Result<TimeZone> {
  if let Ok(tz) = TimeZone::get(zone) {
    return Ok(tz);
  }
  if let Some(tz) = parse_fixed_offset(zone) {
    return Ok(tz);
  }
  TimeZone::posix(zone).map_err(|error| Error::Time(Box::new(error)))
}

/// Resolves a `time zone` argument that may be text or an interval offset.
pub(super) fn resolve_zone_datum(datum: Datum<'_>) -> Result<TimeZone> {
  match datum {
    Datum::Text(raw) => resolve_zone(raw),
    Datum::Interval(interval) => interval_zone(&interval),
    other => Err(Error::TypeMismatch(Box::new(TypeMismatchData {
      expected: "time zone",
      actual: type_name(other),
    }))),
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

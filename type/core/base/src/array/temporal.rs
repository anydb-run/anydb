//! Calendar, time and interval parsing primitives shared by array element
//! parsing and text rendering.

use anydb_spi_type::SqlType;
use pg_temporal_wire::{
  PgDate, PgInterval, parse_date, parse_interval as parse_pg_interval, parse_time,
  parse_time_tz as parse_pg_time_tz, parse_timestamp, parse_timestamp_tz,
};

use crate::datum::SqlInterval;

/// Parses a PostgreSQL `date` literal into days from the Unix epoch, mapping
/// `infinity` to `i32::MAX` and `-infinity` to `i32::MIN`.
pub(super) fn parse_date_day(text: &str) -> Option<i32> {
  parse_date(text).ok().map(PgDate::to_unix_day_sentinel)
}

/// Parses `HH:MM[:SS[.ffffff]]` into microseconds since midnight.
pub(super) fn parse_time_micro(text: &str) -> Option<i64> {
  parse_time(text).ok()
}

/// Parses `HH:MM:SS[.ffffff][+HH[:MM[:SS]]]` into time and offset.
pub(super) fn parse_time_tz(text: &str) -> Option<(i64, i32)> {
  parse_pg_time_tz(text).ok()
}

/// Parses a PostgreSQL `timestamp` or `timestamptz` literal into Unix-epoch
/// microseconds, distinguishing the two types by `ty`.
///
/// Infinite timestamps have no datatype representation here and are rejected.
pub(super) fn parse_timestamp_micro(text: &str, ty: SqlType) -> Option<i64> {
  let parsed = match ty {
    SqlType::TimestampTz => parse_timestamp_tz(text),
    _ => parse_timestamp(text),
  };
  parsed.ok()?.finite()
}

/// Parses the interval text produced by [`SqlInterval`] display.
pub(super) fn parse_interval(text: &str) -> Option<SqlInterval> {
  let interval = parse_pg_interval(text).ok()?;
  Some(SqlInterval {
    month: interval.month,
    day: interval.day,
    micro: interval.micro,
  })
}

/// Decodes `interval` bytes into PostgreSQL's comparable microsecond span.
///
/// The wire layout keeps the little-endian `(month, day, micro)` fields.
pub(super) fn interval_cmp_micro(raw: &[u8]) -> Option<i128> {
  let month = i32::from_le_bytes(raw.get(..4)?.try_into().ok()?);
  let day = i32::from_le_bytes(raw.get(4..8)?.try_into().ok()?);
  let micro = i64::from_le_bytes(raw.get(8..16)?.try_into().ok()?);
  Some(PgInterval { month, day, micro }.cmp_micro())
}

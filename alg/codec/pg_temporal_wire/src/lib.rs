//! PostgreSQL temporal text parsing and fixed-width binary wire codecs for
//! `date`, `time`, `timetz`, `timestamp`, `timestamptz`, and `interval`.

#![forbid(unsafe_code)]
#![deny(missing_docs)]

pub mod error;
mod parse;
mod types;
mod wire;

pub use error::{Error, Result};
pub use parse::{
  parse_date, parse_interval, parse_time, parse_time_tz, parse_timestamp, parse_timestamp_tz,
  split_tz_offset,
};
pub use types::{
  PgDate, PgInterval, PgTimestamp, civil_from_day, day_from_civil, day_in_month, is_leap_year,
};
pub use wire::{
  decode_date, decode_interval, decode_time, decode_time_tz, decode_timestamp, encode_date,
  encode_interval, encode_time, encode_time_tz, encode_timestamp,
};

/// Days from the Unix epoch (`1970-01-01`) to the PostgreSQL epoch
/// (`2000-01-01`).
pub const PG_EPOCH_UNIX_DAY: i32 = 10_957;

/// Seconds in one 24-hour day.
pub const SEC_PER_DAY: i64 = 86_400;

/// Microseconds in one second.
pub const MICRO_PER_SEC: i64 = 1_000_000;

/// Microseconds in one 24-hour day (`86_400_000_000`).
pub const MICRO_PER_DAY: i64 = SEC_PER_DAY * MICRO_PER_SEC;

/// Microseconds between the Unix epoch (`1970-01-01T00:00:00Z`) and the
/// PostgreSQL epoch (`2000-01-01T00:00:00Z`).
pub const PG_EPOCH_UNIX_MICRO: i64 = (PG_EPOCH_UNIX_DAY as i64) * MICRO_PER_DAY;

/// PostgreSQL binary wire sentinel for `-infinity` `date` (`DATEVAL_NOBEGIN`).
pub const PG_DATE_NEG_INFINITY: i32 = i32::MIN;

/// PostgreSQL binary wire sentinel for `+infinity` `date` (`DATEVAL_NOEND`).
pub const PG_DATE_POS_INFINITY: i32 = i32::MAX;

/// PostgreSQL binary wire sentinel for `-infinity` `timestamp` / `timestamptz`
/// (`DT_NOBEGIN`).
pub const PG_TIMESTAMP_NEG_INFINITY: i64 = i64::MIN;

/// PostgreSQL binary wire sentinel for `+infinity` `timestamp` / `timestamptz`
/// (`DT_NOEND`).
pub const PG_TIMESTAMP_POS_INFINITY: i64 = i64::MAX;

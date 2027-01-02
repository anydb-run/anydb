//! Core temporal types and proleptic Gregorian calendar primitives backed by
//! [`civil_date`].

use crate::{
  MICRO_PER_DAY, PG_DATE_END_PG_DAY, PG_DATE_MIN_PG_DAY, PG_DATE_NEG_INFINITY,
  PG_DATE_POS_INFINITY, PG_EPOCH_UNIX_DAY, PG_EPOCH_UNIX_MICRO, PG_TIMESTAMP_END_MICRO,
  PG_TIMESTAMP_MIN_MICRO, PG_TIMESTAMP_NEG_INFINITY, PG_TIMESTAMP_POS_INFINITY,
  error::{Error, Result},
};

/// Upper magnitude bound on proleptic Gregorian years accepted by
/// [`day_from_civil`] so intermediate `i64` arithmetic in `civil_date` never
/// overflows.
const CIVIL_YEAR_LIMIT: i64 = 10_000_000_000_000_000;

/// Day-count bounds for [`civil_from_day`] so shifting to the `civil_date`
/// internal origin (`days + 719_468`) never overflows `i64`.
const CIVIL_DAY_MIN: i64 = i64::MIN + 719_468;
const CIVIL_DAY_MAX: i64 = i64::MAX - 719_468;

pub use civil_date::is_leap_year;

/// Returns the number of days in `(year, month)` (`1..=12`), or `0` for
/// invalid months.
#[inline]
#[must_use]
pub const fn day_in_month(year: i64, month: u32) -> u32 {
  if month > u8::MAX as u32 {
    return 0;
  }
  civil_date::days_in_month(year, month as u8) as u32
}

/// Converts a validated proleptic Gregorian `(year, month, day)` date to days
/// since the Unix epoch (`1970-01-01`).
///
/// Returns `None` when `month`, `day`, or `year` is outside valid calendar or
/// `i64` bounds.
#[inline]
#[must_use]
pub const fn day_from_civil(year: i64, month: u32, day: u32) -> Option<i64> {
  if year < -CIVIL_YEAR_LIMIT || year > CIVIL_YEAR_LIMIT {
    return None;
  }
  if month < 1 || month > 12 {
    return None;
  }
  let dim = day_in_month(year, month);
  if day < 1 || day > dim {
    return None;
  }
  Some(civil_date::days_from_civil(year, month as u8, day as u8))
}

/// Converts days since `1970-01-01` to a proleptic Gregorian
/// `(year, month, day)` tuple.
#[inline]
#[must_use]
pub const fn civil_from_day(day: i64) -> Option<(i64, u32, u32)> {
  if day < CIVIL_DAY_MIN || day > CIVIL_DAY_MAX {
    return None;
  }
  let (year, month, day_of_month) = civil_date::civil_from_days(day);
  Some((year, month as u32, day_of_month as u32))
}

/// Parsed or decoded PostgreSQL `date` value.
///
/// Finite values represent days since the Unix epoch (`1970-01-01`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PgDate {
  /// Finite date represented as days since `1970-01-01`.
  Finite(i32),
  /// PostgreSQL `-infinity`.
  NegInfinity,
  /// PostgreSQL `infinity` / `+infinity`.
  PosInfinity,
}

impl PgDate {
  /// Returns the finite Unix-epoch day count, or `None` for infinities.
  #[inline]
  #[must_use]
  pub const fn finite(self) -> Option<i32> {
    match self {
      Self::Finite(day) => Some(day),
      Self::NegInfinity | Self::PosInfinity => None,
    }
  }

  /// Returns `true` if this date is `-infinity` or `+infinity`.
  #[inline]
  #[must_use]
  pub const fn is_infinite(self) -> bool {
    !matches!(self, Self::Finite(_))
  }

  /// Encodes this date using `i32::MIN` / `i32::MAX` as Unix-epoch infinity
  /// sentinels.
  #[inline]
  #[must_use]
  pub const fn to_unix_day_sentinel(self) -> i32 {
    match self {
      Self::Finite(day) => day,
      Self::NegInfinity => i32::MIN,
      Self::PosInfinity => i32::MAX,
    }
  }

  /// Returns `true` if this date lies within PostgreSQL's `IS_VALID_DATE` Julian bounds
  /// (`4714-11-24 BC`..=`5874897-12-31`) or is an infinity sentinel.
  #[inline]
  #[must_use]
  pub const fn is_pg_valid(self) -> bool {
    match self {
      Self::NegInfinity | Self::PosInfinity => true,
      Self::Finite(unix_day) => match unix_day.checked_sub(PG_EPOCH_UNIX_DAY) {
        Some(pg_day) => pg_day >= PG_DATE_MIN_PG_DAY && pg_day < PG_DATE_END_PG_DAY,
        None => false,
      },
    }
  }

  /// Validates a finite Unix-epoch day count against both Unix and
  /// PostgreSQL infinity sentinels and returns the corresponding PG-epoch day.
  #[inline]
  pub(crate) const fn validate_unix_day(unix_day: i32) -> Result<i32> {
    if unix_day == i32::MIN || unix_day == i32::MAX {
      return Err(Error::OutOfRange);
    }
    match unix_day.checked_sub(PG_EPOCH_UNIX_DAY) {
      Some(pg_day) if pg_day != PG_DATE_NEG_INFINITY && pg_day != PG_DATE_POS_INFINITY => {
        Ok(pg_day)
      }
      _ => Err(Error::OutOfRange),
    }
  }

  /// Converts this date to PostgreSQL's `2000-01-01`-based day count or wire
  /// infinity sentinel.
  #[inline]
  pub const fn to_pg_day(self) -> Result<i32> {
    match self {
      Self::NegInfinity => Ok(PG_DATE_NEG_INFINITY),
      Self::PosInfinity => Ok(PG_DATE_POS_INFINITY),
      Self::Finite(unix_day) => Self::validate_unix_day(unix_day),
    }
  }

  /// Converts PostgreSQL's `2000-01-01`-based day count or wire infinity
  /// sentinel into a [`PgDate`].
  #[inline]
  pub const fn from_pg_day(pg_day: i32) -> Result<Self> {
    match pg_day {
      PG_DATE_NEG_INFINITY => Ok(Self::NegInfinity),
      PG_DATE_POS_INFINITY => Ok(Self::PosInfinity),
      finite => match finite.checked_add(PG_EPOCH_UNIX_DAY) {
        Some(unix_day) => match Self::validate_unix_day(unix_day) {
          Ok(_) => Ok(Self::Finite(unix_day)),
          Err(err) => Err(err),
        },
        None => Err(Error::OutOfRange),
      },
    }
  }
}

/// Parsed or decoded PostgreSQL `timestamp` / `timestamptz` value.
///
/// Finite values represent microseconds since the Unix epoch
/// (`1970-01-01T00:00:00Z`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PgTimestamp {
  /// Finite timestamp represented as microseconds since `1970-01-01T00:00:00Z`.
  Finite(i64),
  /// PostgreSQL `-infinity`.
  NegInfinity,
  /// PostgreSQL `infinity` / `+infinity`.
  PosInfinity,
}

impl PgTimestamp {
  /// Returns the finite Unix-epoch microsecond count, or `None` for infinities.
  #[inline]
  #[must_use]
  pub const fn finite(self) -> Option<i64> {
    match self {
      Self::Finite(micro) => Some(micro),
      Self::NegInfinity | Self::PosInfinity => None,
    }
  }

  /// Returns `true` if this timestamp is `-infinity` or `+infinity`.
  #[inline]
  #[must_use]
  pub const fn is_infinite(self) -> bool {
    !matches!(self, Self::Finite(_))
  }

  /// Validates a finite Unix-epoch microsecond count against PostgreSQL's
  /// `IS_VALID_TIMESTAMP` bounds (`MIN_TIMESTAMP..END_TIMESTAMP`) and infinity
  /// sentinels, returning the corresponding PG-epoch microsecond count.
  #[inline]
  pub(crate) const fn validate_unix_micro(unix_micro: i64) -> Result<i64> {
    if unix_micro == i64::MIN || unix_micro == i64::MAX {
      return Err(Error::OutOfRange);
    }
    match unix_micro.checked_sub(PG_EPOCH_UNIX_MICRO) {
      Some(pg_micro)
        if pg_micro != PG_TIMESTAMP_NEG_INFINITY
          && pg_micro != PG_TIMESTAMP_POS_INFINITY
          && pg_micro >= PG_TIMESTAMP_MIN_MICRO
          && pg_micro < PG_TIMESTAMP_END_MICRO =>
      {
        Ok(pg_micro)
      }
      _ => Err(Error::OutOfRange),
    }
  }

  /// Converts this timestamp to PostgreSQL's `2000-01-01T00:00:00Z`-based
  /// microsecond count or wire infinity sentinel.
  #[inline]
  pub const fn to_pg_micro(self) -> Result<i64> {
    match self {
      Self::NegInfinity => Ok(PG_TIMESTAMP_NEG_INFINITY),
      Self::PosInfinity => Ok(PG_TIMESTAMP_POS_INFINITY),
      Self::Finite(unix_micro) => Self::validate_unix_micro(unix_micro),
    }
  }

  /// Converts PostgreSQL's `2000-01-01T00:00:00Z`-based microsecond count or
  /// wire infinity sentinel into a [`PgTimestamp`].
  #[inline]
  pub const fn from_pg_micro(pg_micro: i64) -> Result<Self> {
    match pg_micro {
      PG_TIMESTAMP_NEG_INFINITY => Ok(Self::NegInfinity),
      PG_TIMESTAMP_POS_INFINITY => Ok(Self::PosInfinity),
      finite => match finite.checked_add(PG_EPOCH_UNIX_MICRO) {
        Some(unix_micro) => match Self::validate_unix_micro(unix_micro) {
          Ok(_) => Ok(Self::Finite(unix_micro)),
          Err(err) => Err(err),
        },
        None => Err(Error::OutOfRange),
      },
    }
  }
}

/// Calendar interval in PostgreSQL's three independent fields.
///
/// Months and days are calendar quantities rather than fixed durations; only
/// `micro` represents an absolute microsecond duration.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Hash)]
pub struct PgInterval {
  /// Months, signed.
  pub month: i32,
  /// Days, signed.
  pub day: i32,
  /// Microseconds, signed.
  pub micro: i64,
}

impl PgInterval {
  /// Comparable microsecond span using PostgreSQL's `interval_cmp` rule:
  /// one month counts as 30 days and one day as 24 hours.
  #[inline]
  #[must_use]
  pub const fn cmp_micro(self) -> i128 {
    (self.month as i128) * 30 * (MICRO_PER_DAY as i128)
      + (self.day as i128) * (MICRO_PER_DAY as i128)
      + (self.micro as i128)
  }
}

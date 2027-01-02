//! One slice of the scalar operator kernel.

use core::str::FromStr;
use std::borrow::Cow;

use anydb_base::{Datum, MICRO_PER_DAY, SqlInterval};
use jiff::{
  Span, Timestamp,
  civil::{Date as CivilDate, DateTime as CivilDateTime, Time as CivilTime},
  tz::TimeZone,
};

use super::*;
use crate::{
  error::{Error, InvalidTextData, Result, TypeMismatchData},
  ir::BinaryOp,
};

/// PostgreSQL calendar arithmetic.
///
/// Returns `None` when the operand pair is not a temporal overload, letting
/// the numeric path report the usual type error.
pub(crate) fn temporal_arithmetic(
  op: BinaryOp,
  left: Datum<'_>,
  right: Datum<'_>,
) -> Result<Option<Datum<'static>>> {
  let add = op == BinaryOp::Add;
  let sub = op == BinaryOp::Sub;
  let sign = if add { 1_i128 } else { -1_i128 };
  let value = match (left, right) {
    (Datum::Date(left), Datum::Date(right)) if sub => {
      let day_cnt = left
        .checked_sub(right)
        .ok_or_else(|| Error::NumericOutOfRange("date"))?;
      Datum::Int4(day_cnt)
    }
    (Datum::Time(left), Datum::Time(right)) if sub => Datum::Interval(SqlInterval {
      month: 0,
      day: 0,
      micro: left
        .checked_sub(right)
        .ok_or_else(|| Error::NumericOutOfRange("time"))?,
    }),
    (Datum::Date(day_cnt), other) if (add || sub) && is_integer(other) => {
      let delta = integer_value(other).ok_or_else(|| Error::NumericOutOfRange("date"))?;
      let delta = sign
        .checked_mul(delta)
        .ok_or_else(|| Error::NumericOutOfRange("date"))?;
      let total = i128::from(day_cnt)
        .checked_add(delta)
        .ok_or_else(|| Error::NumericOutOfRange("date"))?;
      Datum::Date(narrow_day(total)?)
    }
    (other, Datum::Date(day_cnt)) if add && is_integer(other) => {
      let delta = integer_value(other).ok_or_else(|| Error::NumericOutOfRange("date"))?;
      let delta = sign
        .checked_mul(delta)
        .ok_or_else(|| Error::NumericOutOfRange("date"))?;
      let total = i128::from(day_cnt)
        .checked_add(delta)
        .ok_or_else(|| Error::NumericOutOfRange("date"))?;
      Datum::Date(narrow_day(total)?)
    }
    (Datum::Timestamp(left), Datum::Timestamp(right)) if sub => interval_diff(&left, &right)?,
    (Datum::Timestamp(left), Datum::Date(right)) if sub => {
      let right = date_to_timestamp(right)?;
      interval_diff(&left, &right)?
    }
    (Datum::Date(left), Datum::Timestamp(right)) if sub => {
      let left = date_to_timestamp(left)?;
      interval_diff(&left, &right)?
    }
    (Datum::Date(day_cnt), Datum::Interval(interval)) if add || sub => Datum::Timestamp(
      interval_shift(date_to_timestamp(day_cnt)?, &interval, sign)?,
    ),
    (Datum::Interval(interval), Datum::Date(day_cnt)) if add => {
      Datum::Timestamp(interval_shift(date_to_timestamp(day_cnt)?, &interval, 1)?)
    }
    (Datum::Timestamp(stamp), Datum::Interval(interval)) if add || sub => {
      Datum::Timestamp(interval_shift(stamp, &interval, sign)?)
    }
    (Datum::Interval(interval), Datum::Timestamp(stamp)) if add => {
      Datum::Timestamp(interval_shift(stamp, &interval, 1)?)
    }
    (Datum::Time(micro_us), Datum::Interval(interval)) if add || sub => {
      Datum::Time(time_shift(micro_us, &interval, sign)?)
    }
    (Datum::Interval(interval), Datum::Time(micro_us)) if add => {
      Datum::Time(time_shift(micro_us, &interval, 1)?)
    }
    (Datum::TimeTz(micro_us, offset), Datum::Interval(interval)) if add || sub => {
      Datum::TimeTz(time_shift(micro_us, &interval, sign)?, offset)
    }
    (Datum::Interval(interval), Datum::TimeTz(micro_us, offset)) if add => {
      Datum::TimeTz(time_shift(micro_us, &interval, 1)?, offset)
    }
    (Datum::TimeTz(left_micro, left_offset), Datum::TimeTz(right_micro, right_offset)) if sub => {
      let diff = timetz_utc_micros(left_micro, left_offset)
        .checked_sub(timetz_utc_micros(right_micro, right_offset))
        .ok_or_else(|| Error::NumericOutOfRange("timetz"))?;
      let micro = i64::try_from(diff).map_err(|_| Error::NumericOutOfRange("timetz"))?;
      Datum::Interval(SqlInterval {
        month: 0,
        day: 0,
        micro,
      })
    }
    (Datum::Date(day_cnt), Datum::TimeTz(micro_us, offset)) if add => {
      Datum::Timestamp(date_plus_timetz(day_cnt, micro_us, offset)?)
    }
    (Datum::TimeTz(micro_us, offset), Datum::Date(day_cnt)) if add => {
      Datum::Timestamp(date_plus_timetz(day_cnt, micro_us, offset)?)
    }
    (Datum::Interval(left), Datum::Interval(right)) if add || sub => {
      Datum::Interval(interval_combine(&left, &right, sign)?)
    }
    (Datum::Interval(interval), number) if op == BinaryOp::Mul && is_number(number) => {
      Datum::Interval(interval_rescale(&interval, as_f64(number)?, false)?)
    }
    (number, Datum::Interval(interval)) if op == BinaryOp::Mul && is_number(number) => {
      Datum::Interval(interval_rescale(&interval, as_f64(number)?, false)?)
    }
    (Datum::Interval(interval), number) if op == BinaryOp::Div && is_number(number) => {
      let factor = as_f64(number)?;
      if factor == 0.0 {
        return Err(Error::DivisionByZero);
      }
      Datum::Interval(interval_rescale(&interval, factor, true)?)
    }
    _ => return Ok(None),
  };
  Ok(Some(value))
}

/// Whether a datum is a numeric scalar that can scale an interval.
fn is_number(value: Datum<'_>) -> bool {
  matches!(
    value,
    Datum::Int1(_)
      | Datum::Int2(_)
      | Datum::Int4(_)
      | Datum::Int8(_)
      | Datum::Int128(_)
      | Datum::Uint1(_)
      | Datum::Uint2(_)
      | Datum::Uint4(_)
      | Datum::Uint8(_)
      | Datum::Uint128(_)
      | Datum::Float4(_)
      | Datum::Float8(_)
      | Datum::Numeric(_)
  )
}

/// Days per month used when cascading a fractional month into days.
const DAYS_PER_MONTH: f64 = 30.0;

/// Seconds per day as a float for unit cascades.
const SEC_PER_DAY_F64: f64 = 86_400.0;

/// Microseconds per second as a float for unit cascades.
const MICRO_PER_SEC_F64: f64 = 1_000_000.0;

/// Scales an interval by `factor`, either multiplying or dividing.
///
/// Mirrors PostgreSQL `interval_mul`/`interval_div`: whole months and days are
/// truncated first, then their fractional parts cascade into days and finally
/// into the microsecond clock. Division applies `/ factor` directly so it never
/// accumulates the rounding error of a precomputed reciprocal.
fn interval_rescale(interval: &SqlInterval, factor: f64, divide: bool) -> Result<SqlInterval> {
  let apply = |value: f64| {
    if divide {
      value / factor
    } else {
      value * factor
    }
  };
  if !factor.is_finite() {
    // Dividing by an infinity collapses every field to zero; multiplying by a
    // non-finite factor has no finite interval representation.
    if divide && factor.is_infinite() {
      return Ok(SqlInterval {
        month: 0,
        day: 0,
        micro: 0,
      });
    }
    return Err(Error::NumericOutOfRange("interval"));
  }
  let month_double = apply(f64::from(interval.month));
  let month = trunc_i32(month_double)?;
  let day_double = apply(f64::from(interval.day));
  let mut day = trunc_i32(day_double)?;

  // Cascade the fractional month into whole days and keep the remainder for
  // the clock. PostgreSQL rounds each stage so whole-number quotients stay
  // exact despite binary floating point.
  let month_frac_day = tsround((month_double - f64::from(month)) * DAYS_PER_MONTH);
  let mut sec_frac = tsround(
    (day_double - f64::from(day) + month_frac_day - month_frac_day.trunc()) * SEC_PER_DAY_F64,
  );
  if sec_frac.abs() >= SEC_PER_DAY_F64 {
    let whole_day = (sec_frac / SEC_PER_DAY_F64) as i32;
    day = day
      .checked_add(whole_day)
      .ok_or(Error::NumericOutOfRange("interval"))?;
    sec_frac -= f64::from(whole_day) * SEC_PER_DAY_F64;
  }
  day = day
    .checked_add(month_frac_day as i32)
    .ok_or(Error::NumericOutOfRange("interval"))?;
  let micro_double = apply(interval.micro as f64) + sec_frac * MICRO_PER_SEC_F64;
  Ok(SqlInterval {
    month,
    day,
    micro: round_i64(micro_double)?,
  })
}

/// Rounds a finite float to `i64`, reporting out-of-range instead of saturating.
fn round_i64(value: f64) -> Result<i64> {
  if !value.is_finite() || value < i64::MIN as f64 || value >= -(i64::MIN as f64) {
    return Err(Error::NumericOutOfRange("interval"));
  }
  Ok(value.round() as i64)
}

/// Truncates toward zero to `i32`, reporting out-of-range instead of saturating.
fn trunc_i32(value: f64) -> Result<i32> {
  if !value.is_finite() || value < f64::from(i32::MIN) || value > f64::from(i32::MAX) {
    return Err(Error::NumericOutOfRange("interval"));
  }
  Ok(value as i32)
}

/// Rounds to microsecond precision, matching PostgreSQL's `TSROUND`
/// (`rint(j * 1_000_000.0) / 1_000_000.0`, which breaks ties to even).
fn tsround(value: f64) -> f64 {
  (value * MICRO_PER_SEC_F64).round_ties_even() / MICRO_PER_SEC_F64
}

/// Shifts a `time` value by an interval, wrapping inside one day.
pub(crate) fn time_shift(micro_us: i64, interval: &SqlInterval, sign: i128) -> Result<i64> {
  let delta = i128::from(interval.micro) + i128::from(interval.day) * i128::from(MICRO_PER_DAY);
  let total = i128::from(micro_us) + sign * delta;
  i64::try_from(total.rem_euclid(i128::from(MICRO_PER_DAY)))
    .map_err(|_| Error::NumericOutOfRange("time"))
}

/// Microseconds after UTC midnight for one `timetz` value.
fn timetz_utc_micros(micro_us: i64, offset: i32) -> i128 {
  i128::from(micro_us) - i128::from(offset) * 1_000_000
}

/// Builds the `timestamptz` instant of one date plus one `timetz` clock.
fn date_plus_timetz(day_cnt: i32, micro_us: i64, offset: i32) -> Result<jiff::Timestamp> {
  let total = i128::from(day_cnt)
    .checked_mul(i128::from(MICRO_PER_DAY))
    .and_then(|base| base.checked_add(timetz_utc_micros(micro_us, offset)))
    .ok_or(Error::NumericOutOfRange("timestamptz"))?;
  let micro = i64::try_from(total).map_err(|_| Error::NumericOutOfRange("timestamptz"))?;
  timestamp_from_micro(micro)
}

/// Narrows a day count to `i32`.
pub(crate) fn narrow_day(value: i128) -> Result<i32> {
  i32::try_from(value).map_err(|_| Error::NumericOutOfRange("date"))
}

/// Adds or subtracts a calendar interval in UTC.
pub(crate) fn interval_shift(
  stamp: Timestamp,
  interval: &SqlInterval,
  sign: i128,
) -> Result<Timestamp> {
  // The `try_*` setters reject a component outside `jiff`'s span bounds
  // instead of panicking, matching the timestamp range error below.
  let span = Span::new()
    .try_months(i64::from(scaled_i32(interval.month, sign)?))
    .map_err(|_| Error::NumericOutOfRange("timestamp"))?
    .try_days(i64::from(scaled_i32(interval.day, sign)?))
    .map_err(|_| Error::NumericOutOfRange("timestamp"))?
    .try_microseconds(scaled_i64(interval.micro, sign)?)
    .map_err(|_| Error::NumericOutOfRange("timestamp"))?;
  Ok(
    stamp
      .to_zoned_datetime(TimeZone::UTC)
      .checked_add(span)
      .map_err(|_| Error::NumericOutOfRange("timestamp"))?
      .timestamp(),
  )
}

/// Converts day_cnt since the Unix epoch into a UTC midnight `Timestamp`.
pub(crate) fn date_to_timestamp(day_cnt: i32) -> Result<jiff::Timestamp> {
  let micro_us = i64::from(day_cnt)
    .checked_mul(MICRO_PER_DAY)
    .ok_or(Error::NumericOutOfRange("timestamp"))?;
  timestamp_from_micro(micro_us)
}

/// Builds a timestamp from microseconds, mapping failures to a range error.
pub(crate) fn timestamp_from_micro(micro_us: i64) -> Result<jiff::Timestamp> {
  Timestamp::from_microsecond(micro_us).map_err(|_| Error::NumericOutOfRange("timestamp"))
}

/// Casts to `date` (day_cnt since the Unix epoch, matching PostgreSQL wire/storage conventions).
pub(crate) fn cast_to_date(value: Datum<'_>) -> Result<Datum<'static>> {
  match value {
    Datum::Date(day_cnt) => Ok(Datum::Date(day_cnt)),
    other => {
      let stamp = cast_to_timestamp(other)?;
      let day_cnt = stamp.as_microsecond().div_euclid(MICRO_PER_DAY);
      let day_cnt = i32::try_from(day_cnt).map_err(|_| Error::NumericOutOfRange("date"))?;
      Ok(Datum::Date(day_cnt))
    }
  }
}

/// Casts to `time` (microseconds since midnight).
pub(crate) fn cast_to_time(value: Datum<'_>) -> Result<Datum<'static>> {
  if let Datum::Time(micro_us) = value {
    return Ok(Datum::Time(micro_us));
  }
  if let Datum::TimeTz(micro_us, _) = value {
    return Ok(Datum::Time(micro_us));
  }
  if let Datum::Text(raw) = value {
    let text = raw.trim();
    // `24:00:00` is the only valid hour-24 reading; `jiff` rejects it.
    if text == "24:00:00" {
      return Ok(Datum::Time(MICRO_PER_DAY));
    }
    if let Ok(parsed) = CivilTime::from_str(text) {
      let micro_us = i64::from(parsed.hour()) * 3_600_000_000
        + i64::from(parsed.minute()) * 60_000_000
        + i64::from(parsed.second()) * 1_000_000
        + i64::from(parsed.subsec_nanosecond() / 1_000);
      return Ok(Datum::Time(micro_us));
    }
  }
  let stamp = cast_to_timestamp(value)?;
  Ok(Datum::Time(
    stamp.as_microsecond().rem_euclid(MICRO_PER_DAY),
  ))
}

/// Casts to `timetz`, defaulting the offset of a timestamp to UTC.
pub(crate) fn cast_to_time_tz(value: Datum<'_>) -> Result<Datum<'static>> {
  match value {
    Datum::TimeTz(micro, offset) => Ok(Datum::TimeTz(micro, offset)),
    Datum::Time(micro) => Ok(Datum::TimeTz(micro, 0)),
    Datum::Timestamp(stamp) => Ok(Datum::TimeTz(
      stamp.as_microsecond().rem_euclid(MICRO_PER_DAY),
      0,
    )),
    Datum::Text(raw) => parse_timetz_text(raw)
      .map(|(micro, offset)| Datum::TimeTz(micro, offset))
      .ok_or_else(|| {
        Error::InvalidText(Box::new(InvalidTextData {
          ty: "time with time zone",
          value: String::from(raw.trim()),
        }))
      }),
    other => Err(Error::TypeMismatch(Box::new(TypeMismatchData {
      expected: "timetz",
      actual: type_name(other),
    }))),
  }
}

/// Parses a PostgreSQL `timetz` literal into microseconds and offset east of UTC.
pub(crate) fn parse_timetz_text(raw: &str) -> Option<(i64, i32)> {
  pg_temporal_wire::parse_time_tz(raw).ok()
}

/// Rewrites a trailing PostgreSQL time-zone offset to RFC 3339 form.
///
/// PostgreSQL accepts `+0000` and a space before the offset (`... +00:00`);
/// the RFC 3339 parser needs `+00:00` directly attached.
fn tz_suffix_normalize(text: &str) -> Cow<'_, str> {
  let trailing = text.trim_end();
  let Some(sign_idx) = trailing.rfind(['+', '-']) else {
    return Cow::Borrowed(text);
  };
  let (head, offset) = trailing.split_at(sign_idx);
  // A time-zone offset can only follow a clock time, so the `-` characters of
  // a plain `YYYY-MM-DD` date never reach this branch.
  if !head.contains(['T', ' ']) {
    return Cow::Borrowed(text);
  }
  let digit_text = &offset[1..];
  if digit_text.len() < 2
    || !digit_text
      .bytes()
      .all(|byte| byte.is_ascii_digit() || byte == b':')
  {
    return Cow::Borrowed(text);
  }
  let separated = head.ends_with(' ');
  let head = head.strip_suffix(' ').unwrap_or(head);
  let needs_colon = digit_text.len() == 4 && !digit_text.contains(':');
  if !separated && !needs_colon && trailing.len() == text.len() {
    return Cow::Borrowed(text);
  }
  let mut out = String::with_capacity(trailing.len() + usize::from(needs_colon));
  out.push_str(head);
  if needs_colon {
    out.push_str(&offset[..3]);
    out.push(':');
    out.push_str(&offset[3..]);
  } else {
    out.push_str(offset);
  }
  Cow::Owned(out)
}

/// Error raised for unparsable or non-positive timestamp text.
const ERR_INVALID_TIMESTAMP: Error = Error::NumericInvalid("invalid timestamp text");

/// Rejects text whose ISO year field is negative or all zeros.
///
/// `jiff` accepts the ISO `0000` year and negative extended years, while the
/// SQL layer only admits a positive calendar year. The check runs on the raw
/// text so a `0001` year shifted back to UTC year `0` by an offset stays valid.
fn reject_non_positive_year(text: &str) -> Result<()> {
  if text.starts_with('-') {
    return Err(ERR_INVALID_TIMESTAMP);
  }
  let unsigned = text.strip_prefix('+').unwrap_or(text);
  let year = unsigned.split_once('-').map_or(unsigned, |(year, _)| year);
  if !year.is_empty() && year.bytes().all(|byte| byte == b'0') {
    return Err(ERR_INVALID_TIMESTAMP);
  }
  Ok(())
}

/// Parses PostgreSQL date, timestamp and RFC 3339 text.
pub(crate) fn parse_timestamp_text(raw: &str) -> Result<jiff::Timestamp> {
  let trimmed = raw.trim();
  reject_non_positive_year(trimmed)?;
  let trimmed = tz_suffix_normalize(trimmed);
  let trimmed = trimmed.as_ref();
  if let Ok(stamp) = Timestamp::from_str(trimmed) {
    return Ok(stamp);
  }
  let spaced = trimmed.split_once(' ').map(|(date, time)| {
    let mut joined = String::with_capacity(trimmed.len());
    joined.push_str(date);
    joined.push('T');
    joined.push_str(time);
    joined
  });
  if let Some(spaced) = &spaced
    && let Ok(stamp) = Timestamp::from_str(spaced)
  {
    return Ok(stamp);
  }
  if let Ok(datetime) = CivilDateTime::from_str(trimmed) {
    if datetime.year() <= 0 {
      return Err(ERR_INVALID_TIMESTAMP);
    }
    return Ok(datetime.to_zoned_datetime(TimeZone::UTC)?.timestamp());
  }
  if let Some(spaced) = &spaced
    && let Ok(datetime) = CivilDateTime::from_str(spaced)
  {
    if datetime.year() <= 0 {
      return Err(ERR_INVALID_TIMESTAMP);
    }
    return Ok(datetime.to_zoned_datetime(TimeZone::UTC)?.timestamp());
  }
  if let Ok(date) = CivilDate::from_str(trimmed) {
    if date.year() <= 0 {
      return Err(ERR_INVALID_TIMESTAMP);
    }
    return Ok(date.to_zoned_datetime(TimeZone::UTC)?.timestamp());
  }
  Err(ERR_INVALID_TIMESTAMP)
}

/// Casts to `timestamp`.
pub(crate) fn cast_to_timestamp(value: Datum<'_>) -> Result<jiff::Timestamp> {
  match value {
    Datum::Timestamp(value) => Ok(value),
    Datum::Date(day_cnt) => date_to_timestamp(day_cnt),
    Datum::Text(raw) => parse_timestamp_text(raw),
    Datum::Int8(micro_us) => timestamp_from_micro(micro_us),
    Datum::Numeric(numeric) => {
      let micro_us = i64::try_from(numeric_to_i128(numeric)?)
        .map_err(|_| Error::NumericOutOfRange("timestamp"))?;
      timestamp_from_micro(micro_us)
    }
    other => Err(Error::TypeMismatch(Box::new(TypeMismatchData {
      expected: "timestamp",
      actual: type_name(other),
    }))),
  }
}

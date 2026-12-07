//! Oracle date, timestamp and calendar built-ins.

use anydb_base::{Datum, MICRO_PER_DAY};
use jiff::{Timestamp, civil::Date, tz::TimeZone};

use super::{
  super::{
    EvalCtx,
    op::{as_i64, as_text, numeric_as_f64, type_name},
  },
  format, req,
};
use crate::{
  error::{Error, Result},
  func::FuncId,
};

/// One calendar value split into a date and a time-of-day.
pub(super) struct Stamp {
  pub(super) date: Date,
  pub(super) tod: i64,
  pub(super) is_date: bool,
}

/// Evaluates the Oracle date built-ins.
pub(super) fn call<'a>(
  id: FuncId,
  arg_li: &[Datum<'a>],
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  match id {
    FuncId::Sysdate => sysdate(ctx),
    FuncId::Systimestamp => systimestamp(ctx),
    FuncId::AddMonths => add_months(arg_li),
    FuncId::MonthsBetween => months_between(arg_li),
    FuncId::OracleTrunc => truncate(arg_li),
    FuncId::OracleToDate => to_date(arg_li, ctx, false),
    FuncId::OracleToTimestamp => to_date(arg_li, ctx, true),
    FuncId::OracleToChar => format::to_char(arg_li, ctx),
    FuncId::OracleToNumber => format::to_number(arg_li, ctx),
    _ => Err(Error::InvalidArgument("not a date built-in")),
  }
}

/// Returns the current UTC day count.
fn sysdate(ctx: &EvalCtx<'_>) -> Result<Datum<'static>> {
  let day = ctx.now_micro().div_euclid(MICRO_PER_DAY);
  let day = i32::try_from(day).map_err(|_| Error::NumericOutOfRange("date"))?;
  Ok(Datum::Date(day))
}

/// Returns the statement timestamp.
fn systimestamp(ctx: &EvalCtx<'_>) -> Result<Datum<'static>> {
  Ok(Datum::Timestamp(Timestamp::from_microsecond(
    ctx.now_micro(),
  )?))
}

/// Splits a `date` or `timestamp` value into calendar fields.
pub(super) fn stamp_of(value: Datum<'_>) -> Result<Stamp> {
  match value {
    Datum::Date(day) => {
      let micro = i64::from(day)
        .checked_mul(MICRO_PER_DAY)
        .ok_or(Error::NumericOutOfRange("date"))?;
      let stamp = Timestamp::from_microsecond(micro)?;
      Ok(Stamp {
        date: stamp.to_zoned_datetime(TimeZone::UTC).date(),
        tod: 0,
        is_date: true,
      })
    }
    Datum::Timestamp(stamp) => Ok(Stamp {
      date: stamp.to_zoned_datetime(TimeZone::UTC).date(),
      tod: stamp.as_microsecond().rem_euclid(MICRO_PER_DAY),
      is_date: false,
    }),
    other => Err(Error::TypeMismatch {
      expected: "date",
      actual: type_name(other),
    }),
  }
}

/// Rebuilds a `date` or `timestamp` from calendar fields.
fn from_stamp(date: Date, tod: i64, is_date: bool) -> Result<Datum<'static>> {
  let midnight = date
    .to_zoned_datetime(TimeZone::UTC)?
    .timestamp()
    .as_microsecond();
  if is_date {
    let day = midnight.div_euclid(MICRO_PER_DAY);
    let day = i32::try_from(day).map_err(|_| Error::NumericOutOfRange("date"))?;
    return Ok(Datum::Date(day));
  }
  let micro = midnight
    .checked_add(tod)
    .ok_or(Error::NumericOutOfRange("timestamp"))?;
  Ok(Datum::Timestamp(Timestamp::from_microsecond(micro)?))
}

/// Oracle `ADD_MONTHS(date, n)`.
fn add_months<'a>(arg_li: &[Datum<'a>]) -> Result<Datum<'a>> {
  let id = FuncId::AddMonths;
  let stamp = stamp_of(req(id, arg_li, 0)?)?;
  let months = as_i64(req(id, arg_li, 1)?)?;
  let month_index = i64::from(stamp.date.year())
    .checked_mul(12)
    .and_then(|value| value.checked_add(i64::from(stamp.date.month() - 1)))
    .and_then(|value| value.checked_add(months))
    .ok_or(Error::NumericOutOfRange("add_months"))?;
  let year = month_index.div_euclid(12);
  let month = month_index.rem_euclid(12) + 1;
  let year = i16::try_from(year).map_err(|_| Error::NumericOutOfRange("add_months"))?;
  let month = i8::try_from(month).map_err(|_| Error::NumericOutOfRange("add_months"))?;
  let probe = Date::new(year, month, 1)?;
  let last_day = probe.days_in_month();
  let day = stamp.date.day();
  // Oracle keeps the source day unless it is the last day of its month or the
  // target month has no such day, in which case the result is the last day.
  let source_last = stamp.date.day() == stamp.date.days_in_month();
  let target_day = if source_last || day > last_day {
    last_day
  } else {
    day
  };
  let target = Date::new(year, month, target_day)?;
  from_stamp(target, stamp.tod, stamp.is_date)
}

/// Oracle `MONTHS_BETWEEN(date1, date2)`.
fn months_between<'a>(arg_li: &[Datum<'a>]) -> Result<Datum<'a>> {
  let id = FuncId::MonthsBetween;
  let left = stamp_of(req(id, arg_li, 0)?)?;
  let right = stamp_of(req(id, arg_li, 1)?)?;
  let month_diff = i64::from(left.date.year() - right.date.year())
    .checked_mul(12)
    .and_then(|value| value.checked_add(i64::from(left.date.month() - right.date.month())))
    .ok_or(Error::NumericOutOfRange("months_between"))?;
  let left_last = left.date.day() == left.date.days_in_month();
  let right_last = right.date.day() == right.date.days_in_month();
  let same_day = left.date.day() == right.date.day();
  let value = if same_day || (left_last && right_last) {
    month_diff as f64
  } else {
    month_diff as f64 + f64::from(left.date.day() - right.date.day()) / 31.0
  };
  Ok(Datum::Float8(value))
}

/// Oracle `TRUNC(date [, fmt])` and `TRUNC(number [, decimals])`.
fn truncate<'a>(arg_li: &[Datum<'a>]) -> Result<Datum<'a>> {
  let value = req(FuncId::OracleTrunc, arg_li, 0)?;
  if is_numeric(value) {
    return trunc_number(arg_li);
  }
  let stamp = stamp_of(value)?;
  let field = match arg_li.get(1) {
    Some(value) if !value.is_null() => as_text(*value)?,
    _ => "DD",
  };
  let (date, tod) = trunc_fields(&stamp, field)?;
  from_stamp(date, tod, stamp.is_date)
}

/// Whether a datum is a numeric value.
fn is_numeric(value: Datum<'_>) -> bool {
  matches!(
    value,
    Datum::Int1(_)
      | Datum::Uint1(_)
      | Datum::Int2(_)
      | Datum::Uint2(_)
      | Datum::Int4(_)
      | Datum::Uint4(_)
      | Datum::Int8(_)
      | Datum::Uint8(_)
      | Datum::Int128(_)
      | Datum::Uint128(_)
      | Datum::Float4(_)
      | Datum::Float8(_)
      | Datum::Numeric(_)
  )
}

/// Truncates a number toward zero at `decimals` places.
fn trunc_number<'a>(arg_li: &[Datum<'a>]) -> Result<Datum<'a>> {
  let id = FuncId::OracleTrunc;
  let value = numeric_as_f64(req(id, arg_li, 0)?)?;
  let decimals = match arg_li.get(1) {
    Some(value) if !value.is_null() => as_i64(*value)?,
    _ => 0,
  };
  let factor = 10_f64.powi(i32::try_from(decimals.clamp(-308, 308)).unwrap_or(0));
  let product = value * factor;
  // Scaling past the `f64` range produces an infinity; truncating at that
  // granularity leaves the value unchanged instead of yielding `NaN`.
  let scaled = if product.is_finite() {
    product.trunc() / factor
  } else {
    value
  };
  Ok(Datum::Float8(scaled))
}

/// Applies one Oracle date truncation field.
fn trunc_fields(stamp: &Stamp, field: &str) -> Result<(Date, i64)> {
  let date = stamp.date;
  if field.eq_ignore_ascii_case("YYYY") || field.eq_ignore_ascii_case("YEAR") {
    return Ok((Date::new(date.year(), 1, 1)?, 0));
  }
  if field.eq_ignore_ascii_case("Q") {
    let month = (date.month() - 1) / 3 * 3 + 1;
    return Ok((Date::new(date.year(), month, 1)?, 0));
  }
  if field.eq_ignore_ascii_case("MM") || field.eq_ignore_ascii_case("MONTH") {
    return Ok((Date::new(date.year(), date.month(), 1)?, 0));
  }
  if field.eq_ignore_ascii_case("DD") || field.eq_ignore_ascii_case("DDD") {
    return Ok((date, 0));
  }
  if field.eq_ignore_ascii_case("HH") || field.eq_ignore_ascii_case("HH24") {
    return Ok((date, stamp.tod / 3_600_000_000 * 3_600_000_000));
  }
  if field.eq_ignore_ascii_case("MI") {
    return Ok((date, stamp.tod / 60_000_000 * 60_000_000));
  }
  if field.eq_ignore_ascii_case("WW") {
    // Oracle `WW` truncates to the first day of the week that starts on the
    // same weekday as January 1 of the same year.
    let jan_first = Date::new(date.year(), 1, 1)?;
    let week_index = i64::from(date.day_of_year() - 1) / 7;
    return Ok((shift_day(jan_first, week_index * 7)?, 0));
  }
  if field.eq_ignore_ascii_case("IW") {
    let offset = i64::from(date.weekday().to_monday_zero_offset());
    return Ok((shift_day(date, -offset)?, 0));
  }
  if field.eq_ignore_ascii_case("DAY") {
    let offset = i64::from(date.weekday().to_sunday_zero_offset());
    return Ok((shift_day(date, -offset)?, 0));
  }
  Err(Error::InvalidArgument("unsupported trunc format"))
}

/// Shifts one civil date by `days`.
pub(super) fn shift_day(date: Date, days: i64) -> Result<Date> {
  let midnight = date
    .to_zoned_datetime(TimeZone::UTC)?
    .timestamp()
    .as_microsecond();
  let target = midnight
    .checked_add(
      days
        .checked_mul(MICRO_PER_DAY)
        .ok_or(Error::NumericOutOfRange("date"))?,
    )
    .ok_or(Error::NumericOutOfRange("date"))?;
  Ok(
    Timestamp::from_microsecond(target)?
      .to_zoned_datetime(TimeZone::UTC)
      .date(),
  )
}

/// Oracle `TO_DATE` and `TO_TIMESTAMP`.
fn to_date<'a>(arg_li: &[Datum<'a>], ctx: &EvalCtx<'a>, timestamp_out: bool) -> Result<Datum<'a>> {
  let id = if timestamp_out {
    FuncId::OracleToTimestamp
  } else {
    FuncId::OracleToDate
  };
  let source = as_text(req(id, arg_li, 0)?)?;
  let fmt = as_text(req(id, arg_li, 1)?)?;
  let parsed = format::parse_datetime(source, fmt, ctx)?;
  if timestamp_out {
    Ok(Datum::Timestamp(parsed))
  } else {
    let day = parsed.as_microsecond().div_euclid(MICRO_PER_DAY);
    let day = i32::try_from(day).map_err(|_| Error::NumericOutOfRange("date"))?;
    Ok(Datum::Date(day))
  }
}

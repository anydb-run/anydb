//! Calendar and time-zone built-ins backed by `jiff`.

use anydb_base::{Datum, MICRO_PER_DAY, SEC_PER_DAY, SqlInterval, now_us};
use jiff::{
  Span, Timestamp, ZonedDateTime,
  civil::{Date, DateTime},
  tz::TimeZone,
};

use super::{
  EvalCtx,
  func_call::arg,
  op::{as_f64, as_text, type_name},
  time_extract::{date_part, extract},
  zone::resolve_zone_datum,
};
use crate::{
  error::{Error, Result, TypeMismatchData},
  func::FuncId,
};

/// Dispatches one time built-in.
pub(crate) fn call<'a>(
  id: FuncId,
  arg_li: &[Datum<'a>],
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  match id {
    FuncId::Now
    | FuncId::TransactionTimestamp
    | FuncId::StatementTimestamp
    | FuncId::CurrentTimestamp
    | FuncId::LocalTimestamp => now(ctx),
    // `clock_timestamp` observes the live wall clock, not the statement start.
    FuncId::ClockTimestamp => Ok(Datum::Timestamp(Timestamp::from_microsecond(now_us())?)),
    FuncId::CurrentDate => current_date(ctx),
    FuncId::CurrentTime | FuncId::LocalTime => current_time(ctx),
    FuncId::DateTrunc => truncate(arg_li, id, ctx.time_zone()),
    // A `timestamp without time zone` keeps its wall-clock fields, so its
    // truncation never consults the session zone.
    FuncId::DateTruncTs => truncate(arg_li, id, TimeZone::UTC),
    FuncId::DateTruncTz => {
      let zone = resolve_zone_datum(arg(arg_li, 2, id)?)?;
      truncate(arg_li, id, zone)
    }
    FuncId::DateTruncInterval => truncate_interval(arg_li, id),
    FuncId::DateAdd => date_shift(arg_li, id, 1),
    FuncId::DateSub => date_shift(arg_li, id, -1),
    // `timestamptz` renders its fields in the session zone; a `timestamp
    // without time zone` keeps its wall-clock fields regardless of the zone.
    FuncId::DatePart => date_part(arg_li, id, ctx.time_zone(), true, ctx),
    FuncId::DatePartTs => date_part(arg_li, id, TimeZone::UTC, false, ctx),
    FuncId::Extract => extract(arg_li, id, ctx.time_zone(), true, ctx),
    FuncId::ExtractTs => extract(arg_li, id, TimeZone::UTC, false, ctx),
    FuncId::Age => age(arg_li, id, ctx),
    FuncId::Timezone => timezone(arg_li, id),
    FuncId::TimestampToTz => timestamp_to_tz(arg_li, id),
    FuncId::ToTimestamp => to_timestamp(arg(arg_li, 0, id)?),
    FuncId::DateBin | FuncId::DateBinTs => date_bin(arg_li, id),
    _ => Err(Error::InvalidArgument("not a time function")),
  }
}

/// `date_add`/`date_sub(base, interval)`: MySQL's two-argument calendar shift.
fn date_shift(arg_li: &[Datum<'_>], id: FuncId, sign: i128) -> Result<Datum<'static>> {
  let stamp = match arg(arg_li, 0, id)? {
    Datum::Timestamp(stamp) => stamp,
    Datum::Date(day_cnt) => super::op::date_to_timestamp(day_cnt)?,
    _ => {
      return Err(Error::TypeMismatch(Box::new(TypeMismatchData {
        expected: "timestamp",
        actual: "non-temporal",
      })));
    }
  };
  let interval = match arg(arg_li, 1, id)? {
    Datum::Interval(interval) => interval,
    _ => {
      return Err(Error::TypeMismatch(Box::new(TypeMismatchData {
        expected: "interval",
        actual: "non-interval",
      })));
    }
  };
  Ok(Datum::Timestamp(super::op::interval_shift(
    stamp, &interval, sign,
  )?))
}

/// `now()` family; all use the statement timestamp of the context.
fn now(ctx: &EvalCtx<'_>) -> Result<Datum<'static>> {
  Ok(Datum::Timestamp(Timestamp::from_microsecond(
    ctx.now_micro(),
  )?))
}

/// `to_timestamp(double)`: Unix epoch seconds to `timestamptz`.
fn to_timestamp(value: Datum<'_>) -> Result<Datum<'static>> {
  if value.is_null() {
    return Ok(Datum::Null);
  }
  let sec = as_f64(value)?;
  if !sec.is_finite() {
    return Err(Error::InvalidArgument("timestamp out of range"));
  }
  let micro = (sec * 1_000_000.0).round();
  // `i64::MAX as f64` rounds up to `2^63`, so the half-open upper bound is the
  // negated `i64::MIN` cast; `i64::MIN as f64` itself is exact and accepted.
  if micro < i64::MIN as f64 || micro >= -(i64::MIN as f64) {
    return Err(Error::NumericOutOfRange("timestamp"));
  }
  Ok(Datum::Timestamp(Timestamp::from_microsecond(micro as i64)?))
}

/// `current_date`: calendar day of the statement timestamp in the session zone.
fn current_date(ctx: &EvalCtx<'_>) -> Result<Datum<'static>> {
  let stamp = Timestamp::from_microsecond(ctx.now_micro())?;
  let date = stamp.to_zoned_datetime(ctx.time_zone()).date();
  let day_cnt = date
    .to_zoned_datetime(TimeZone::UTC)?
    .timestamp()
    .as_microsecond()
    .div_euclid(MICRO_PER_DAY);
  let day_cnt = i32::try_from(day_cnt).map_err(|_| Error::NumericOutOfRange("date"))?;
  Ok(Datum::Date(day_cnt))
}

/// `current_time`/`localtime`: wall-clock time of the statement timestamp.
fn current_time(ctx: &EvalCtx<'_>) -> Result<Datum<'static>> {
  let stamp = Timestamp::from_microsecond(ctx.now_micro())?;
  let zoned = stamp.to_zoned_datetime(ctx.time_zone());
  Ok(Datum::Time(
    clock_micro(zoned.datetime()).rem_euclid(MICRO_PER_DAY),
  ))
}

/// Unit accepted by `date_trunc`.
enum TruncUnit {
  /// Calendar millennium.
  Millennium,
  /// Calendar century.
  Century,
  /// Calendar decade.
  Decade,
  /// Calendar year.
  Year,
  /// Calendar quarter.
  Quarter,
  /// Calendar month.
  Month,
  /// ISO week starting Monday.
  Week,
  /// Calendar day.
  Day,
  /// Clock hour.
  Hour,
  /// Clock minute.
  Minute,
  /// Clock second.
  Second,
  /// Clock millisecond.
  Millisecond,
  /// Clock microsecond.
  Microsecond,
}

/// Parses a `date_trunc` unit without allocating a lowercased copy.
fn trunc_unit(field: &str) -> Option<TruncUnit> {
  // `centuries` and `millennia` are the irregular plurals PostgreSQL accepts.
  if field.eq_ignore_ascii_case("centuries") {
    return Some(TruncUnit::Century);
  }
  if field.eq_ignore_ascii_case("millennia") {
    return Some(TruncUnit::Millennium);
  }
  let singular = field.strip_suffix('s').unwrap_or(field);
  Some(if singular.eq_ignore_ascii_case("millennium") {
    TruncUnit::Millennium
  } else if singular.eq_ignore_ascii_case("century") {
    TruncUnit::Century
  } else if singular.eq_ignore_ascii_case("decade") {
    TruncUnit::Decade
  } else if singular.eq_ignore_ascii_case("year") {
    TruncUnit::Year
  } else if singular.eq_ignore_ascii_case("quarter") {
    TruncUnit::Quarter
  } else if singular.eq_ignore_ascii_case("month") {
    TruncUnit::Month
  } else if singular.eq_ignore_ascii_case("week") {
    TruncUnit::Week
  } else if singular.eq_ignore_ascii_case("day") {
    TruncUnit::Day
  } else if singular.eq_ignore_ascii_case("hour") {
    TruncUnit::Hour
  } else if singular.eq_ignore_ascii_case("minute") {
    TruncUnit::Minute
  } else if singular.eq_ignore_ascii_case("second") {
    TruncUnit::Second
  } else if singular.eq_ignore_ascii_case("millisecond") {
    TruncUnit::Millisecond
  } else if singular.eq_ignore_ascii_case("microsecond") {
    TruncUnit::Microsecond
  } else {
    return None;
  })
}

/// `date_trunc` for a timestamp value, interpreted in `zone`.
fn truncate<'a>(arg_li: &[Datum<'a>], id: FuncId, zone: TimeZone) -> Result<Datum<'a>> {
  let field = as_text(arg(arg_li, 0, id)?)?;
  let unit = trunc_unit(field).ok_or(Error::InvalidArgument("unsupported date_trunc unit"))?;
  let stamp = as_timestamp(arg(arg_li, 1, id)?)?;
  let zoned = stamp.to_zoned_datetime(zone.clone());
  let truncated = match unit {
    TruncUnit::Millennium => first_year(zoned.year(), 1000, true, zone)?,
    TruncUnit::Century => first_year(zoned.year(), 100, true, zone)?,
    TruncUnit::Decade => first_year(zoned.year(), 10, false, zone)?,
    TruncUnit::Year => zoned.first_of_year()?.start_of_day()?.timestamp(),
    TruncUnit::Quarter => {
      let month = (zoned.month() - 1) / 3 * 3 + 1;
      Date::new(zoned.year(), month, 1)?
        .to_zoned_datetime(zone)?
        .start_of_day()?
        .timestamp()
    }
    TruncUnit::Month => zoned.first_of_month()?.start_of_day()?.timestamp(),
    TruncUnit::Week => {
      let date = zoned.date();
      let back = i64::from(date.weekday().to_monday_zero_offset());
      let start = date
        .checked_sub(Span::new().days(back))
        .map_err(|_| Error::NumericOutOfRange("date"))?;
      start.to_zoned_datetime(zone)?.start_of_day()?.timestamp()
    }
    TruncUnit::Day => zoned.start_of_day()?.timestamp(),
    TruncUnit::Hour => set_clock(&zoned, zoned.hour(), 0, 0)?.timestamp(),
    TruncUnit::Minute => set_clock(&zoned, zoned.hour(), zoned.minute(), 0)?.timestamp(),
    TruncUnit::Second => zoned.with().subsec_nanosecond(0).build()?.timestamp(),
    TruncUnit::Millisecond => zoned
      .with()
      .subsec_nanosecond(zoned.subsec_nanosecond() / 1_000_000 * 1_000_000)
      .build()?
      .timestamp(),
    TruncUnit::Microsecond => zoned
      .with()
      .subsec_nanosecond(zoned.subsec_nanosecond() / 1_000 * 1_000)
      .build()?
      .timestamp(),
  };
  Ok(Datum::Timestamp(truncated))
}

/// Start of the calendar period containing `year` for `width` years.
///
/// Mirrors PostgreSQL: centuries and millennia start at year 1 (`1901`,
/// `2001`) and count backwards from 1 BC without a year zero, while decades
/// align to the year divisible by ten (`2020`).
fn first_year(year: i16, width: i32, from_one: bool, zone: TimeZone) -> Result<Timestamp> {
  let year = i32::from(year);
  let start = if from_one {
    century_start(year, width)
  } else {
    decade_start(year)
  };
  let start = i16::try_from(start).map_err(|_| Error::NumericOutOfRange("date"))?;
  Ok(
    Date::new(start, 1, 1)?
      .to_zoned_datetime(zone)?
      .start_of_day()?
      .timestamp(),
  )
}

/// First astronomical year of the century or millennium containing `year`.
fn century_start(year: i32, width: i32) -> i32 {
  if year > 0 {
    ((year + width - 1) / width) * width - (width - 1)
  } else {
    -((width - 1 - (year - 1)) / width) * width + 1
  }
}

/// First astronomical year of the decade containing `year`.
fn decade_start(year: i32) -> i32 {
  if year > 0 {
    (year / 10) * 10
  } else {
    -((8 - (year - 1)) / 10) * 10
  }
}

/// Rebuilds a zoned value with a truncated clock time.
fn set_clock(zoned: &ZonedDateTime, hour: i8, minute: i8, second: i8) -> Result<ZonedDateTime> {
  Ok(
    zoned
      .with()
      .hour(hour)
      .minute(minute)
      .second(second)
      .subsec_nanosecond(0)
      .build()?,
  )
}

/// `date_trunc` for an interval value; fields above the unit are preserved.
fn truncate_interval<'a>(arg_li: &[Datum<'a>], id: FuncId) -> Result<Datum<'a>> {
  let field = as_text(arg(arg_li, 0, id)?)?;
  let unit = trunc_unit(field).ok_or(Error::InvalidArgument("unsupported date_trunc unit"))?;
  let interval = match arg(arg_li, 1, id)? {
    Datum::Interval(value) => value,
    other => {
      return Err(Error::TypeMismatch(Box::new(TypeMismatchData {
        expected: "interval",
        actual: type_name(other),
      })));
    }
  };
  let out = match unit {
    TruncUnit::Millennium => clear_below_month(&interval, 12_000),
    TruncUnit::Century => clear_below_month(&interval, 1_200),
    TruncUnit::Decade => clear_below_month(&interval, 120),
    TruncUnit::Year => clear_below_month(&interval, 12),
    TruncUnit::Quarter => clear_below_month(&interval, 3),
    TruncUnit::Month => clear_below_month(&interval, 1),
    TruncUnit::Week => SqlInterval {
      month: interval.month,
      day: trunc_multiple(interval.day, 7),
      micro: 0,
    },
    TruncUnit::Day => SqlInterval {
      month: interval.month,
      day: interval.day,
      micro: 0,
    },
    TruncUnit::Hour => SqlInterval {
      month: interval.month,
      day: interval.day,
      micro: trunc_multiple_i64(interval.micro, 3_600_000_000),
    },
    TruncUnit::Minute => SqlInterval {
      month: interval.month,
      day: interval.day,
      micro: trunc_multiple_i64(interval.micro, 60_000_000),
    },
    TruncUnit::Second => SqlInterval {
      month: interval.month,
      day: interval.day,
      micro: trunc_multiple_i64(interval.micro, 1_000_000),
    },
    TruncUnit::Millisecond => SqlInterval {
      month: interval.month,
      day: interval.day,
      micro: trunc_multiple_i64(interval.micro, 1_000),
    },
    TruncUnit::Microsecond => interval,
  };
  Ok(Datum::Interval(out))
}

/// Zeroes the day and clock fields and truncates months to `width` months.
fn clear_below_month(interval: &SqlInterval, width: i32) -> SqlInterval {
  SqlInterval {
    month: interval.month / width * width,
    day: 0,
    micro: 0,
  }
}

/// Truncates an `i32` component to a multiple of `width`, toward zero.
fn trunc_multiple(value: i32, width: i32) -> i32 {
  value / width * width
}

/// Truncates an `i64` component to a multiple of `width`, toward zero.
fn trunc_multiple_i64(value: i64, width: i64) -> i64 {
  value / width * width
}

/// Field accepted by `extract` and `date_part`.
/// `age` renders the day/time difference as text.
fn age<'a>(arg_li: &[Datum<'a>], id: FuncId, ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  // PostgreSQL `age(timestamp)` is `current_date - timestamp`, i.e. the
  // argument is subtracted from today's midnight.
  let (left, right) = if arg_li.len() > 1 {
    (
      as_timestamp(arg(arg_li, 0, id)?)?,
      as_timestamp(arg(arg_li, 1, id)?)?,
    )
  } else {
    // `current_date` follows the session zone, so the day count must come from
    // the same calendar date; using the raw UTC epoch day shifted `age(ts)` by
    // one day for zones west of UTC around midnight.
    let now = Timestamp::from_microsecond(ctx.now_micro())?;
    let date = now.to_zoned_datetime(ctx.time_zone()).date();
    let today_day = date
      .to_zoned_datetime(TimeZone::UTC)?
      .timestamp()
      .as_microsecond()
      .div_euclid(MICRO_PER_DAY);
    let today = Timestamp::from_microsecond(
      today_day
        .checked_mul(MICRO_PER_DAY)
        .ok_or(Error::NumericOutOfRange("date"))?,
    )?;
    (today, as_timestamp(arg(arg_li, 0, id)?)?)
  };
  let negative = left < right;
  let (high, low) = if negative {
    (right, left)
  } else {
    (left, right)
  };
  let high = high.to_zoned_datetime(TimeZone::UTC).datetime();
  let low = low.to_zoned_datetime(TimeZone::UTC).datetime();
  let high_date = high.date();
  let low_date = low.date();
  let year = i32::from(high_date.year()) - i32::from(low_date.year());
  let month = i32::from(high_date.month()) - i32::from(low_date.month());
  let mut day = i32::from(high_date.day()) - i32::from(low_date.day());
  let mut micro = clock_micro(high) - clock_micro(low);
  let mut month = year * 12 + month;
  if micro < 0 {
    micro += MICRO_PER_DAY;
    day -= 1;
  }
  if day < 0 {
    month -= 1;
    let (borrow_year, borrow_month) = if high_date.month() == 1 {
      (i32::from(high_date.year()) - 1, 12)
    } else {
      (
        i32::from(high_date.year()),
        i32::from(high_date.month()) - 1,
      )
    };
    day += i32::from(days_in_month(borrow_year, borrow_month)?);
  }
  let sign = if negative { -1_i64 } else { 1_i64 };
  Ok(Datum::Interval(SqlInterval {
    month: i32::try_from(i64::from(month) * sign)
      .map_err(|_| Error::NumericOutOfRange("interval"))?,
    day: i32::try_from(i64::from(day) * sign).map_err(|_| Error::NumericOutOfRange("interval"))?,
    micro: micro
      .checked_mul(sign)
      .ok_or(Error::NumericOutOfRange("interval"))?,
  }))
}

/// Microseconds since midnight of one civil timestamp.
pub(super) fn clock_micro(value: DateTime) -> i64 {
  i64::from(value.hour()) * 3_600_000_000
    + i64::from(value.minute()) * 60_000_000
    + i64::from(value.second()) * 1_000_000
    + i64::from(value.subsec_nanosecond() / 1_000)
}

/// Number of days in one calendar month.
fn days_in_month(year: i32, month: i32) -> Result<i8> {
  let year = i16::try_from(year).map_err(|_| Error::NumericOutOfRange("date"))?;
  let month = i8::try_from(month).map_err(|_| Error::NumericOutOfRange("date"))?;
  Date::new(year, month, 1)
    .map(Date::days_in_month)
    .map_err(|_| Error::NumericOutOfRange("date"))
}

/// `timezone(zone, timestamptz)` renders the instant as local wall-clock time.
fn timezone<'a>(arg_li: &[Datum<'a>], id: FuncId) -> Result<Datum<'a>> {
  let zone = resolve_zone_datum(arg(arg_li, 0, id)?)?;
  let stamp = as_timestamp(arg(arg_li, 1, id)?)?;
  let local = stamp.to_zoned_datetime(zone);
  let wall = local
    .datetime()
    .to_zoned_datetime(TimeZone::UTC)?
    .timestamp();
  Ok(Datum::Timestamp(wall))
}

/// `timestamp_to_tz(zone, timestamp)` interprets a wall-clock time in `zone` as a UTC instant.
fn timestamp_to_tz<'a>(arg_li: &[Datum<'a>], id: FuncId) -> Result<Datum<'a>> {
  let zone = resolve_zone_datum(arg(arg_li, 0, id)?)?;
  let wall = as_timestamp(arg(arg_li, 1, id)?)?
    .to_zoned_datetime(TimeZone::UTC)
    .datetime();
  let instant = wall.to_zoned_datetime(zone)?.timestamp();
  Ok(Datum::Timestamp(instant))
}

/// `date_bin(stride, source, origin)`.
fn date_bin<'a>(arg_li: &[Datum<'a>], id: FuncId) -> Result<Datum<'a>> {
  let stride = match arg(arg_li, 0, id)? {
    Datum::Interval(value) => value,
    Datum::Text(text) => super::op::parse_interval_text(text)?,
    other => {
      return Err(Error::TypeMismatch(Box::new(TypeMismatchData {
        expected: "interval",
        actual: type_name(other),
      })));
    }
  };
  if stride.month != 0 {
    return Err(Error::InvalidArgument(
      "date_bin stride cannot contain months",
    ));
  }
  let stride_micro = stride.cmp_micro();
  if stride_micro <= 0 {
    return Err(Error::InvalidArgument("date_bin stride must be positive"));
  }
  let source = as_timestamp(arg(arg_li, 1, id)?)?.as_microsecond();
  let origin = as_timestamp(arg(arg_li, 2, id)?)?.as_microsecond();
  let diff = i128::from(source) - i128::from(origin);
  let bucket = diff.div_euclid(stride_micro);
  let result = i128::from(origin) + bucket * stride_micro;
  let micro_us = i64::try_from(result).map_err(|_| Error::NumericOutOfRange("timestamp"))?;
  Ok(Datum::Timestamp(Timestamp::from_microsecond(micro_us)?))
}

/// Converts a day count into a UTC midnight timestamp.
pub(super) fn date_to_timestamp(day_cnt: i32) -> Result<Timestamp> {
  let micro_us = i64::from(day_cnt)
    .checked_mul(SEC_PER_DAY * 1_000_000)
    .ok_or(Error::NumericOutOfRange("timestamp"))?;
  Timestamp::from_microsecond(micro_us).map_err(|_| Error::NumericOutOfRange("timestamp"))
}

/// Extracts a timestamp value.
pub(super) fn as_timestamp(datum: Datum<'_>) -> Result<Timestamp> {
  match datum {
    Datum::Timestamp(value) => Ok(value),
    Datum::Date(day_cnt) => date_to_timestamp(day_cnt),
    other => Err(Error::TypeMismatch(Box::new(TypeMismatchData {
      expected: "timestamptz",
      actual: type_name(other),
    }))),
  }
}

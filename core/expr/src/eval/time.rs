//! Calendar and time-zone built-ins backed by `jiff`.

use anydb_base::{Datum, MICRO_PER_DAY, SEC_PER_DAY, SqlDecimal, SqlInterval, now_us};
use jiff::{
  Span, Timestamp, ZonedDateTime,
  civil::{Date, DateTime},
  tz::TimeZone,
};

use super::{
  EvalCtx,
  func_call::arg,
  op::{as_f64, as_text, type_name},
  zone::resolve_zone_datum,
};
use crate::{
  error::{Error, Result},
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
    FuncId::DatePart => date_part(arg_li, id, TimeZone::UTC, ctx),
    FuncId::Extract => extract(arg_li, id, ctx.time_zone(), ctx),
    FuncId::ExtractTs => extract(arg_li, id, TimeZone::UTC, ctx),
    FuncId::Age => age(arg_li, id, ctx),
    FuncId::Timezone => timezone(arg_li, id),
    FuncId::TimestampToTz => timestamp_to_tz(arg_li, id),
    FuncId::ToTimestamp => to_timestamp(arg(arg_li, 0, id)?),
    FuncId::DateBin | FuncId::DateBinTs => date_bin(arg_li, id),
    _ => Err(Error::InvalidArgument("not a time function")),
  }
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
    TruncUnit::Year => zoned.first_of_year()?.timestamp(),
    TruncUnit::Quarter => {
      let month = (zoned.month() - 1) / 3 * 3 + 1;
      Date::new(zoned.year(), month, 1)?
        .to_zoned_datetime(zone)?
        .start_of_day()?
        .timestamp()
    }
    TruncUnit::Month => zoned.first_of_month()?.timestamp(),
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
/// Centuries and millennia start at year 1 (`1901`, `2001`), while decades
/// align to the year divisible by ten (`2020`).
fn first_year(year: i16, width: i32, from_one: bool, zone: TimeZone) -> Result<Timestamp> {
  let year = i32::from(year);
  let start = if from_one {
    year - (year - 1).rem_euclid(width)
  } else {
    year - year.rem_euclid(width)
  };
  let start = i16::try_from(start).map_err(|_| Error::NumericOutOfRange("date"))?;
  Ok(
    Date::new(start, 1, 1)?
      .to_zoned_datetime(zone)?
      .start_of_day()?
      .timestamp(),
  )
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
      return Err(Error::TypeMismatch {
        expected: "interval",
        actual: type_name(other),
      });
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
enum ExtractUnit {
  /// Seconds since the Unix epoch.
  Epoch,
  /// Julian day number.
  Julian,
  /// Calendar millennium.
  Millennium,
  /// Calendar century.
  Century,
  /// Calendar decade.
  Decade,
  /// Calendar year.
  Year,
  /// ISO 8601 week-numbering year.
  IsoYear,
  /// Calendar month.
  Month,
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
  /// Clock nanosecond.
  Nanosecond,
  /// Day of week, Sunday as zero.
  Dow,
  /// ISO day of week, Monday as one.
  IsoDow,
  /// Day of year.
  Doy,
  /// ISO week number.
  Week,
  /// Calendar quarter.
  Quarter,
  /// UTC offset in seconds.
  Timezone,
  /// Hour component of the UTC offset.
  TimezoneHour,
  /// Minute component of the UTC offset.
  TimezoneMinute,
}

/// Parses an `extract` field without allocating a lowercased copy.
fn extract_unit(field: &str) -> Option<ExtractUnit> {
  let singular = field.strip_suffix('s').unwrap_or(field);
  Some(if singular.eq_ignore_ascii_case("epoch") {
    ExtractUnit::Epoch
  } else if singular.eq_ignore_ascii_case("julian") {
    ExtractUnit::Julian
  } else if singular.eq_ignore_ascii_case("millennium") {
    ExtractUnit::Millennium
  } else if singular.eq_ignore_ascii_case("century") {
    ExtractUnit::Century
  } else if singular.eq_ignore_ascii_case("decade") {
    ExtractUnit::Decade
  } else if singular.eq_ignore_ascii_case("year") {
    ExtractUnit::Year
  } else if singular.eq_ignore_ascii_case("isoyear") {
    ExtractUnit::IsoYear
  } else if singular.eq_ignore_ascii_case("month") {
    ExtractUnit::Month
  } else if singular.eq_ignore_ascii_case("day") {
    ExtractUnit::Day
  } else if singular.eq_ignore_ascii_case("hour") {
    ExtractUnit::Hour
  } else if singular.eq_ignore_ascii_case("minute") {
    ExtractUnit::Minute
  } else if singular.eq_ignore_ascii_case("second") {
    ExtractUnit::Second
  } else if singular.eq_ignore_ascii_case("millisecond") {
    ExtractUnit::Millisecond
  } else if singular.eq_ignore_ascii_case("microsecond") {
    ExtractUnit::Microsecond
  } else if singular.eq_ignore_ascii_case("nanosecond") {
    ExtractUnit::Nanosecond
  } else if singular.eq_ignore_ascii_case("dow") {
    ExtractUnit::Dow
  } else if singular.eq_ignore_ascii_case("isodow") {
    ExtractUnit::IsoDow
  } else if singular.eq_ignore_ascii_case("doy") {
    ExtractUnit::Doy
  } else if singular.eq_ignore_ascii_case("week") {
    ExtractUnit::Week
  } else if singular.eq_ignore_ascii_case("quarter") {
    ExtractUnit::Quarter
  } else if singular.eq_ignore_ascii_case("timezone") {
    ExtractUnit::Timezone
  } else if singular.eq_ignore_ascii_case("timezone_hour") {
    ExtractUnit::TimezoneHour
  } else if singular.eq_ignore_ascii_case("timezone_minute") {
    ExtractUnit::TimezoneMinute
  } else {
    return None;
  })
}

/// `extract` returns `numeric`; `date_part` narrows the same value to `float8`.
fn date_part<'a>(
  arg_li: &[Datum<'a>],
  id: FuncId,
  zone: TimeZone,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  let value = extract(arg_li, id, zone, ctx)?;
  let Datum::Numeric(numeric) = value else {
    return Ok(Datum::Null);
  };
  let value = numeric
    .to_f64_lossy()
    .ok_or(Error::NumericOutOfRange("date_part"))?;
  Ok(Datum::Float8(value))
}

/// `extract`.
fn extract<'a>(
  arg_li: &[Datum<'a>],
  id: FuncId,
  zone: TimeZone,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  let field = as_text(arg(arg_li, 0, id)?)?;
  let unit = extract_unit(field).ok_or(Error::InvalidArgument("unsupported extract field"))?;
  let source = arg(arg_li, 1, id)?;
  let value = match source {
    Datum::Interval(interval) => interval_extract_value(&unit, &interval)?,
    Datum::Time(micro) => time_extract(&unit, micro, 0)?,
    Datum::TimeTz(micro, offset) => time_extract(&unit, micro, offset)?,
    // A `date` is timezone-less, so its calendar fields never shift.
    Datum::Date(day_cnt) => timestamp_extract(&unit, date_to_timestamp(day_cnt)?, TimeZone::UTC)?,
    other => timestamp_extract(&unit, as_timestamp(other)?, zone)?,
  };
  Ok(Datum::Numeric(ctx.alloc_numeric(value)))
}

/// Extracts one field from an interval value into an owned decimal.
fn interval_extract_value(unit: &ExtractUnit, interval: &SqlInterval) -> Result<SqlDecimal> {
  let month = i128::from(interval.month);
  let value = match unit {
    // PostgreSQL's interval `epoch` uses the month = 30 days convention.
    ExtractUnit::Epoch => {
      let total = month * 30 * i128::from(MICRO_PER_DAY)
        + i128::from(interval.day) * i128::from(MICRO_PER_DAY)
        + i128::from(interval.micro);
      SqlDecimal::small(total, 6)
    }
    ExtractUnit::Millennium => SqlDecimal::from(month / 12_000),
    ExtractUnit::Century => SqlDecimal::from(month / 1_200),
    ExtractUnit::Decade => SqlDecimal::from(month / 120),
    ExtractUnit::Year => SqlDecimal::from(month / 12),
    ExtractUnit::Month => SqlDecimal::from(month % 12),
    ExtractUnit::Day => SqlDecimal::from(i128::from(interval.day)),
    ExtractUnit::Hour => SqlDecimal::from(i128::from(interval.micro / 3_600_000_000)),
    ExtractUnit::Minute => SqlDecimal::from(i128::from((interval.micro / 60_000_000) % 60)),
    ExtractUnit::Second => SqlDecimal::small(i128::from(interval.micro % 60_000_000), 6),
    ExtractUnit::Millisecond => SqlDecimal::small(i128::from(interval.micro % 60_000_000), 3),
    ExtractUnit::Microsecond => SqlDecimal::from(i128::from(interval.micro % 60_000_000)),
    ExtractUnit::Nanosecond => SqlDecimal::from(i128::from(interval.micro % 60_000_000) * 1_000),
    ExtractUnit::Quarter => {
      let quarter = if interval.month >= 0 {
        (interval.month % 12) / 3 + 1
      } else {
        -((interval.month.unsigned_abs() % 12) as i32 / 3 + 1)
      };
      SqlDecimal::from(i128::from(quarter))
    }
    ExtractUnit::Timezone
    | ExtractUnit::TimezoneHour
    | ExtractUnit::TimezoneMinute
    | ExtractUnit::Julian
    | ExtractUnit::IsoYear
    | ExtractUnit::Dow
    | ExtractUnit::IsoDow
    | ExtractUnit::Doy
    | ExtractUnit::Week => {
      return Err(Error::InvalidArgument(
        "unsupported extract field for interval",
      ));
    }
  };
  Ok(value)
}

/// Extracts one field from a `time` or `timetz` value.
fn time_extract(unit: &ExtractUnit, micro: i64, offset: i32) -> Result<SqlDecimal> {
  let value = match unit {
    ExtractUnit::Epoch => SqlDecimal::small(i128::from(micro), 6),
    ExtractUnit::Hour => SqlDecimal::from(i128::from(micro / 3_600_000_000)),
    ExtractUnit::Minute => SqlDecimal::from(i128::from((micro / 60_000_000) % 60)),
    ExtractUnit::Second => SqlDecimal::small(i128::from(micro % 60_000_000), 6),
    ExtractUnit::Millisecond => SqlDecimal::small(i128::from(micro % 60_000_000), 3),
    ExtractUnit::Microsecond => SqlDecimal::from(i128::from(micro % 60_000_000)),
    ExtractUnit::Nanosecond => SqlDecimal::from(i128::from(micro % 60_000_000) * 1_000),
    ExtractUnit::Timezone => SqlDecimal::from(i128::from(offset)),
    ExtractUnit::TimezoneHour => SqlDecimal::from(i128::from(offset / 3_600)),
    ExtractUnit::TimezoneMinute => SqlDecimal::from(i128::from((offset % 3_600) / 60)),
    _ => {
      return Err(Error::InvalidArgument("unsupported extract field for time"));
    }
  };
  Ok(value)
}

/// Extracts one field from a timestamp rendered in `zone`.
fn timestamp_extract(unit: &ExtractUnit, stamp: Timestamp, zone: TimeZone) -> Result<SqlDecimal> {
  let offset = zone.to_offset(stamp).seconds();
  let zoned = stamp.to_zoned_datetime(zone);
  let micro = stamp.as_microsecond();
  let value = match unit {
    ExtractUnit::Epoch => SqlDecimal::small(i128::from(micro), 6),
    // Julian day zero is noon on 4713-11-24 BC; the Unix epoch is JD
    // 2440587.5, and one day is 86.4 billion microseconds.
    ExtractUnit::Julian => {
      let julian = 2_440_587.5 + micro as f64 / 86_400_000_000.0;
      SqlDecimal::small((julian * 1_000_000.0).round() as i128, 6)
    }
    ExtractUnit::Millennium => {
      SqlDecimal::from(i128::from((i32::from(zoned.year()) - 1) / 1_000 + 1))
    }
    ExtractUnit::Century => SqlDecimal::from(i128::from((i32::from(zoned.year()) - 1) / 100 + 1)),
    ExtractUnit::Decade => SqlDecimal::from(i128::from(zoned.year() / 10)),
    ExtractUnit::Year => SqlDecimal::from(i128::from(zoned.year())),
    ExtractUnit::IsoYear => SqlDecimal::from(i128::from(zoned.iso_week_date().year())),
    ExtractUnit::Month => SqlDecimal::from(i128::from(zoned.month())),
    ExtractUnit::Day => SqlDecimal::from(i128::from(zoned.day())),
    ExtractUnit::Hour => SqlDecimal::from(i128::from(zoned.hour())),
    ExtractUnit::Minute => SqlDecimal::from(i128::from(zoned.minute())),
    ExtractUnit::Second => {
      let second =
        i128::from(zoned.second()) * 1_000_000 + i128::from(zoned.subsec_nanosecond() / 1_000);
      SqlDecimal::small(second, 6)
    }
    ExtractUnit::Millisecond => {
      let milli =
        i128::from(zoned.second()) * 1_000 + i128::from(zoned.subsec_nanosecond() / 1_000_000);
      SqlDecimal::from(milli)
    }
    ExtractUnit::Microsecond => {
      let part =
        i128::from(zoned.second()) * 1_000_000 + i128::from(zoned.subsec_nanosecond() / 1_000);
      SqlDecimal::from(part)
    }
    ExtractUnit::Nanosecond => {
      let part = i128::from(zoned.second()) * 1_000_000_000 + i128::from(zoned.subsec_nanosecond());
      SqlDecimal::from(part)
    }
    ExtractUnit::Dow => SqlDecimal::from(i128::from(zoned.weekday() as i16 % 7)),
    ExtractUnit::IsoDow => SqlDecimal::from(i128::from(zoned.weekday() as i16)),
    ExtractUnit::Doy => SqlDecimal::from(i128::from(zoned.day_of_year())),
    ExtractUnit::Week => SqlDecimal::from(i128::from(zoned.iso_week_date().week())),
    ExtractUnit::Quarter => SqlDecimal::from(i128::from((zoned.month() - 1) / 3 + 1)),
    ExtractUnit::Timezone => SqlDecimal::from(i128::from(offset)),
    ExtractUnit::TimezoneHour => SqlDecimal::from(i128::from(offset / 3_600)),
    ExtractUnit::TimezoneMinute => SqlDecimal::from(i128::from((offset % 3_600) / 60)),
  };
  Ok(value)
}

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
    let today_day = ctx.now_micro().div_euclid(MICRO_PER_DAY);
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
fn clock_micro(value: DateTime) -> i64 {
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
      return Err(Error::TypeMismatch {
        expected: "interval",
        actual: type_name(other),
      });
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
fn date_to_timestamp(day_cnt: i32) -> Result<Timestamp> {
  let micro_us = i64::from(day_cnt)
    .checked_mul(SEC_PER_DAY * 1_000_000)
    .ok_or(Error::NumericOutOfRange("timestamp"))?;
  Timestamp::from_microsecond(micro_us).map_err(|_| Error::NumericOutOfRange("timestamp"))
}

/// Extracts a timestamp value.
fn as_timestamp(datum: Datum<'_>) -> Result<Timestamp> {
  match datum {
    Datum::Timestamp(value) => Ok(value),
    Datum::Date(day_cnt) => date_to_timestamp(day_cnt),
    other => Err(Error::TypeMismatch {
      expected: "timestamptz",
      actual: type_name(other),
    }),
  }
}

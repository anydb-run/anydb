//! Calendar and time-zone built-ins backed by `jiff`.

use anydb_base::{Datum, now_us};
use itoa::Buffer;
use jiff::{
  Timestamp,
  civil::Date,
  tz::{Offset, TimeZone},
};

use super::{
  EvalCtx,
  op::{as_f64, as_text, type_name},
};
use crate::{
  error::{Error, Result},
  func::FuncId,
};

/// Seconds in one day.
const SECS_PER_DAY: i64 = 86_400;

/// Microseconds in one day.
const MICROS_PER_DAY: i64 = 86_400_000_000;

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
    FuncId::DateTrunc => truncate(arg_li),
    FuncId::DatePart | FuncId::Extract => extract(arg_li),
    FuncId::Age => age(arg_li, ctx),
    FuncId::Timezone => timezone(arg_li),
    FuncId::TimestampToTz => timestamp_to_tz(arg_li),
    FuncId::ToTimestamp => to_timestamp(
      arg_li
        .first()
        .copied()
        .ok_or(Error::InvalidArgument("to_timestamp expects one argument"))?,
    ),
    FuncId::DateBin | FuncId::DateBinTs => date_bin(arg_li),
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
  if !(i64::MIN as f64..=i64::MAX as f64).contains(&micro) {
    return Err(Error::NumericOutOfRange("timestamp"));
  }
  Ok(Datum::Timestamp(Timestamp::from_microsecond(micro as i64)?))
}

/// `current_date`: UTC calendar day of the statement timestamp.
fn current_date(ctx: &EvalCtx<'_>) -> Result<Datum<'static>> {
  let day_cnt = ctx.now_micro().div_euclid(MICROS_PER_DAY);
  let day_cnt = i32::try_from(day_cnt).map_err(|_| Error::NumericOutOfRange("date"))?;
  Ok(Datum::Date(day_cnt))
}

/// `current_time`/`localtime`: wall-clock time of the statement timestamp.
fn current_time(ctx: &EvalCtx<'_>) -> Result<Datum<'static>> {
  Ok(Datum::Time(ctx.now_micro().rem_euclid(MICROS_PER_DAY)))
}

/// Unit accepted by `date_trunc`.
enum TruncUnit {
  /// Calendar year.
  Year,
  /// Calendar quarter.
  Quarter,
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
}

/// Parses a `date_trunc` unit without allocating a lowercased copy.
fn trunc_unit(field: &str) -> Option<TruncUnit> {
  Some(if field.eq_ignore_ascii_case("year") {
    TruncUnit::Year
  } else if field.eq_ignore_ascii_case("quarter") {
    TruncUnit::Quarter
  } else if field.eq_ignore_ascii_case("month") {
    TruncUnit::Month
  } else if field.eq_ignore_ascii_case("day") {
    TruncUnit::Day
  } else if field.eq_ignore_ascii_case("hour") {
    TruncUnit::Hour
  } else if field.eq_ignore_ascii_case("minute") {
    TruncUnit::Minute
  } else if field.eq_ignore_ascii_case("second") {
    TruncUnit::Second
  } else if field.eq_ignore_ascii_case("millisecond") {
    TruncUnit::Millisecond
  } else if field.eq_ignore_ascii_case("microsecond") {
    TruncUnit::Microsecond
  } else {
    return None;
  })
}

/// `date_trunc`.
fn truncate<'a>(arg_li: &[Datum<'a>]) -> Result<Datum<'a>> {
  let field = as_text(first(arg_li)?)?;
  let unit = trunc_unit(field).ok_or(Error::InvalidArgument("unsupported date_trunc unit"))?;
  let stamp = as_timestamp(second(arg_li, 1)?)?;
  let zoned = stamp.to_zoned_datetime(TimeZone::UTC);
  let truncated = match unit {
    TruncUnit::Year => zoned.first_of_year()?.timestamp(),
    TruncUnit::Quarter => {
      let month = (zoned.month() - 1) / 3 * 3 + 1;
      Date::new(zoned.year(), month, 1)?
        .to_zoned_datetime(TimeZone::UTC)?
        .timestamp()
    }
    TruncUnit::Month => zoned.first_of_month()?.timestamp(),
    TruncUnit::Day => zoned.start_of_day()?.timestamp(),
    TruncUnit::Hour => zoned
      .with()
      .minute(0)
      .second(0)
      .subsec_nanosecond(0)
      .build()?
      .timestamp(),
    TruncUnit::Minute => zoned
      .with()
      .second(0)
      .subsec_nanosecond(0)
      .build()?
      .timestamp(),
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

/// Field accepted by `extract` and `date_part`.
enum ExtractUnit {
  /// Seconds since the Unix epoch.
  Epoch,
  /// Calendar year.
  Year,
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
}

/// Parses an `extract` field without allocating a lowercased copy.
fn extract_unit(field: &str) -> Option<ExtractUnit> {
  Some(if field.eq_ignore_ascii_case("epoch") {
    ExtractUnit::Epoch
  } else if field.eq_ignore_ascii_case("year") {
    ExtractUnit::Year
  } else if field.eq_ignore_ascii_case("month") {
    ExtractUnit::Month
  } else if field.eq_ignore_ascii_case("day") {
    ExtractUnit::Day
  } else if field.eq_ignore_ascii_case("hour") {
    ExtractUnit::Hour
  } else if field.eq_ignore_ascii_case("minute") {
    ExtractUnit::Minute
  } else if field.eq_ignore_ascii_case("second") {
    ExtractUnit::Second
  } else if field.eq_ignore_ascii_case("millisecond") {
    ExtractUnit::Millisecond
  } else if field.eq_ignore_ascii_case("microsecond") {
    ExtractUnit::Microsecond
  } else if field.eq_ignore_ascii_case("nanosecond") {
    ExtractUnit::Nanosecond
  } else if field.eq_ignore_ascii_case("dow") {
    ExtractUnit::Dow
  } else if field.eq_ignore_ascii_case("isodow") {
    ExtractUnit::IsoDow
  } else if field.eq_ignore_ascii_case("doy") {
    ExtractUnit::Doy
  } else if field.eq_ignore_ascii_case("week") {
    ExtractUnit::Week
  } else if field.eq_ignore_ascii_case("quarter") {
    ExtractUnit::Quarter
  } else {
    return None;
  })
}

/// `extract` and `date_part`.
fn extract<'a>(arg_li: &[Datum<'a>]) -> Result<Datum<'a>> {
  let field = as_text(first(arg_li)?)?;
  let unit = extract_unit(field).ok_or(Error::InvalidArgument("unsupported extract field"))?;
  let source = second(arg_li, 1)?;
  if let Datum::Interval(iv) = source {
    // Intervals use PostgreSQL's month = 30 days convention for `epoch`.
    let value = match unit {
      ExtractUnit::Epoch => {
        f64::from(iv.month) * 2_592_000.0
          + f64::from(iv.day) * 86_400.0
          + iv.micro as f64 / 1_000_000.0
      }
      ExtractUnit::Year => f64::from(iv.month / 12),
      ExtractUnit::Month => f64::from(iv.month % 12),
      ExtractUnit::Day => f64::from(iv.day),
      ExtractUnit::Hour => (iv.micro / 3_600_000_000) as f64,
      ExtractUnit::Minute => ((iv.micro / 60_000_000) % 60) as f64,
      ExtractUnit::Second => (iv.micro % 60_000_000) as f64 / 1_000_000.0,
      ExtractUnit::Millisecond => (iv.micro % 60_000_000) as f64 / 1_000.0,
      ExtractUnit::Microsecond => (iv.micro % 60_000_000) as f64,
      ExtractUnit::Nanosecond => (iv.micro % 60_000_000) as f64 * 1_000.0,
      ExtractUnit::Quarter => f64::from(if iv.month >= 0 {
        (iv.month % 12) / 3 + 1
      } else {
        -((iv.month.unsigned_abs() % 12) as i32 / 3 + 1)
      }),
      ExtractUnit::Dow | ExtractUnit::IsoDow | ExtractUnit::Doy | ExtractUnit::Week => {
        return Err(Error::InvalidArgument(
          "unsupported extract field for interval",
        ));
      }
    };
    return Ok(Datum::Float8(value));
  }
  let stamp = as_timestamp(source)?;
  let zoned = stamp.to_zoned_datetime(TimeZone::UTC);
  let value = match unit {
    ExtractUnit::Epoch => stamp.as_microsecond() as f64 / 1_000_000.0,
    ExtractUnit::Year => f64::from(zoned.year()),
    ExtractUnit::Month => f64::from(zoned.month()),
    ExtractUnit::Day => f64::from(zoned.day()),
    ExtractUnit::Hour => f64::from(zoned.hour()),
    ExtractUnit::Minute => f64::from(zoned.minute()),
    ExtractUnit::Second => f64::from(zoned.second()) + f64::from(zoned.subsec_nanosecond()) / 1e9,
    ExtractUnit::Millisecond => {
      f64::from(zoned.second()) * 1e3 + f64::from(zoned.subsec_nanosecond()) / 1e6
    }
    ExtractUnit::Microsecond => {
      f64::from(zoned.second()) * 1e6 + f64::from(zoned.subsec_nanosecond()) / 1e3
    }
    ExtractUnit::Nanosecond => {
      f64::from(zoned.second()) * 1e9 + f64::from(zoned.subsec_nanosecond())
    }
    ExtractUnit::Dow => f64::from(zoned.weekday() as i16 % 7),
    ExtractUnit::IsoDow => f64::from(zoned.weekday() as i16),
    ExtractUnit::Doy => f64::from(zoned.day_of_year()),
    ExtractUnit::Week => f64::from(zoned.iso_week_date().week()),
    ExtractUnit::Quarter => f64::from((zoned.month() - 1) / 3 + 1),
  };
  Ok(Datum::Float8(value))
}

/// `age` renders the day/time difference as text.
fn age<'a>(arg_li: &[Datum<'a>], ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  // PostgreSQL `age(timestamp)` is `current_date - timestamp`, i.e. the
  // argument is subtracted from today's midnight.
  let (left, right) = if arg_li.len() > 1 {
    (
      as_timestamp(first(arg_li)?)?,
      as_timestamp(second(arg_li, 1)?)?,
    )
  } else {
    let today_day = ctx.now_micro().div_euclid(MICROS_PER_DAY);
    let today = Timestamp::from_microsecond(
      today_day
        .checked_mul(MICROS_PER_DAY)
        .ok_or(Error::NumericOutOfRange("date"))?,
    )?;
    (today, as_timestamp(first(arg_li)?)?)
  };
  let total = left.as_second().saturating_sub(right.as_second());
  let sign = if total < 0 { "-" } else { "" };
  let absolute = total.unsigned_abs();
  let day = absolute / SECS_PER_DAY as u64;
  let remainder = absolute % SECS_PER_DAY as u64;
  let hour = remainder / 3_600;
  let minute = remainder % 3_600 / 60;
  let second = remainder % 60;
  let mut out = String::with_capacity(32);
  out.push_str(sign);
  out.push_str(Buffer::new().format(day));
  out.push_str(if day == 1 { " day " } else { " days " });
  push_two(&mut out, hour);
  out.push(':');
  push_two(&mut out, minute);
  out.push(':');
  push_two(&mut out, second);
  Ok(Datum::Text(ctx.alloc_text_owned(out)))
}

/// Writes a two-digit zero-padded component.
fn push_two(out: &mut String, value: u64) {
  if value < 10 {
    out.push('0');
  }
  out.push_str(Buffer::new().format(value));
}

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

/// `timezone(zone, timestamptz)` renders the instant as local wall-clock time.
fn timezone<'a>(arg_li: &[Datum<'a>]) -> Result<Datum<'a>> {
  let zone = resolve_zone(as_text(first(arg_li)?)?)?;
  let stamp = as_timestamp(second(arg_li, 1)?)?;
  let local = stamp.to_zoned_datetime(zone);
  let wall = local
    .datetime()
    .to_zoned_datetime(TimeZone::UTC)?
    .timestamp();
  Ok(Datum::Timestamp(wall))
}

/// `timestamp_to_tz(zone, timestamp)` interprets a wall-clock time in `zone` as a UTC instant.
fn timestamp_to_tz<'a>(arg_li: &[Datum<'a>]) -> Result<Datum<'a>> {
  let zone = resolve_zone(as_text(first(arg_li)?)?)?;
  let wall = as_timestamp(second(arg_li, 1)?)?
    .to_zoned_datetime(TimeZone::UTC)
    .datetime();
  let instant = wall.to_zoned_datetime(zone)?.timestamp();
  Ok(Datum::Timestamp(instant))
}

/// `date_bin(stride, source, origin)`.
fn date_bin<'a>(arg_li: &[Datum<'a>]) -> Result<Datum<'a>> {
  let stride = match first(arg_li)? {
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
  let stride_micro =
    i128::from(stride.day) * SECS_PER_DAY as i128 * 1_000_000 + i128::from(stride.micro);
  if stride_micro <= 0 {
    return Err(Error::InvalidArgument("date_bin stride must be positive"));
  }
  let source = as_timestamp(second(arg_li, 1)?)?.as_microsecond();
  let origin = as_timestamp(second(arg_li, 2)?)?.as_microsecond();
  let diff = i128::from(source) - i128::from(origin);
  let bucket = diff.div_euclid(stride_micro);
  let result = i128::from(origin) + bucket * stride_micro;
  let micro_us = i64::try_from(result).map_err(|_| Error::NumericOutOfRange("timestamp"))?;
  Ok(Datum::Timestamp(Timestamp::from_microsecond(micro_us)?))
}

/// First argument.
fn first<'a>(arg_li: &[Datum<'a>]) -> Result<Datum<'a>> {
  arg_li
    .first()
    .copied()
    .ok_or(Error::InvalidArgument("missing argument"))
}

/// Argument at `index`.
fn second<'a>(arg_li: &[Datum<'a>], index: usize) -> Result<Datum<'a>> {
  arg_li
    .get(index)
    .copied()
    .ok_or(Error::InvalidArgument("missing argument"))
}

/// Extracts a timestamp value.
fn as_timestamp(datum: Datum<'_>) -> Result<Timestamp> {
  match datum {
    Datum::Timestamp(value) => Ok(value),
    Datum::Date(day_cnt) => {
      let micro_us = i64::from(day_cnt)
        .checked_mul(SECS_PER_DAY * 1_000_000)
        .ok_or(Error::NumericOutOfRange("timestamp"))?;
      Timestamp::from_microsecond(micro_us).map_err(|_| Error::NumericOutOfRange("timestamp"))
    }
    other => Err(Error::TypeMismatch {
      expected: "timestamptz",
      actual: type_name(other),
    }),
  }
}

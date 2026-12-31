//! Calendar field extraction shared by `extract` and `date_part`.

use anydb_base::{Datum, MICRO_PER_DAY, SqlDecimal, SqlInterval};
use jiff::{Timestamp, tz::TimeZone};

use super::{
  EvalCtx,
  func_call::arg,
  op::as_text,
  time::{as_timestamp, clock_micro, date_to_timestamp},
};
use crate::{
  error::{Error, Result},
  func::FuncId,
};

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
  if field.eq_ignore_ascii_case("centuries") {
    return Some(ExtractUnit::Century);
  }
  if field.eq_ignore_ascii_case("millennia") {
    return Some(ExtractUnit::Millennium);
  }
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
pub(super) fn date_part<'a>(
  arg_li: &[Datum<'a>],
  id: FuncId,
  zone: TimeZone,
  has_zone: bool,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  let value = extract(arg_li, id, zone, has_zone, ctx)?;
  let Datum::Numeric(numeric) = value else {
    return Ok(Datum::Null);
  };
  let value = numeric
    .to_f64_lossy()
    .ok_or(Error::NumericOutOfRange("date_part"))?;
  Ok(Datum::Float8(value))
}

/// `extract`.
pub(super) fn extract<'a>(
  arg_li: &[Datum<'a>],
  id: FuncId,
  zone: TimeZone,
  has_zone: bool,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  let field = as_text(arg(arg_li, 0, id)?)?;
  let unit = extract_unit(field).ok_or(Error::InvalidArgument("unsupported extract field"))?;
  let source = arg(arg_li, 1, id)?;
  let value = match source {
    Datum::Interval(interval) => interval_extract_value(&unit, &interval)?,
    Datum::Time(micro) => time_extract(&unit, micro, None)?,
    Datum::TimeTz(micro, offset) => time_extract(&unit, micro, Some(offset))?,
    // A `date` is timezone-less, so its calendar fields never shift and its
    // time-zone fields are rejected like a `timestamp without time zone`.
    Datum::Date(day_cnt) => {
      timestamp_extract(&unit, date_to_timestamp(day_cnt)?, TimeZone::UTC, false)?
    }
    other => timestamp_extract(&unit, as_timestamp(other)?, zone, has_zone)?,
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
///
/// `offset` is the UTC offset in seconds east of Greenwich for `timetz`, and
/// `None` for a bare `time`, whose time-zone fields PostgreSQL rejects.
fn time_extract(unit: &ExtractUnit, micro: i64, offset: Option<i32>) -> Result<SqlDecimal> {
  let value = match unit {
    // A `timetz` epoch subtracts its offset to recover the absolute instant.
    ExtractUnit::Epoch => {
      let base = match offset {
        Some(offset) => i128::from(micro) - i128::from(offset) * 1_000_000,
        None => i128::from(micro),
      };
      SqlDecimal::small(base, 6)
    }
    ExtractUnit::Hour => SqlDecimal::from(i128::from(micro / 3_600_000_000)),
    ExtractUnit::Minute => SqlDecimal::from(i128::from((micro / 60_000_000) % 60)),
    ExtractUnit::Second => SqlDecimal::small(i128::from(micro % 60_000_000), 6),
    ExtractUnit::Millisecond => SqlDecimal::small(i128::from(micro % 60_000_000), 3),
    ExtractUnit::Microsecond => SqlDecimal::from(i128::from(micro % 60_000_000)),
    ExtractUnit::Nanosecond => SqlDecimal::from(i128::from(micro % 60_000_000) * 1_000),
    ExtractUnit::Timezone => SqlDecimal::from(i128::from(time_zone_offset(offset)?)),
    ExtractUnit::TimezoneHour => SqlDecimal::from(i128::from(time_zone_offset(offset)? / 3_600)),
    ExtractUnit::TimezoneMinute => {
      SqlDecimal::from(i128::from((time_zone_offset(offset)? % 3_600) / 60))
    }
    _ => {
      return Err(Error::InvalidArgument("unsupported extract field for time"));
    }
  };
  Ok(value)
}

/// Rejects time-zone fields on a `time` value that has no offset.
fn time_zone_offset(offset: Option<i32>) -> Result<i32> {
  offset.ok_or(Error::InvalidArgument(
    "time zone extent not supported for type time",
  ))
}

/// Extracts one field from a timestamp rendered in `zone`.
///
/// `has_zone` is true for `timestamptz`, whose time-zone fields report the
/// session offset; a `timestamp without time zone` rejects those fields.
fn timestamp_extract(
  unit: &ExtractUnit,
  stamp: Timestamp,
  zone: TimeZone,
  has_zone: bool,
) -> Result<SqlDecimal> {
  let offset = zone.to_offset(stamp).seconds();
  let zoned = stamp.to_zoned_datetime(zone);
  let micro = stamp.as_microsecond();
  let value = match unit {
    ExtractUnit::Epoch => SqlDecimal::small(i128::from(micro), 6),
    // PostgreSQL computes `date2j` for the local calendar day, then adds the
    // local time of day as a fraction of one day.
    ExtractUnit::Julian => {
      let date = zoned.date();
      let day = date2j(
        i32::from(date.year()),
        i32::from(date.month()),
        i32::from(date.day()),
      );
      let day_micro = i128::from(clock_micro(zoned.datetime()));
      // `day + micro/86_400_000_000`, scaled to six fractional digits.
      let frac = div_round(day_micro * 1_000_000, 86_400_000_000);
      SqlDecimal::small(i128::from(day) * 1_000_000 + frac, 6)
    }
    ExtractUnit::Millennium => {
      SqlDecimal::from(i128::from(extract_millennium(i32::from(zoned.year()))))
    }
    ExtractUnit::Century => SqlDecimal::from(i128::from(extract_century(i32::from(zoned.year())))),
    ExtractUnit::Decade => SqlDecimal::from(i128::from(extract_decade(i32::from(zoned.year())))),
    ExtractUnit::Year => SqlDecimal::from(i128::from(extract_year(i32::from(zoned.year())))),
    ExtractUnit::IsoYear => {
      let year = i32::from(zoned.iso_week_date().year());
      SqlDecimal::from(i128::from(if year <= 0 { year - 1 } else { year }))
    }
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
      // Keep sub-millisecond precision as a three-decimal numeric.
      let milli =
        i128::from(zoned.second()) * 1_000_000 + i128::from(zoned.subsec_nanosecond() / 1_000);
      SqlDecimal::small(milli, 3)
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
    ExtractUnit::Timezone if has_zone => SqlDecimal::from(i128::from(offset)),
    ExtractUnit::TimezoneHour if has_zone => SqlDecimal::from(i128::from(offset / 3_600)),
    ExtractUnit::TimezoneMinute if has_zone => SqlDecimal::from(i128::from((offset % 3_600) / 60)),
    ExtractUnit::Timezone | ExtractUnit::TimezoneHour | ExtractUnit::TimezoneMinute => {
      return Err(Error::InvalidArgument(
        "time zone extent not supported for type timestamp",
      ));
    }
  };
  Ok(value)
}

/// Calendar year in PostgreSQL notation, where 1 BC is `-1` and there is no 0.
fn extract_year(year: i32) -> i32 {
  if year > 0 { year } else { year - 1 }
}

/// Decade number, matching PostgreSQL's BC-aware formula.
fn extract_decade(year: i32) -> i32 {
  if year >= 0 {
    year / 10
  } else {
    -((8 - (year - 1)) / 10)
  }
}

/// Century number, matching PostgreSQL's BC-aware formula.
fn extract_century(year: i32) -> i32 {
  if year > 0 {
    (year + 99) / 100
  } else {
    -((99 - (year - 1)) / 100)
  }
}

/// Millennium number, matching PostgreSQL's BC-aware formula.
fn extract_millennium(year: i32) -> i32 {
  if year > 0 {
    (year + 999) / 1_000
  } else {
    -((999 - (year - 1)) / 1_000)
  }
}

/// PostgreSQL `date2j`: Julian day number of a proleptic Gregorian date.
fn date2j(year: i32, month: i32, day: i32) -> i32 {
  let adjust = (14 - month) / 12;
  let year = year + 4_800 - adjust;
  let month = month + 12 * adjust - 3;
  day + (153 * month + 2) / 5 + 365 * year + year / 4 - year / 100 + year / 400 - 32_045
}

/// Divides two integers, rounding half away from zero.
fn div_round(numerator: i128, denominator: i128) -> i128 {
  let half = denominator / 2;
  if numerator >= 0 {
    (numerator + half) / denominator
  } else {
    (numerator - half) / denominator
  }
}

//! One slice of the scalar operator kernel.

use anydb_base::{Datum, MICRO_PER_DAY, SqlInterval};
use jiff::Timestamp;

use crate::error::{Error, Result};

/// Difference between two timestamps as a day/microsecond interval.
///
/// The microsecond part is split with truncating division so a negative
/// sub-day difference keeps its sign (`-01:00:00`, not `-1 day +23:00:00`).
pub(crate) fn interval_diff(left: &Timestamp, right: &Timestamp) -> Result<Datum<'static>> {
  let micro = left
    .as_microsecond()
    .checked_sub(right.as_microsecond())
    .ok_or_else(|| Error::NumericOutOfRange("interval"))?;
  let day =
    i32::try_from(micro / MICRO_PER_DAY).map_err(|_| Error::NumericOutOfRange("interval"))?;
  Ok(Datum::Interval(SqlInterval {
    month: 0,
    day,
    micro: micro % MICRO_PER_DAY,
  }))
}

/// Adds two intervals and moves whole days out of the time part.
pub(crate) fn interval_combine(
  left: &SqlInterval,
  right: &SqlInterval,
  sign: i128,
) -> Result<SqlInterval> {
  let day = left
    .day
    .checked_add(scaled_i32(right.day, sign)?)
    .ok_or_else(|| Error::NumericOutOfRange("interval"))?;
  let micro = left
    .micro
    .checked_add(scaled_i64(right.micro, sign)?)
    .ok_or_else(|| Error::NumericOutOfRange("interval"))?;
  // Merge days and the time part, then split with truncating division so a
  // negative sub-day remainder keeps its sign instead of becoming
  // `-1 day + 23:00:00`.
  let total = i128::from(day) * i128::from(MICRO_PER_DAY) + i128::from(micro);
  let day = i32::try_from(total / i128::from(MICRO_PER_DAY))
    .map_err(|_| Error::NumericOutOfRange("interval"))?;
  let micro = i64::try_from(total % i128::from(MICRO_PER_DAY))
    .map_err(|_| Error::NumericOutOfRange("interval"))?;
  Ok(SqlInterval {
    month: left
      .month
      .checked_add(scaled_i32(right.month, sign)?)
      .ok_or_else(|| Error::NumericOutOfRange("interval"))?,
    day,
    micro,
  })
}

/// Multiplies an interval component by the operation sign and narrows to `i32`.
pub(crate) fn scaled_i32(value: i32, sign: i128) -> Result<i32> {
  i32::try_from(sign * i128::from(value)).map_err(|_| Error::NumericOutOfRange("interval"))
}

/// Multiplies an interval component by the operation sign and narrows to `i64`.
pub(crate) fn scaled_i64(value: i64, sign: i128) -> Result<i64> {
  i64::try_from(sign * i128::from(value)).map_err(|_| Error::NumericOutOfRange("interval"))
}

pub(crate) fn parse_interval_text(raw: &str) -> Result<SqlInterval> {
  let text = raw.trim().trim_start_matches('@').trim();
  if text.is_empty() {
    return Ok(SqlInterval {
      month: 0,
      day: 0,
      micro: 0,
    });
  }
  let mut out = SqlInterval {
    month: 0,
    day: 0,
    micro: 0,
  };
  let mut token_li = text.split_whitespace();
  while let Some(token) = token_li.next() {
    let token = token.trim_end_matches(',');
    if token.is_empty() {
      continue;
    }
    if token.contains(':') {
      out.micro = out
        .micro
        .checked_add(parse_clock_text(token)?)
        .ok_or(Error::NumericOutOfRange("interval"))?;
      continue;
    }
    let value: f64 = token
      .parse()
      .map_err(|_| Error::InvalidArgument("invalid interval literal"))?;
    // The unit token may carry the separator of a multi-field literal such as
    // `1 year, 2 months`.
    let unit = token_li.next().unwrap_or("second").trim_end_matches(',');
    accumulate_interval(&mut out, value, unit)?;
  }
  Ok(out)
}

pub(crate) fn parse_clock_segment(segment: &str) -> Result<f64> {
  if segment.is_empty() || segment.starts_with(['+', '-']) {
    return Err(Error::InvalidArgument("invalid interval time"));
  }
  let value = segment
    .parse::<f64>()
    .map_err(|_| Error::InvalidArgument("invalid interval time"))?;
  if !value.is_finite() {
    return Err(Error::InvalidArgument("invalid interval time"));
  }
  Ok(value)
}

pub(crate) fn parse_clock_text(text: &str) -> Result<i64> {
  let (negative, body) = if let Some(rest) = text.strip_prefix('-') {
    (true, rest)
  } else if let Some(rest) = text.strip_prefix('+') {
    (false, rest)
  } else {
    (false, text)
  };
  let mut seg_iter = body.split(':');
  let first = seg_iter
    .next()
    .ok_or(Error::InvalidArgument("invalid interval time"))?;
  let second_opt = seg_iter.next();
  let third_opt = seg_iter.next();
  if seg_iter.next().is_some() {
    return Err(Error::InvalidArgument("invalid interval time"));
  }
  let (hour, minute, second) = match (second_opt, third_opt) {
    (Some(minute), Some(second)) => (
      parse_clock_segment(first)?,
      parse_clock_segment(minute)?,
      parse_clock_segment(second)?,
    ),
    // A two-part clock without a fraction is `HH:MM`; only a dotted second
    // part (`MM:SS.fff`) makes the leading field a minute. This mirrors
    // PostgreSQL `DecodeTimeCommon`.
    (Some(second), None) => {
      if second.contains('.') {
        (
          0.0,
          parse_clock_segment(first)?,
          parse_clock_segment(second)?,
        )
      } else {
        (
          parse_clock_segment(first)?,
          parse_clock_segment(second)?,
          0.0,
        )
      }
    }
    (None, None) => (0.0, 0.0, parse_clock_segment(first)?),
    (None, Some(_)) => return Err(Error::InvalidArgument("invalid interval time")),
  };
  let micro = (hour * 3_600.0 + minute * 60.0 + second) * 1_000_000.0;
  if !micro.is_finite() {
    return Err(Error::NumericOutOfRange("interval"));
  }
  let rounded = micro.round();
  if rounded < i64::MIN as f64 || rounded >= -(i64::MIN as f64) {
    return Err(Error::NumericOutOfRange("interval"));
  }
  let val = rounded as i64;
  if negative {
    val
      .checked_neg()
      .ok_or(Error::NumericOutOfRange("interval"))
  } else {
    Ok(val)
  }
}

/// Rounds a finite float to `i32`, reporting out-of-range instead of saturating.
pub(crate) fn round_i32(value: f64) -> Result<i32> {
  if !value.is_finite() || value < f64::from(i32::MIN) || value > f64::from(i32::MAX) {
    return Err(Error::NumericOutOfRange("interval"));
  }
  Ok(value.round() as i32)
}

/// Rounds a finite float to `i64`, reporting out-of-range instead of saturating.
pub(crate) fn round_i64(value: f64) -> Result<i64> {
  if !value.is_finite() || value < i64::MIN as f64 || value >= -(i64::MIN as f64) {
    return Err(Error::NumericOutOfRange("interval"));
  }
  Ok(value.round() as i64)
}

pub(crate) fn accumulate_interval(out: &mut SqlInterval, value: f64, unit: &str) -> Result<()> {
  if !value.is_finite() {
    return Err(Error::InvalidArgument("invalid interval literal"));
  }
  let eq = |singular: &str, plural: &str| {
    unit.eq_ignore_ascii_case(singular) || unit.eq_ignore_ascii_case(plural)
  };
  let micro_us = if eq("year", "years") || eq("yr", "yrs") || unit.eq_ignore_ascii_case("y") {
    out.month = out
      .month
      .checked_add(round_i32(value * 12.0)?)
      .ok_or(Error::NumericOutOfRange("interval"))?;
    return Ok(());
  } else if eq("month", "months") || eq("mon", "mons") {
    out.month = out
      .month
      .checked_add(round_i32(value)?)
      .ok_or(Error::NumericOutOfRange("interval"))?;
    return Ok(());
  } else if eq("week", "weeks") || unit.eq_ignore_ascii_case("w") {
    out.day = out
      .day
      .checked_add(round_i32(value * 7.0)?)
      .ok_or(Error::NumericOutOfRange("interval"))?;
    return Ok(());
  } else if eq("day", "days") || unit.eq_ignore_ascii_case("d") {
    out.day = out
      .day
      .checked_add(round_i32(value)?)
      .ok_or(Error::NumericOutOfRange("interval"))?;
    return Ok(());
  } else if eq("hour", "hours") || eq("hr", "hrs") || unit.eq_ignore_ascii_case("h") {
    value * 3_600_000_000.0
  } else if eq("minute", "minutes") || eq("min", "mins") || unit.eq_ignore_ascii_case("m") {
    value * 60_000_000.0
  } else if eq("second", "seconds") || eq("sec", "secs") || unit.eq_ignore_ascii_case("s") {
    value * 1_000_000.0
  } else if eq("millisecond", "milliseconds") || unit.eq_ignore_ascii_case("ms") {
    value * 1_000.0
  } else if eq("microsecond", "microseconds") || unit.eq_ignore_ascii_case("us") {
    value
  } else {
    return Err(Error::InvalidArgument("unsupported interval unit"));
  };
  out.micro = out
    .micro
    .checked_add(round_i64(micro_us)?)
    .ok_or(Error::NumericOutOfRange("interval"))?;
  Ok(())
}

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

fn is_signed_int_token(token: &str) -> bool {
  let body = token.strip_prefix(['+', '-']).unwrap_or(token);
  !body.is_empty() && body.bytes().all(|b| b.is_ascii_digit())
}

fn push_normalized_clock(out: &mut String, token: &str, negate_unsigned: bool) {
  let (sign, body) = match token.strip_prefix('-') {
    Some(rest) => ("-", rest),
    None => match token.strip_prefix('+') {
      Some(rest) => ("+", rest),
      None => (if negate_unsigned { "-" } else { "" }, token),
    },
  };
  out.push_str(sign);
  if let Some((first, rest)) = body.split_once(':')
    && !rest.contains(':')
    && rest.contains('.')
    && !first.contains('.')
  {
    // Two-part clock with fractional seconds (`MM:SS.fff`) maps to `00:MM:SS.fff`.
    out.push_str("00:");
  }
  out.push_str(body);
}

pub(crate) fn parse_interval_text(raw: &str) -> Result<SqlInterval> {
  let text = raw.trim_ascii().trim_start_matches('@').trim_ascii();
  if text.is_empty() {
    return Err(Error::InvalidArgument("invalid interval literal"));
  }
  let parsed = if text.starts_with(['P', 'p']) {
    pg_temporal_wire::parse_interval(text)
  } else {
    let mut normalized = String::with_capacity(text.len() + 8);
    let mut tokens = text.split_ascii_whitespace().peekable();
    while let Some(raw_tok) = tokens.next() {
      let token = raw_tok.trim_end_matches(',');
      if token.is_empty() {
        return Err(Error::InvalidArgument("invalid interval literal"));
      }
      if !normalized.is_empty() {
        normalized.push(' ');
      }
      if is_signed_int_token(token) && tokens.peek().is_some_and(|next| next.contains(':')) {
        let clock_tok = tokens
          .next()
          .ok_or(Error::InvalidArgument("invalid interval literal"))?
          .trim_end_matches(',');
        normalized.push_str(token);
        normalized.push_str(" days ");
        push_normalized_clock(&mut normalized, clock_tok, token.starts_with('-'));
        continue;
      }
      if token.contains(':') {
        push_normalized_clock(&mut normalized, token, false);
      } else {
        normalized.push_str(token);
      }
    }
    pg_temporal_wire::parse_interval(&normalized)
  };
  match parsed {
    Ok(pg) => Ok(SqlInterval {
      month: pg.month,
      day: pg.day,
      micro: pg.micro,
    }),
    Err(pg_temporal_wire::Error::OutOfRange) => Err(Error::NumericOutOfRange("interval")),
    Err(
      pg_temporal_wire::Error::InvalidInterval
      | pg_temporal_wire::Error::InvalidDate
      | pg_temporal_wire::Error::InvalidTime
      | pg_temporal_wire::Error::InvalidTimeTz
      | pg_temporal_wire::Error::InvalidTimestamp
      | pg_temporal_wire::Error::InvalidTimestampTz
      | pg_temporal_wire::Error::InvalidTimeZoneOffset
      | pg_temporal_wire::Error::InvalidBinaryLength { .. },
    ) => {
      if text.contains(':') {
        Err(Error::InvalidArgument("invalid interval time"))
      } else {
        Err(Error::InvalidArgument("invalid interval literal"))
      }
    }
  }
}

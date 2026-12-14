//! SQL literals of prepared parameters and typed binary result values.
//!
//! The text protocol carries every value as a length-encoded string, so a
//! prepared result set rebuilds the numeric and temporal domains from their
//! textual form before encoding the binary row. Parameter substitution goes the
//! other way and renders a binary value as the SQL literal it replaces.

use core::str::from_utf8;

use anydb_base::SqlType;
use anydb_mariadb_proto::{
  BinaryDate, BinaryDateTime, BinaryTime, BinaryValue, COLUMN_FLAG_UNSIGNED, ColumnDefinition41,
  MYSQL_TYPE_DATE, MYSQL_TYPE_DATETIME, MYSQL_TYPE_DOUBLE, MYSQL_TYPE_FLOAT, MYSQL_TYPE_INT24,
  MYSQL_TYPE_LONG, MYSQL_TYPE_LONGLONG, MYSQL_TYPE_NEWDECIMAL, MYSQL_TYPE_SHORT, MYSQL_TYPE_TIME,
  MYSQL_TYPE_TIMESTAMP, MYSQL_TYPE_TINY, MYSQL_TYPE_VAR_STRING, MYSQL_TYPE_YEAR,
};

use crate::{
  engine::SqlErr,
  error::{Error, Result},
};

/// Renders one binary parameter as the SQL literal it substitutes.
///
/// Numeric parameters stay unquoted so a bound primary key, `WHERE` comparison
/// or `LIMIT` keeps its numeric type; strings, bytes and temporal values are
/// quoted, and `NULL` renders as the SQL keyword.
pub(super) fn param_literal(value: &BinaryValue<'_>) -> Result<Vec<u8>> {
  match value {
    BinaryValue::Null => Ok(b"NULL".to_vec()),
    BinaryValue::Int(int) => Ok(int.to_string().into_bytes()),
    BinaryValue::Uint(int) => Ok(int.to_string().into_bytes()),
    BinaryValue::Float(float) => Ok(finite_literal(f64::from(*float))?.into_bytes()),
    BinaryValue::Double(float) => Ok(finite_literal(*float)?.into_bytes()),
    BinaryValue::Raw(raw) => Ok(quoted_literal(raw)),
    BinaryValue::Date(date) => {
      Ok(format!("'{:04}-{:02}-{:02}'", date.year, date.month, date.day).into_bytes())
    }
    BinaryValue::DateTime(temporal) => {
      let mut out = format!(
        "'{:04}-{:02}-{:02} {:02}:{:02}:{:02}",
        temporal.year,
        temporal.month,
        temporal.day,
        temporal.hour,
        temporal.minute,
        temporal.second
      );
      append_micro(&mut out, temporal.micro);
      out.push('\'');
      Ok(out.into_bytes())
    }
    BinaryValue::Time(time) => {
      let hour_cnt = u64::from(time.day)
        .saturating_mul(24)
        .saturating_add(u64::from(time.hour));
      let sign = if time.negative { "-" } else { "" };
      let mut out = format!("'{sign}{hour_cnt:02}:{:02}:{:02}", time.minute, time.second);
      append_micro(&mut out, time.micro);
      out.push('\'');
      Ok(out.into_bytes())
    }
  }
}

/// Renders one finite floating-point value as an unquoted SQL literal.
fn finite_literal(value: f64) -> Result<String> {
  if value.is_finite() {
    Ok(value.to_string())
  } else {
    Err(Error::from(SqlErr::new(
      1210,
      "HY000",
      "Incorrect arguments to mysqld_stmt_execute",
    )))
  }
}

/// Appends an optional six-digit fractional part.
fn append_micro(out: &mut String, micro: u32) {
  if micro != 0 {
    out.push_str(&format!(".{micro:06}"));
  }
}

/// Quotes one string or byte parameter with MariaDB escape rules.
fn quoted_literal(raw: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(raw.len().saturating_add(2));
  out.push(b'\'');
  for &byte in raw {
    match byte {
      0 => out.extend_from_slice(b"\\0"),
      b'\n' => out.extend_from_slice(b"\\n"),
      b'\r' => out.extend_from_slice(b"\\r"),
      b'\\' => out.extend_from_slice(b"\\\\"),
      b'\'' => out.extend_from_slice(b"\\'"),
      _ => out.push(byte),
    }
  }
  out.push(b'\'');
  out
}

/// Maps one engine-neutral SQL type onto its MariaDB wire type code.
pub(super) fn mysql_type(ty: SqlType) -> u8 {
  match ty {
    SqlType::Bool | SqlType::Uint1 => MYSQL_TYPE_TINY,
    SqlType::Int2 | SqlType::Uint2 => MYSQL_TYPE_SHORT,
    SqlType::Int4 | SqlType::Uint4 | SqlType::Oid | SqlType::Xid | SqlType::Cid => MYSQL_TYPE_LONG,
    SqlType::Int8 | SqlType::Uint8 => MYSQL_TYPE_LONGLONG,
    SqlType::Float4 => MYSQL_TYPE_FLOAT,
    SqlType::Float8 => MYSQL_TYPE_DOUBLE,
    SqlType::Numeric => MYSQL_TYPE_NEWDECIMAL,
    SqlType::Date => MYSQL_TYPE_DATE,
    SqlType::Time | SqlType::TimeTz => MYSQL_TYPE_TIME,
    SqlType::Timestamp | SqlType::TimestampTz => MYSQL_TYPE_DATETIME,
    _ => MYSQL_TYPE_VAR_STRING,
  }
}

/// Flag bits of one engine-neutral SQL type.
pub(super) fn mysql_flag(ty: SqlType) -> u16 {
  match ty {
    SqlType::Bool | SqlType::Uint1 | SqlType::Uint2 | SqlType::Uint4 | SqlType::Uint8 => {
      COLUMN_FLAG_UNSIGNED
    }
    _ => 0,
  }
}

/// Rebuilds one typed binary value from the textual form of a result cell.
pub(super) fn binary_value<'a>(
  column: &ColumnDefinition41<'_>,
  raw: Option<&'a [u8]>,
) -> Result<BinaryValue<'a>> {
  let Some(raw) = raw else {
    return Ok(BinaryValue::Null);
  };
  let unsigned = column.is_unsigned();
  match column.column_type {
    MYSQL_TYPE_TINY | MYSQL_TYPE_SHORT | MYSQL_TYPE_LONG | MYSQL_TYPE_INT24
    | MYSQL_TYPE_LONGLONG | MYSQL_TYPE_YEAR => int_value(raw, unsigned),
    MYSQL_TYPE_FLOAT => Ok(BinaryValue::Float(parse_f32(raw)?)),
    MYSQL_TYPE_DOUBLE => Ok(BinaryValue::Double(parse_f64(raw)?)),
    MYSQL_TYPE_DATE => Ok(BinaryValue::Date(parse_date(raw)?)),
    MYSQL_TYPE_DATETIME | MYSQL_TYPE_TIMESTAMP => Ok(BinaryValue::DateTime(parse_datetime(raw)?)),
    MYSQL_TYPE_TIME => Ok(BinaryValue::Time(parse_time(raw)?)),
    _ => Ok(BinaryValue::Raw(raw)),
  }
}

/// Parses one integer or boolean cell.
fn int_value(raw: &[u8], unsigned: bool) -> Result<BinaryValue<'static>> {
  let text = from_utf8(raw).map_err(|_| bad_value())?;
  match text {
    "t" | "true" => return Ok(BinaryValue::Int(1)),
    "f" | "false" => return Ok(BinaryValue::Int(0)),
    _ => {}
  }
  if unsigned {
    text
      .parse::<u64>()
      .map(BinaryValue::Uint)
      .map_err(|_| bad_value())
  } else {
    text
      .parse::<i64>()
      .map(BinaryValue::Int)
      .map_err(|_| bad_value())
  }
}

/// Parses one single precision cell.
fn parse_f32(raw: &[u8]) -> Result<f32> {
  from_utf8(raw)
    .map_err(|_| bad_value())?
    .parse::<f32>()
    .map_err(|_| bad_value())
}

/// Parses one double precision cell.
fn parse_f64(raw: &[u8]) -> Result<f64> {
  from_utf8(raw)
    .map_err(|_| bad_value())?
    .parse::<f64>()
    .map_err(|_| bad_value())
}

/// Parses one `YYYY-MM-DD` cell.
fn parse_date(raw: &[u8]) -> Result<BinaryDate> {
  let text = from_utf8(raw).map_err(|_| bad_value())?;
  let (year, month, day) = parse_date_tuple(text)?;
  Ok(BinaryDate { year, month, day })
}

/// Parses one `YYYY-MM-DD HH:MM:SS[.ffffff]` cell.
fn parse_datetime(raw: &[u8]) -> Result<BinaryDateTime> {
  let text = from_utf8(raw).map_err(|_| bad_value())?;
  let (date, clock) = text.split_once(' ').unwrap_or((text, ""));
  let (year, month, day) = parse_date_tuple(date)?;
  let (hour, minute, second, micro) = parse_clock(clock)?;
  Ok(BinaryDateTime {
    year,
    month,
    day,
    hour: u8::try_from(hour).map_err(|_| bad_value())?,
    minute,
    second,
    micro,
  })
}

/// Parses one `[-]HH:MM:SS[.ffffff]` cell into a signed day interval.
fn parse_time(raw: &[u8]) -> Result<BinaryTime> {
  let text = from_utf8(raw).map_err(|_| bad_value())?;
  let (negative, body) = text
    .strip_prefix('-')
    .map_or((false, text), |body| (true, body));
  let (hour, minute, second, micro) = parse_clock(body)?;
  Ok(BinaryTime {
    negative,
    day: hour / 24,
    hour: (hour % 24) as u8,
    minute,
    second,
    micro,
  })
}

/// Splits one `YYYY-MM-DD` string into its numeric parts.
fn parse_date_tuple(text: &str) -> Result<(u16, u8, u8)> {
  let mut part = text.split('-');
  let year = parse_u16(part.next())?;
  let month = parse_u8(part.next())?;
  let day = parse_u8(part.next())?;
  if part.next().is_some() {
    return Err(bad_value());
  }
  Ok((year, month, day))
}

/// Parses one `HH:MM:SS[.ffffff]` clock, returning its microsecond fraction.
fn parse_clock(text: &str) -> Result<(u32, u8, u8, u32)> {
  let (clock, frac) = text.split_once('.').unwrap_or((text, ""));
  let mut part = clock.split(':');
  let hour = part
    .next()
    .ok_or_else(bad_value)?
    .parse::<u32>()
    .map_err(|_| bad_value())?;
  let minute = parse_u8(part.next())?;
  let second = parse_u8(part.next())?;
  if part.next().is_some() {
    return Err(bad_value());
  }
  Ok((hour, minute, second, parse_micro(frac)?))
}

/// Parses a fractional second with up to six digits into microseconds.
fn parse_micro(text: &str) -> Result<u32> {
  if text.is_empty() {
    return Ok(0);
  }
  if text.len() > 6 || !text.bytes().all(|byte| byte.is_ascii_digit()) {
    return Err(bad_value());
  }
  let mut micro = text.parse::<u32>().map_err(|_| bad_value())?;
  for _ in text.len()..6 {
    micro = micro.saturating_mul(10);
  }
  Ok(micro)
}

/// Parses one unsigned two-digit date component.
fn parse_u8(value: Option<&str>) -> Result<u8> {
  value
    .ok_or_else(bad_value)?
    .parse::<u8>()
    .map_err(|_| bad_value())
}

/// Parses one unsigned four-digit year.
fn parse_u16(value: Option<&str>) -> Result<u16> {
  value
    .ok_or_else(bad_value)?
    .parse::<u16>()
    .map_err(|_| bad_value())
}

/// Failure of one textual cell that cannot be rebuilt into its binary form.
fn bad_value() -> Error {
  Error::Protocol("invalid binary result value")
}

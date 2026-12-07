//! Binary protocol values shared by parameters and result set rows.

use crate::{
  buf::{Reader, read_lenenc_value, write_lenenc_str, write_u16_le, write_u32_le, write_u64_le},
  error::{Error, Result},
  type_code::{
    MYSQL_TYPE_DATE, MYSQL_TYPE_DATETIME, MYSQL_TYPE_DOUBLE, MYSQL_TYPE_FLOAT, MYSQL_TYPE_INT24,
    MYSQL_TYPE_LONG, MYSQL_TYPE_LONGLONG, MYSQL_TYPE_NULL, MYSQL_TYPE_SHORT, MYSQL_TYPE_TIME,
    MYSQL_TYPE_TIMESTAMP, MYSQL_TYPE_TINY, MYSQL_TYPE_VAR_STRING, MYSQL_TYPE_YEAR, is_string_type,
  },
};

/// Calendar date carried by the binary protocol.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct BinaryDate {
  /// Year.
  pub year: u16,
  /// Month, 1 through 12.
  pub month: u8,
  /// Day of month.
  pub day: u8,
}

/// Time of day or signed day interval carried by the binary protocol.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct BinaryTime {
  /// Whether the interval is negative.
  pub negative: bool,
  /// Whole days.
  pub day: u32,
  /// Hours within the day.
  pub hour: u8,
  /// Minutes.
  pub minute: u8,
  /// Seconds.
  pub second: u8,
  /// Microseconds.
  pub micro: u32,
}

/// Date and time carried by the binary protocol.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct BinaryDateTime {
  /// Year.
  pub year: u16,
  /// Month.
  pub month: u8,
  /// Day of month.
  pub day: u8,
  /// Hours.
  pub hour: u8,
  /// Minutes.
  pub minute: u8,
  /// Seconds.
  pub second: u8,
  /// Microseconds.
  pub micro: u32,
}

/// One binary protocol value.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum BinaryValue<'a> {
  /// SQL NULL, carried by the NULL bitmap.
  Null,
  /// Signed integer.
  Int(i64),
  /// Unsigned integer.
  Uint(u64),
  /// Single precision float.
  Float(f32),
  /// Double precision float.
  Double(f64),
  /// Length-encoded byte string.
  Raw(&'a [u8]),
  /// Calendar date.
  Date(BinaryDate),
  /// Date and time.
  DateTime(BinaryDateTime),
  /// Time of day or day interval.
  Time(BinaryTime),
}

impl<'a> BinaryValue<'a> {
  /// Decodes one value of `type_code`.
  ///
  /// # Errors
  ///
  /// Returns [`Error::UnsupportedType`] for a type without a binary codec and
  /// [`Error::Eof`] for a truncated body.
  pub(crate) fn decode(type_code: u8, unsigned: bool, r: &mut Reader<'a>) -> Result<Self> {
    match type_code {
      MYSQL_TYPE_NULL => Ok(Self::Null),
      MYSQL_TYPE_TINY => {
        if unsigned {
          Ok(Self::Uint(u64::from(r.u8()?)))
        } else {
          Ok(Self::Int(i64::from(r.u8()? as i8)))
        }
      }
      MYSQL_TYPE_SHORT => {
        if unsigned {
          Ok(Self::Uint(u64::from(r.u16_le()?)))
        } else {
          Ok(Self::Int(i64::from(r.u16_le()? as i16)))
        }
      }
      // MYSQL_TYPE_INT24 is transmitted in four bytes, exactly like
      // MYSQL_TYPE_LONG.
      MYSQL_TYPE_LONG | MYSQL_TYPE_INT24 => {
        if unsigned {
          Ok(Self::Uint(u64::from(r.u32_le()?)))
        } else {
          Ok(Self::Int(i64::from(r.u32_le()? as i32)))
        }
      }
      MYSQL_TYPE_LONGLONG => {
        if unsigned {
          Ok(Self::Uint(r.u64_le()?))
        } else {
          Ok(Self::Int(r.u64_le()? as i64))
        }
      }
      MYSQL_TYPE_YEAR => Ok(Self::Uint(u64::from(r.u16_le()?))),
      MYSQL_TYPE_FLOAT => Ok(Self::Float(f32::from_le_bytes(r.array()?))),
      MYSQL_TYPE_DOUBLE => Ok(Self::Double(f64::from_le_bytes(r.array()?))),
      MYSQL_TYPE_DATE => Ok(Self::Date(read_date(r)?)),
      MYSQL_TYPE_DATETIME | MYSQL_TYPE_TIMESTAMP => Ok(Self::DateTime(read_datetime(r)?)),
      MYSQL_TYPE_TIME => Ok(Self::Time(read_time(r)?)),
      code if is_string_type(code) => Ok(Self::Raw(read_lenenc_value(r)?)),
      code => Err(Error::UnsupportedType(code)),
    }
  }

  /// Encodes this value using the wire representation of `type_code`.
  ///
  /// # Errors
  ///
  /// Returns [`Error::BadValue`] when the enum variant does not match the
  /// declared column type.
  pub fn encode(&self, type_code: u8, _unsigned: bool, out: &mut Vec<u8>) -> Result<()> {
    match type_code {
      MYSQL_TYPE_NULL => {
        if matches!(self, Self::Null) {
          Ok(())
        } else {
          Err(Error::BadValue("non-NULL value for a NULL column"))
        }
      }
      MYSQL_TYPE_TINY => encode_int(*self, 1, out),
      MYSQL_TYPE_SHORT | MYSQL_TYPE_YEAR => encode_int(*self, 2, out),
      MYSQL_TYPE_LONG | MYSQL_TYPE_INT24 => encode_int(*self, 4, out),
      MYSQL_TYPE_LONGLONG => encode_int(*self, 8, out),
      MYSQL_TYPE_FLOAT => match self {
        Self::Float(value) => {
          out.extend_from_slice(&value.to_le_bytes());
          Ok(())
        }
        Self::Double(value) => {
          out.extend_from_slice(&(*value as f32).to_le_bytes());
          Ok(())
        }
        _ => Err(Error::BadValue("value is not a float")),
      },
      MYSQL_TYPE_DOUBLE => match self {
        Self::Double(value) => {
          out.extend_from_slice(&value.to_le_bytes());
          Ok(())
        }
        Self::Float(value) => {
          out.extend_from_slice(&f64::from(*value).to_le_bytes());
          Ok(())
        }
        _ => Err(Error::BadValue("value is not a double")),
      },
      MYSQL_TYPE_DATE => match self {
        Self::Date(date) => {
          write_date(*date, out);
          Ok(())
        }
        _ => Err(Error::BadValue("value is not a date")),
      },
      MYSQL_TYPE_DATETIME | MYSQL_TYPE_TIMESTAMP => match self {
        Self::DateTime(value) => {
          write_datetime(*value, out);
          Ok(())
        }
        _ => Err(Error::BadValue("value is not a datetime")),
      },
      MYSQL_TYPE_TIME => match self {
        Self::Time(value) => {
          write_time(*value, out);
          Ok(())
        }
        _ => Err(Error::BadValue("value is not a time")),
      },
      code if is_string_type(code) => match self {
        Self::Raw(bytes) => {
          write_lenenc_str(out, bytes);
          Ok(())
        }
        _ => Err(Error::BadValue("value is not a byte string")),
      },
      code => Err(Error::UnsupportedType(code)),
    }
  }
}

fn encode_int(value: BinaryValue<'_>, width: usize, out: &mut Vec<u8>) -> Result<()> {
  let raw = match value {
    BinaryValue::Int(number) => number as u64,
    BinaryValue::Uint(number) => number,
    _ => return Err(Error::BadValue("value is not an integer")),
  };
  match width {
    1 => out.push(raw as u8),
    2 => write_u16_le(out, raw as u16),
    4 => write_u32_le(out, raw as u32),
    _ => write_u64_le(out, raw),
  }
  Ok(())
}

fn read_date(r: &mut Reader<'_>) -> Result<BinaryDate> {
  match r.u8()? {
    0 => Ok(BinaryDate::default()),
    4 => Ok(BinaryDate {
      year: r.u16_le()?,
      month: r.u8()?,
      day: r.u8()?,
    }),
    _ => Err(Error::BadValue("binary date length")),
  }
}

fn read_datetime(r: &mut Reader<'_>) -> Result<BinaryDateTime> {
  let len = r.u8()?;
  if !matches!(len, 0 | 4 | 7 | 11) {
    return Err(Error::BadValue("binary datetime length"));
  }
  let mut value = BinaryDateTime::default();
  if len >= 4 {
    value.year = r.u16_le()?;
    value.month = r.u8()?;
    value.day = r.u8()?;
  }
  if len >= 7 {
    value.hour = r.u8()?;
    value.minute = r.u8()?;
    value.second = r.u8()?;
  }
  if len == 11 {
    value.micro = r.u32_le()?;
  }
  Ok(value)
}

fn read_time(r: &mut Reader<'_>) -> Result<BinaryTime> {
  let len = r.u8()?;
  if !matches!(len, 0 | 8 | 12) {
    return Err(Error::BadValue("binary time length"));
  }
  let mut value = BinaryTime::default();
  if len >= 8 {
    value.negative = r.u8()? != 0;
    value.day = r.u32_le()?;
    value.hour = r.u8()?;
    value.minute = r.u8()?;
    value.second = r.u8()?;
  }
  if len == 12 {
    value.micro = r.u32_le()?;
  }
  Ok(value)
}

fn write_date(value: BinaryDate, out: &mut Vec<u8>) {
  if value.year == 0 && value.month == 0 && value.day == 0 {
    out.push(0);
    return;
  }
  out.push(4);
  write_u16_le(out, value.year);
  out.push(value.month);
  out.push(value.day);
}

fn write_datetime(value: BinaryDateTime, out: &mut Vec<u8>) {
  let micro = value.micro;
  let clock = value.hour | value.minute | value.second;
  let date = u32::from(value.year) | u32::from(value.month) | u32::from(value.day);
  if date == 0 && clock == 0 && micro == 0 {
    out.push(0);
    return;
  }
  if micro != 0 {
    out.push(11);
  } else if clock != 0 {
    out.push(7);
  } else {
    out.push(4);
  }
  write_u16_le(out, value.year);
  out.push(value.month);
  out.push(value.day);
  if clock != 0 || micro != 0 {
    out.push(value.hour);
    out.push(value.minute);
    out.push(value.second);
  }
  if micro != 0 {
    write_u32_le(out, micro);
  }
}

fn write_time(value: BinaryTime, out: &mut Vec<u8>) {
  let clock = value.hour | value.minute | value.second;
  if !value.negative && value.day == 0 && clock == 0 && value.micro == 0 {
    out.push(0);
    return;
  }
  if value.micro != 0 {
    out.push(12);
  } else {
    out.push(8);
  }
  out.push(u8::from(value.negative));
  write_u32_le(out, value.day);
  out.push(value.hour);
  out.push(value.minute);
  out.push(value.second);
  if value.micro != 0 {
    write_u32_le(out, value.micro);
  }
}

/// Type code a prepared statement parameter is sent with.
#[must_use]
pub(crate) fn param_type(value: &BinaryValue<'_>) -> u8 {
  match value {
    BinaryValue::Null => MYSQL_TYPE_NULL,
    BinaryValue::Int(_) => MYSQL_TYPE_LONGLONG,
    BinaryValue::Uint(_) => MYSQL_TYPE_LONGLONG,
    BinaryValue::Float(_) => MYSQL_TYPE_FLOAT,
    BinaryValue::Double(_) => MYSQL_TYPE_DOUBLE,
    BinaryValue::Raw(_) => MYSQL_TYPE_VAR_STRING,
    BinaryValue::Date(_) => MYSQL_TYPE_DATE,
    BinaryValue::DateTime(_) => MYSQL_TYPE_DATETIME,
    BinaryValue::Time(_) => MYSQL_TYPE_TIME,
  }
}

/// Whether a parameter type code declares an unsigned value.
#[must_use]
pub(crate) fn param_unsigned(value: &BinaryValue<'_>) -> bool {
  matches!(value, BinaryValue::Uint(_))
}

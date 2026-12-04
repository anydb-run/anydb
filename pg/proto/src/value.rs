//! Text and binary codecs for [`Datum`], including extension integers.
//!
//! Integer text is written with [`itoa`], float text with [`zmij`], and every
//! scalar writes straight into the caller's buffer. One-dimensional array
//! helpers cover both the text and binary PostgreSQL formats.

use core::{
  fmt::{self, Write as _},
  iter::repeat_n,
  num::ParseIntError,
  result::Result as StdResult,
  str::{self, FromStr},
};
use std::net::IpAddr;

use anydb_base::{
  Datum, JsonbDoc, JsonbRef, MAX_SMALL_SCALE, OwnedDatum, PG_EPOCH_UNIX_DAY, PgArray,
  PgArrayBuilder, PgArrayRef, PgInterval, PgNumeric, SqlType, write_date, write_time,
  write_time_tz,
};
use anydb_int::{ExtInt, Int8, Int128, Uint8, Uint16, Uint32, Uint64, Uint128};
use ipnet::IpNet;
use itoa::Buffer as ItoaBuffer;
use jiff::{
  Error as JiffError, Timestamp,
  fmt::{Write as JiffWrite, strtime::BrokenDownTime},
  tz::TimeZone,
};
use smallvec::SmallVec;
use uuid::Uuid;
use zmij::Buffer as ZmijBuffer;

use crate::{
  buf::{Reader, nullable_len},
  error::{ProtoError, Result},
  limit::MAX_ARRAY_LEN,
  oid::FormatCode,
};

/// Microseconds between the Unix epoch and the PostgreSQL epoch (2000-01-01).
pub const PG_EPOCH_UNIX_MICRO: i64 = 946_684_800_000_000;

/// PostgreSQL `numeric` positive sign.
const NUMERIC_POS: u16 = 0x0000;
/// PostgreSQL `numeric` negative sign.
const NUMERIC_NEG: u16 = 0x4000;
/// PostgreSQL `numeric` NaN marker.
const NUMERIC_NAN: u16 = 0xC0_00;
/// PostgreSQL `numeric` positive infinity marker.
const NUMERIC_PINF: u16 = 0xD0_00;
/// PostgreSQL `numeric` negative infinity marker.
const NUMERIC_NINF: u16 = 0xF0_00;
/// PostgreSQL's base for `numeric` digits.
const NUMERIC_BASE: u16 = 10_000;
/// Largest `numeric` display scale PostgreSQL accepts.
const NUMERIC_MAX_SCALE: usize = 16_383;
/// Upper bound on decimal digits expanded while coding one `numeric`.
const NUMERIC_MAX_DIGIT: usize = 131_072;
/// IPv4 family code used by the PostgreSQL `inet` binary format.
const PGSQL_AF_INET: u8 = 2;
/// IPv6 family code used by the PostgreSQL `inet` binary format.
const PGSQL_AF_INET6: u8 = 3;

/// Adapts a byte buffer to `core::fmt::Write` so values format without a heap
/// intermediate.
struct VecWriter<'a>(&'a mut Vec<u8>);

impl fmt::Write for VecWriter<'_> {
  fn write_str(&mut self, text: &str) -> fmt::Result {
    self.0.extend_from_slice(text.as_bytes());
    Ok(())
  }
}

impl JiffWrite for VecWriter<'_> {
  fn write_str(&mut self, text: &str) -> StdResult<(), JiffError> {
    self.0.extend_from_slice(text.as_bytes());
    Ok(())
  }
}

/// Writes a scalar in PostgreSQL text format.
pub fn encode_datum_text(datum: Datum<'_>, out: &mut Vec<u8>) -> Result<()> {
  match datum {
    Datum::Null => return Err(ProtoError::BadValue("null datum")),
    Datum::Bool(value) => out.push(if value { b't' } else { b'f' }),
    Datum::Int1(value) => push_int(out, value),
    Datum::Uint1(value) => push_int(out, value),
    Datum::Int2(value) => push_int(out, value),
    Datum::Uint2(value) => push_int(out, value),
    Datum::Int4(value) => push_int(out, value),
    Datum::Uint4(value) => push_int(out, value),
    Datum::Int8(value) => push_int(out, value),
    Datum::Uint8(value) => push_int(out, value),
    Datum::Int128(value) => push_int(out, value),
    Datum::Uint128(value) => push_int(out, value),
    Datum::Float4(value) => write_f32(out, value),
    Datum::Float8(value) => write_f64(out, value),
    Datum::Text(value) => out.extend_from_slice(value.as_bytes()),
    Datum::Bytea(value) => write_bytea(out, value),
    Datum::Uuid(value) => write_uuid(out, value.as_bytes()),
    Datum::Timestamp(value) => write_timestamp(out, value)?,
    Datum::Date(epoch_day) => {
      write_date(&mut VecWriter(out), epoch_day).map_err(|_| ProtoError::BadValue("date"))?
    }
    Datum::Time(micro) => {
      write_time(&mut VecWriter(out), micro).map_err(|_| ProtoError::BadValue("time"))?
    }
    Datum::TimeTz(micro, offset) => write_time_tz(&mut VecWriter(out), micro, offset)
      .map_err(|_| ProtoError::BadValue("timetz"))?,
    Datum::Interval(value) => {
      write!(VecWriter(out), "{value}").map_err(|_| ProtoError::BadValue("interval"))?;
    }
    Datum::Vector(value) => write_vector(out, value),
    Datum::Oid(value) => push_int(out, value),
    Datum::Jsonb(raw) => {
      if let Some(jb) = JsonbRef::from_bytes(raw) {
        jb.write_json(out);
      } else {
        out.extend_from_slice(raw);
      }
    }
    Datum::Inet(value) => write_inet(out, &value)?,
    Datum::Numeric(value) => write_numeric_text(out, value)?,
    Datum::Array(arr) => arr.write_pg_text(out),
  }
  Ok(())
}

/// Writes a scalar in PostgreSQL binary format.
pub fn encode_datum_binary(datum: Datum<'_>, out: &mut Vec<u8>) -> Result<()> {
  match datum {
    Datum::Null => return Err(ProtoError::BadValue("null datum")),
    Datum::Bool(value) => out.push(u8::from(value)),
    Datum::Int1(value) => out.push(value as u8),
    Datum::Uint1(value) => out.push(value),
    Datum::Int2(value) => out.extend_from_slice(&value.to_be_bytes()),
    Datum::Uint2(value) => out.extend_from_slice(&value.to_be_bytes()),
    Datum::Int4(value) => out.extend_from_slice(&value.to_be_bytes()),
    Datum::Uint4(value) => out.extend_from_slice(&value.to_be_bytes()),
    Datum::Int8(value) => out.extend_from_slice(&value.to_be_bytes()),
    Datum::Uint8(value) => out.extend_from_slice(&value.to_be_bytes()),
    Datum::Int128(value) => out.extend_from_slice(&value.to_be_bytes()),
    Datum::Uint128(value) => out.extend_from_slice(&value.to_be_bytes()),
    Datum::Float4(value) => out.extend_from_slice(&value.to_bits().to_be_bytes()),
    Datum::Float8(value) => out.extend_from_slice(&value.to_bits().to_be_bytes()),
    Datum::Text(value) => out.extend_from_slice(value.as_bytes()),
    Datum::Bytea(value) => out.extend_from_slice(value),
    Datum::Uuid(value) => out.extend_from_slice(value.as_bytes()),
    Datum::Timestamp(value) => {
      let micro = value
        .as_microsecond()
        .checked_sub(PG_EPOCH_UNIX_MICRO)
        .ok_or(ProtoError::BadValue("timestamp"))?;
      out.extend_from_slice(&micro.to_be_bytes());
    }
    Datum::Date(epoch_day) => {
      let pg_day = epoch_day
        .checked_sub(PG_EPOCH_UNIX_DAY)
        .ok_or(ProtoError::BadValue("date"))?;
      out.extend_from_slice(&pg_day.to_be_bytes());
    }
    Datum::Time(micro) => out.extend_from_slice(&micro.to_be_bytes()),
    Datum::TimeTz(micro, offset) => {
      out.extend_from_slice(&micro.to_be_bytes());
      // PostgreSQL's `timetz` zone is seconds west of UTC.
      let zone = offset.checked_neg().ok_or(ProtoError::BadValue("timetz"))?;
      out.extend_from_slice(&zone.to_be_bytes());
    }
    Datum::Interval(value) => {
      out.extend_from_slice(&value.micro.to_be_bytes());
      out.extend_from_slice(&value.day.to_be_bytes());
      out.extend_from_slice(&value.month.to_be_bytes());
    }
    Datum::Vector(value) => {
      let dim = u16::try_from(value.len()).map_err(|_| ProtoError::BadValue("vector"))?;
      out.extend_from_slice(&dim.to_be_bytes());
      out.extend_from_slice(&0_u16.to_be_bytes());
      for item in value {
        out.extend_from_slice(&item.to_bits().to_be_bytes());
      }
    }
    Datum::Oid(value) => out.extend_from_slice(&value.to_be_bytes()),
    Datum::Jsonb(raw) => {
      // The binary `jsonb` format starts with a version byte.
      out.push(1);
      if let Some(jb) = JsonbRef::from_bytes(raw) {
        jb.write_json(out);
      } else {
        out.extend_from_slice(raw);
      }
    }
    Datum::Inet(value) => write_inet_binary(out, &value, false),
    Datum::Numeric(value) => write_numeric_binary(out, value)?,
    Datum::Array(arr) => write_pg_array_binary(arr, out)?,
  }
  Ok(())
}

/// Writes a `vector` value in pgvector's text form: `[x,y,z]`.
fn write_vector(out: &mut Vec<u8>, value: &[f32]) {
  let mut buf = ZmijBuffer::new();
  out.push(b'[');
  for (index, item) in value.iter().enumerate() {
    if index != 0 {
      out.push(b',');
    }
    out.extend_from_slice(buf.format(*item).as_bytes());
  }
  out.push(b']');
}

/// Writes a scalar in the requested wire format.
#[inline]
pub fn encode_datum(datum: Datum<'_>, format: FormatCode, out: &mut Vec<u8>) -> Result<()> {
  match format {
    FormatCode::Text => encode_datum_text(datum, out),
    FormatCode::Binary => encode_datum_binary(datum, out),
  }
}

/// Writes a scalar in the requested wire format, using the column type where
/// `Datum` alone cannot distinguish it.
///
/// Two cases need the column type: `inet` versus `cidr` both arrive as
/// [`Datum::Inet`], but their text prefix and binary `is_cidr` flag differ; and
/// `timestamptz` shares [`Datum::Timestamp`], but its text form appends the
/// `+00` UTC offset.
pub fn encode_datum_typed(
  sql_type: SqlType,
  datum: Datum<'_>,
  format: FormatCode,
  out: &mut Vec<u8>,
) -> Result<()> {
  if let Some(actual) = datum.sql_type()
    && !datum_matches(sql_type, actual)
  {
    return Err(ProtoError::BadValue("datum type"));
  }
  if let Datum::Timestamp(value) = datum
    && sql_type == SqlType::TimestampTz
    && format == FormatCode::Text
  {
    // PostgreSQL renders every `timestamptz` with a numeric UTC offset; the
    // session TimeZone is UTC, so the suffix is always `+00`.
    write_timestamp(out, value)?;
    out.extend_from_slice(b"+00");
    return Ok(());
  }
  if let Datum::Inet(net) = datum {
    return match (sql_type, format) {
      (SqlType::Cidr, FormatCode::Text) => write_cidr(out, &net),
      (SqlType::Cidr, FormatCode::Binary) => {
        write_inet_binary(out, &net, true);
        Ok(())
      }
      (SqlType::Inet, FormatCode::Text) => write_inet(out, &net),
      _ => encode_datum(datum, format, out),
    };
  }
  encode_datum(datum, format, out)
}

/// Whether a decoded `Datum::sql_type()` value satisfies target schema type `sql_type`.
#[must_use]
pub fn datum_matches(sql_type: SqlType, actual: SqlType) -> bool {
  match sql_type {
    SqlType::Char
    | SqlType::Name
    | SqlType::Varchar
    | SqlType::Bpchar
    | SqlType::Cstring
    | SqlType::Bit
    | SqlType::VarBit
    | SqlType::Json
    | SqlType::Unknown => actual == SqlType::Text,
    SqlType::TimestampTz => actual == SqlType::Timestamp,
    SqlType::Cidr => actual == SqlType::Inet,
    SqlType::Oid => actual == SqlType::Oid || actual == SqlType::Uint4,
    SqlType::Xid | SqlType::Cid => actual == SqlType::Uint4,
    SqlType::PgLsn => actual == SqlType::Uint8,
    SqlType::AnyArray => actual == SqlType::AnyArray,
    // A concrete array type still accepts an array datum, whose element type
    // is carried by the packed value rather than by `Datum::sql_type()`.
    other if other.is_array() => actual == SqlType::AnyArray,
    _ => actual == sql_type,
  }
}

/// Scratch storage for decoding values that cannot borrow the input.
///
/// Text and byte strings borrow directly from the message. A `numeric` value
/// borrows the buffer's internal slot, a hex or octal `bytea` literal uses the
/// internal byte buffer, a `vector` uses the float buffer and a binary
/// `bit`/`varbit` uses the text buffer.
#[derive(Debug, Default)]
pub struct DecodeBuf {
  numeric: Option<PgNumeric>,
  bytea: Vec<u8>,
  vector: Vec<f32>,
  text: String,
}

impl DecodeBuf {
  /// Creates an empty buffer.
  #[inline]
  pub fn new() -> Self {
    Self::default()
  }

  /// Clears every scratch slot before decoding one value.
  #[inline]
  fn reset(&mut self) {
    self.numeric = None;
    self.bytea.clear();
    self.vector.clear();
    self.text.clear();
  }

  /// Decodes one non-NULL value in text format.
  pub fn decode_text<'a>(&'a mut self, sql_type: SqlType, raw: &'a [u8]) -> Result<Datum<'a>> {
    self.reset();
    match sql_type {
      SqlType::Bool => Ok(Datum::Bool(parse_bool(raw_str(raw)?)?)),
      SqlType::Int1 => parse_ext(raw, Int8::parse_text).map(|v| Datum::Int1(v.get())),
      SqlType::Uint1 => parse_ext(raw, Uint8::parse_text).map(|v| Datum::Uint1(v.get())),
      SqlType::Int2 => parse_num::<i16>(raw).map(Datum::Int2),
      SqlType::Uint2 => parse_ext(raw, Uint16::parse_text).map(|v| Datum::Uint2(v.get())),
      SqlType::Int4 => parse_num::<i32>(raw).map(Datum::Int4),
      SqlType::Uint4 => parse_ext(raw, Uint32::parse_text).map(|v| Datum::Uint4(v.get())),
      SqlType::Oid | SqlType::Xid | SqlType::Cid => parse_num::<u32>(raw).map(Datum::Uint4),
      SqlType::Int8 => parse_num::<i64>(raw).map(Datum::Int8),
      SqlType::Uint8 => parse_ext(raw, Uint64::parse_text).map(|v| Datum::Uint8(v.get())),
      SqlType::Int128 => parse_ext(raw, Int128::parse_text).map(|v| Datum::Int128(v.get())),
      SqlType::Uint128 => parse_ext(raw, Uint128::parse_text).map(|v| Datum::Uint128(v.get())),
      SqlType::Float4 => parse_f32(raw_str(raw)?).map(Datum::Float4),
      SqlType::Float8 => parse_f64(raw_str(raw)?).map(Datum::Float8),
      SqlType::Text | SqlType::Char | SqlType::Name | SqlType::Varchar | SqlType::Bpchar => {
        Ok(Datum::Text(raw_str(raw)?))
      }
      SqlType::Bytea => Ok(Datum::Bytea(decode_bytea(raw, &mut self.bytea)?)),
      SqlType::Uuid => Uuid::parse_str(raw_str(raw)?)
        .map(Datum::Uuid)
        .map_err(|_| ProtoError::BadValue("uuid")),
      SqlType::Timestamp => parse_timestamp(raw_str(raw)?).map(Datum::Timestamp),
      SqlType::TimestampTz => parse_timestamp_tz(raw_str(raw)?).map(Datum::Timestamp),
      SqlType::Date => parse_date(raw_str(raw)?).map(Datum::Date),
      SqlType::Time => parse_time_of_day(raw_str(raw)?).map(Datum::Time),
      SqlType::TimeTz => {
        let (micro, offset) = parse_time_tz(raw_str(raw)?)?;
        Ok(Datum::TimeTz(micro, offset))
      }
      SqlType::Interval => parse_interval(raw_str(raw)?).map(Datum::Interval),
      SqlType::Vector => {
        let value_li = parse_vector(raw_str(raw)?, &mut self.vector)?;
        Ok(Datum::Vector(value_li))
      }
      SqlType::Jsonb => Ok(Datum::Jsonb(raw)),
      SqlType::PgLsn => parse_lsn(raw_str(raw)?).map(Datum::Uint8),
      SqlType::Bit | SqlType::VarBit => {
        let bit_text = raw_str(raw)?;
        if !bit_text.bytes().all(|byte| matches!(byte, b'0' | b'1')) {
          return Err(ProtoError::BadValue("varbit"));
        }
        Ok(Datum::Text(bit_text))
      }
      SqlType::Inet | SqlType::Cidr => parse_inet(raw_str(raw)?).map(Datum::Inet),
      SqlType::Numeric => {
        let value = raw_str(raw)?
          .trim_ascii()
          .parse::<PgNumeric>()
          .map_err(|_| ProtoError::BadValue("numeric"))?;
        self.numeric = Some(value);
        match self.numeric.as_ref() {
          Some(value) => Ok(Datum::Numeric(value)),
          None => Err(ProtoError::BadValue("numeric")),
        }
      }
      other if other.is_array() => {
        let elem_ty = other.array_element().unwrap_or(SqlType::Text);
        let arr = decode_pg_array_text(elem_ty, raw)?;
        self.bytea.clear();
        self.bytea.extend_from_slice(arr.as_bytes());
        let array_ref = PgArrayRef::from_bytes(&self.bytea).ok_or(ProtoError::BadValue("array"))?;
        Ok(Datum::Array(array_ref))
      }
      _ => Err(ProtoError::Unsupported(sql_type.name(), "text")),
    }
  }

  /// Decodes one non-NULL value in binary format.
  pub fn decode_binary<'a>(&'a mut self, sql_type: SqlType, raw: &'a [u8]) -> Result<Datum<'a>> {
    self.reset();
    match sql_type {
      SqlType::Bool => match raw {
        [0] => Ok(Datum::Bool(false)),
        [1] => Ok(Datum::Bool(true)),
        _ => Err(ProtoError::BadValue("bool")),
      },
      SqlType::Int1 => Ok(Datum::Int1(fixed::<1>(raw)?[0] as i8)),
      SqlType::Uint1 => Ok(Datum::Uint1(fixed::<1>(raw)?[0])),
      SqlType::Int2 => Ok(Datum::Int2(i16::from_be_bytes(fixed(raw)?))),
      SqlType::Uint2 => Ok(Datum::Uint2(u16::from_be_bytes(fixed(raw)?))),
      SqlType::Int4 => Ok(Datum::Int4(i32::from_be_bytes(fixed(raw)?))),
      SqlType::Uint4 | SqlType::Oid | SqlType::Xid | SqlType::Cid => {
        Ok(Datum::Uint4(u32::from_be_bytes(fixed(raw)?)))
      }
      SqlType::Int8 => Ok(Datum::Int8(i64::from_be_bytes(fixed(raw)?))),
      SqlType::Uint8 => Ok(Datum::Uint8(u64::from_be_bytes(fixed(raw)?))),
      SqlType::Int128 => Ok(Datum::Int128(i128::from_be_bytes(fixed(raw)?))),
      SqlType::Uint128 => Ok(Datum::Uint128(u128::from_be_bytes(fixed(raw)?))),
      SqlType::Float4 => Ok(Datum::Float4(f32::from_bits(u32::from_be_bytes(fixed(
        raw,
      )?)))),
      SqlType::Float8 => Ok(Datum::Float8(f64::from_bits(u64::from_be_bytes(fixed(
        raw,
      )?)))),
      SqlType::Text | SqlType::Char | SqlType::Name | SqlType::Varchar | SqlType::Bpchar => {
        Ok(Datum::Text(raw_str(raw)?))
      }
      SqlType::Bytea => Ok(Datum::Bytea(raw)),
      SqlType::Uuid => Ok(Datum::Uuid(Uuid::from_bytes(fixed(raw)?))),
      SqlType::Timestamp | SqlType::TimestampTz => decode_timestamp(raw),
      SqlType::Date => {
        let pg_day = i32::from_be_bytes(fixed(raw)?);
        let epoch_day = pg_day
          .checked_add(PG_EPOCH_UNIX_DAY)
          .ok_or(ProtoError::BadValue("date"))?;
        Ok(Datum::Date(epoch_day))
      }
      SqlType::Time => Ok(Datum::Time(i64::from_be_bytes(fixed(raw)?))),
      SqlType::TimeTz => {
        let mut r = Reader::new(raw);
        let micro = r.i64()?;
        // The wire stores the zone west of UTC; the datum stores it east.
        let zone = r
          .i32()?
          .checked_neg()
          .ok_or(ProtoError::BadValue("timetz"))?;
        r.finish()?;
        Ok(Datum::TimeTz(micro, zone))
      }
      SqlType::Interval => {
        let mut r = Reader::new(raw);
        let micro = r.i64()?;
        let day = r.i32()?;
        let month = r.i32()?;
        r.finish()?;
        Ok(Datum::Interval(PgInterval { month, day, micro }))
      }
      SqlType::Vector => {
        let value_li = decode_vector(raw, &mut self.vector)?;
        Ok(Datum::Vector(value_li))
      }
      SqlType::Jsonb => match raw.split_first() {
        // The binary `jsonb` payload starts with its format version.
        Some((&1, body)) => Ok(Datum::Jsonb(body)),
        _ => Err(ProtoError::BadValue("jsonb")),
      },
      SqlType::PgLsn => Ok(Datum::Uint8(u64::from_be_bytes(fixed(raw)?))),
      SqlType::Bit | SqlType::VarBit => {
        let value = decode_var_bit(raw, &mut self.text)?;
        Ok(Datum::Text(value))
      }
      SqlType::Inet | SqlType::Cidr => read_inet_binary(raw).map(Datum::Inet),
      SqlType::Numeric => {
        self.numeric = Some(read_numeric_binary(raw)?);
        match self.numeric.as_ref() {
          Some(value) => Ok(Datum::Numeric(value)),
          None => Err(ProtoError::BadValue("numeric")),
        }
      }
      SqlType::AnyArray => {
        let arr = decode_pg_array_binary(raw)?;
        self.bytea.clear();
        self.bytea.extend_from_slice(arr.as_bytes());
        let array_ref = PgArrayRef::from_bytes(&self.bytea).ok_or(ProtoError::BadValue("array"))?;
        Ok(Datum::Array(array_ref))
      }
      other if other.is_array() => {
        let arr = decode_pg_array_binary(raw)?;
        self.bytea.clear();
        self.bytea.extend_from_slice(arr.as_bytes());
        let array_ref = PgArrayRef::from_bytes(&self.bytea).ok_or(ProtoError::BadValue("array"))?;
        Ok(Datum::Array(array_ref))
      }
      _ => Err(ProtoError::Unsupported(sql_type.name(), "binary")),
    }
  }

  /// Decodes one non-NULL value in the requested format.
  #[inline]
  pub fn decode<'a>(
    &'a mut self,
    sql_type: SqlType,
    format: FormatCode,
    raw: &'a [u8],
  ) -> Result<Datum<'a>> {
    match format {
      FormatCode::Text => self.decode_text(sql_type, raw),
      FormatCode::Binary => self.decode_binary(sql_type, raw),
    }
  }
}

/// Appends a one-dimensional array in PostgreSQL text format.
pub fn encode_array_text(
  sql_type: SqlType,
  value_li: &[Datum<'_>],
  out: &mut Vec<u8>,
) -> Result<()> {
  if value_li.len() > MAX_ARRAY_LEN {
    return Err(ProtoError::LengthLimit {
      what: "array length",
      len: value_li.len(),
    });
  }
  let mut scratch = Vec::new();
  out.push(b'{');
  for (index, value) in value_li.iter().enumerate() {
    if index > 0 {
      out.push(b',');
    }
    if value.is_null() {
      out.extend_from_slice(b"NULL");
      continue;
    }
    scratch.clear();
    encode_datum_typed(sql_type, *value, FormatCode::Text, &mut scratch)?;
    write_array_element(out, &scratch);
  }
  out.push(b'}');
  Ok(())
}

/// Decodes a one-dimensional array in PostgreSQL text format.
pub fn decode_array_text(sql_type: SqlType, raw: &[u8]) -> Result<Vec<OwnedDatum>> {
  let raw = raw.trim_ascii();
  let Some(body) = raw
    .strip_prefix(b"{")
    .and_then(|rest| rest.strip_suffix(b"}"))
  else {
    return Err(ProtoError::BadValue("array text"));
  };
  let mut buf = DecodeBuf::new();
  let mut value_li = Vec::new();
  let mut scratch = Vec::new();
  let mut index = 0;
  if body.trim_ascii().is_empty() {
    return Ok(value_li);
  }
  loop {
    while body.get(index).is_some_and(u8::is_ascii_whitespace) {
      index += 1;
    }
    let Some(&first) = body.get(index) else {
      return Err(ProtoError::BadValue("array text"));
    };
    let (element, next) = if first == b'"' {
      let (value, next) = parse_quoted_element(body, index + 1, &mut scratch)?;
      (Element::Quoted(value), next)
    } else {
      let mut end = index;
      while body.get(end).is_some_and(|&byte| byte != b',') {
        end += 1;
      }
      (Element::Bare(body[index..end].trim_ascii()), end)
    };
    let value = match element {
      Element::Bare(raw) if is_null_literal(raw) => OwnedDatum::Null,
      Element::Bare(raw) => buf.decode_text(sql_type, raw)?.into_owned(),
      Element::Quoted(raw) => buf.decode_text(sql_type, raw)?.into_owned(),
    };
    if value_li.len() >= MAX_ARRAY_LEN {
      return Err(ProtoError::LengthLimit {
        what: "array length",
        len: value_li.len() + 1,
      });
    }
    value_li.push(value);
    index = next;
    while body.get(index).is_some_and(u8::is_ascii_whitespace) {
      index += 1;
    }
    match body.get(index) {
      Some(b',') => index += 1,
      None => break,
      Some(_) => return Err(ProtoError::BadValue("array text")),
    }
  }
  Ok(value_li)
}

/// Appends a one-dimensional array in PostgreSQL binary format.
pub fn encode_array_binary(
  sql_type: SqlType,
  value_li: &[Datum<'_>],
  out: &mut Vec<u8>,
) -> Result<()> {
  if value_li.len() > MAX_ARRAY_LEN {
    return Err(ProtoError::LengthLimit {
      what: "array length",
      len: value_li.len(),
    });
  }
  let len = i32::try_from(value_li.len()).map_err(|_| ProtoError::TooLarge)?;
  let has_null = value_li.iter().any(|value| value.is_null());
  // PostgreSQL encodes an empty array with zero dimensions and no dimension
  // header.
  out.extend_from_slice(&i32::from(!value_li.is_empty()).to_be_bytes());
  out.extend_from_slice(&i32::from(has_null).to_be_bytes());
  out.extend_from_slice(&sql_type.oid().get().to_be_bytes());
  if value_li.is_empty() {
    return Ok(());
  }
  out.extend_from_slice(&len.to_be_bytes());
  out.extend_from_slice(&1_i32.to_be_bytes());
  for value in value_li {
    if value.is_null() {
      out.extend_from_slice(&(-1_i32).to_be_bytes());
      continue;
    }
    let len_pos = out.len();
    out.extend_from_slice(&[0; 4]);
    encode_datum_typed(sql_type, *value, FormatCode::Binary, out)?;
    let size = i32::try_from(out.len() - len_pos - 4).map_err(|_| ProtoError::TooLarge)?;
    out[len_pos..len_pos + 4].copy_from_slice(&size.to_be_bytes());
  }
  Ok(())
}

/// Decodes a one-dimensional array in PostgreSQL binary format.
pub fn decode_array_binary(sql_type: SqlType, raw: &[u8]) -> Result<Vec<OwnedDatum>> {
  let mut r = Reader::new(raw);
  let dim_len = r.i32()?;
  if dim_len < 0 {
    return Err(ProtoError::BadNumber("array dimension", i64::from(dim_len)));
  }
  let has_null = r.i32()?;
  if !matches!(has_null, 0 | 1) {
    return Err(ProtoError::BadValue("array null flag"));
  }
  let element_oid = r.u32()?;
  if element_oid != sql_type.oid().get() {
    return Err(ProtoError::BadValue("array element OID"));
  }
  if dim_len == 0 {
    r.finish()?;
    return Ok(Vec::new());
  }
  if dim_len != 1 {
    return Err(ProtoError::Unsupported("array", "multidimensional"));
  }
  let len = r.i32()?;
  if len < 0 {
    return Err(ProtoError::BadNumber("array length", i64::from(len)));
  }
  let len = len as usize;
  if len > MAX_ARRAY_LEN {
    return Err(ProtoError::LengthLimit {
      what: "array length",
      len,
    });
  }
  let _lower_bound = r.i32()?;
  let mut buf = DecodeBuf::new();
  let mut value_li = Vec::with_capacity(len.min(r.remaining() / 4));
  for _ in 0..len {
    let value = match nullable_len(r.i32()?, "array element length")? {
      Some(size) => buf.decode_binary(sql_type, r.take(size)?)?.into_owned(),
      None => OwnedDatum::Null,
    };
    value_li.push(value);
  }
  r.finish()?;
  Ok(value_li)
}

fn write_array_element(out: &mut Vec<u8>, raw: &[u8]) {
  let quote = raw.is_empty()
    || is_null_literal(raw)
    || raw
      .iter()
      .any(|&byte| matches!(byte, b'{' | b'}' | b',' | b'"' | b'\\') || byte.is_ascii_whitespace());
  if !quote {
    out.extend_from_slice(raw);
    return;
  }
  out.push(b'"');
  for &byte in raw {
    if matches!(byte, b'"' | b'\\') {
      out.push(b'\\');
    }
    out.push(byte);
  }
  out.push(b'"');
}

enum Element<'a> {
  Bare(&'a [u8]),
  Quoted(&'a [u8]),
}

fn parse_quoted_element<'a>(
  body: &'a [u8],
  mut index: usize,
  scratch: &'a mut Vec<u8>,
) -> Result<(&'a [u8], usize)> {
  scratch.clear();
  while let Some(&byte) = body.get(index) {
    match byte {
      b'\\' => {
        index += 1;
        let Some(&next) = body.get(index) else {
          return Err(ProtoError::BadValue("array text"));
        };
        scratch.push(next);
        index += 1;
      }
      b'"' => {
        index += 1;
        return Ok((scratch.as_slice(), index));
      }
      byte => {
        scratch.push(byte);
        index += 1;
      }
    }
  }
  Err(ProtoError::BadValue("array text"))
}

fn is_null_literal(raw: &[u8]) -> bool {
  raw.len() == 4
    && raw
      .iter()
      .zip(b"NULL")
      .all(|(&left, &right)| left.eq_ignore_ascii_case(&right))
}

#[inline]
fn raw_str(raw: &[u8]) -> Result<&str> {
  Ok(str::from_utf8(raw)?)
}

#[inline]
fn parse_ext<T, E>(raw: &[u8], parse: impl Fn(&str) -> StdResult<T, E>) -> Result<T> {
  let text = raw_str(raw)?;
  parse(text).map_err(|_| ProtoError::BadValue("integer"))
}

fn parse_num<T: FromStr<Err = ParseIntError>>(raw: &[u8]) -> Result<T> {
  raw_str(raw)?
    .trim_ascii()
    .parse()
    .map_err(|_| ProtoError::BadValue("integer"))
}

fn parse_bool(text: &str) -> Result<bool> {
  const TRUE: &[&str] = &["t", "true", "1", "y", "yes", "on"];
  const FALSE: &[&str] = &["f", "false", "0", "n", "no", "off"];
  if TRUE.iter().any(|value| text.eq_ignore_ascii_case(value)) {
    Ok(true)
  } else if FALSE.iter().any(|value| text.eq_ignore_ascii_case(value)) {
    Ok(false)
  } else {
    Err(ProtoError::BadValue("bool"))
  }
}

fn parse_f32(text: &str) -> Result<f32> {
  let text = text.trim_ascii();
  if text.eq_ignore_ascii_case("nan") {
    return Ok(f32::NAN);
  }
  if text.eq_ignore_ascii_case("infinity")
    || text.eq_ignore_ascii_case("inf")
    || text.eq_ignore_ascii_case("+infinity")
    || text.eq_ignore_ascii_case("+inf")
  {
    return Ok(f32::INFINITY);
  }
  if text.eq_ignore_ascii_case("-infinity") || text.eq_ignore_ascii_case("-inf") {
    return Ok(f32::NEG_INFINITY);
  }
  text.parse().map_err(|_| ProtoError::BadValue("float4"))
}

fn parse_f64(text: &str) -> Result<f64> {
  let text = text.trim_ascii();
  if text.eq_ignore_ascii_case("nan") {
    return Ok(f64::NAN);
  }
  if text.eq_ignore_ascii_case("infinity")
    || text.eq_ignore_ascii_case("inf")
    || text.eq_ignore_ascii_case("+infinity")
    || text.eq_ignore_ascii_case("+inf")
  {
    return Ok(f64::INFINITY);
  }
  if text.eq_ignore_ascii_case("-infinity") || text.eq_ignore_ascii_case("-inf") {
    return Ok(f64::NEG_INFINITY);
  }
  text.parse().map_err(|_| ProtoError::BadValue("float8"))
}

fn parse_inet(text: &str) -> Result<IpNet> {
  let text = text.trim_ascii();
  if let Ok(net) = IpNet::from_str(text) {
    return Ok(net);
  }
  let ip = IpAddr::from_str(text).map_err(|_| ProtoError::BadValue("inet"))?;
  let prefix_len = if ip.is_ipv4() { 32 } else { 128 };
  IpNet::new(ip, prefix_len).map_err(|_| ProtoError::BadValue("inet"))
}

fn parse_timestamp(text: &str) -> Result<Timestamp> {
  let text = text.trim_ascii();
  if is_timestamp_infinity(text) {
    return Err(ProtoError::Unsupported("timestamp", "infinity"));
  }
  if let Ok(timestamp) = Timestamp::from_str(text) {
    return Ok(timestamp);
  }
  let broken = BrokenDownTime::parse("%Y-%m-%d %H:%M:%S%.f", text)
    .or_else(|_| BrokenDownTime::parse("%Y-%m-%dT%H:%M:%S%.f", text))
    .map_err(|_| ProtoError::BadValue("timestamp"))?;
  let datetime = broken
    .to_datetime()
    .map_err(|_| ProtoError::BadValue("timestamp"))?;
  let zoned = datetime
    .to_zoned_datetime(TimeZone::UTC)
    .map_err(|_| ProtoError::BadValue("timestamp"))?;
  Ok(zoned.timestamp())
}

fn is_timestamp_infinity(text: &str) -> bool {
  text.eq_ignore_ascii_case("infinity")
    || text.eq_ignore_ascii_case("+infinity")
    || text.eq_ignore_ascii_case("-infinity")
}

/// Parses `timestamptz` text, normalizing the numeric offset to UTC.
fn parse_timestamp_tz(text: &str) -> Result<Timestamp> {
  let text = text.trim_ascii();
  if is_timestamp_infinity(text) {
    return Err(ProtoError::Unsupported("timestamptz", "infinity"));
  }
  if let Ok(timestamp) = Timestamp::from_str(text) {
    return Ok(timestamp);
  }
  let (body, offset_sec) = split_tz_offset(text)?;
  let local = parse_timestamp(body)?;
  let offset_micro = i64::from(offset_sec)
    .checked_mul(1_000_000)
    .ok_or(ProtoError::BadValue("timestamptz"))?;
  let unix = local
    .as_microsecond()
    .checked_sub(offset_micro)
    .ok_or(ProtoError::BadValue("timestamptz"))?;
  Timestamp::from_microsecond(unix).map_err(|_| ProtoError::BadValue("timestamptz"))
}

/// Splits a trailing numeric or `Z` zone offset from a date, time or timestamp.
///
/// A date separator is followed by other components, so only a true
/// `±HH[:MM[:SS]]`, `±HHMM[SS]`, or `Z` suffix passes validation.
fn split_tz_offset(text: &str) -> Result<(&str, i32)> {
  if let Some(body) = text.strip_suffix(['Z', 'z'])
    && !body.is_empty()
  {
    return Ok((body.trim_ascii(), 0));
  }
  let raw = text.as_bytes();
  let Some(index) = raw.iter().rposition(|&byte| byte == b'+' || byte == b'-') else {
    return Ok((text, 0));
  };
  let Some(offset_text) = text.get(index + 1..) else {
    return Ok((text, 0));
  };
  if index == 0
    || offset_text.is_empty()
    || !offset_text
      .bytes()
      .all(|byte| byte.is_ascii_digit() || byte == b':')
  {
    return Ok((text, 0));
  }
  let offset = parse_utc_offset(raw[index], offset_text)?;
  Ok((text[..index].trim_ascii(), offset))
}

/// Parses `HH[:MM[:SS]]` or compact `HHMM[SS]` seconds east of UTC.
fn parse_utc_offset(sign: u8, offset_text: &str) -> Result<i32> {
  let (hour, minute, second) = if offset_text.contains(':') {
    let mut part_iter = offset_text.split(':');
    let hour = parse_offset_part(part_iter.next())?;
    let minute = parse_offset_part(part_iter.next())?;
    let second = parse_offset_part(part_iter.next())?;
    if part_iter.next().is_some() {
      return Err(ProtoError::BadValue("time zone offset"));
    }
    (hour, minute, second)
  } else {
    match offset_text.len() {
      1 | 2 => (parse_offset_part(Some(offset_text))?, 0, 0),
      4 => (
        parse_offset_part(Some(&offset_text[..2]))?,
        parse_offset_part(Some(&offset_text[2..4]))?,
        0,
      ),
      6 => (
        parse_offset_part(Some(&offset_text[..2]))?,
        parse_offset_part(Some(&offset_text[2..4]))?,
        parse_offset_part(Some(&offset_text[4..6]))?,
      ),
      _ => return Err(ProtoError::BadValue("time zone offset")),
    }
  };
  if hour > 15 || minute > 59 || second > 59 {
    return Err(ProtoError::BadValue("time zone offset"));
  }
  let total = hour * 3_600 + minute * 60 + second;
  Ok(if sign == b'-' { -total } else { total })
}

fn parse_offset_part(part: Option<&str>) -> Result<i32> {
  match part {
    None => Ok(0),
    Some(text) => text
      .parse()
      .map_err(|_| ProtoError::BadValue("time zone offset")),
  }
}

/// Parses PostgreSQL `date` text as days since the Unix epoch.
fn parse_date(text: &str) -> Result<i32> {
  let text = text.trim_ascii();
  if is_timestamp_infinity(text) {
    return Err(ProtoError::Unsupported("date", "infinity"));
  }
  let (body, before_common_era) = match text.rsplit_once(' ') {
    Some((body, era)) if era.eq_ignore_ascii_case("BC") => (body, true),
    _ => (text, false),
  };
  let mut part_iter = body.split('-');
  let year_text = part_iter.next().ok_or(ProtoError::BadValue("date"))?;
  let month_text = part_iter.next().ok_or(ProtoError::BadValue("date"))?;
  let day_text = part_iter.next().ok_or(ProtoError::BadValue("date"))?;
  if part_iter.next().is_some() {
    return Err(ProtoError::BadValue("date"));
  }
  let year: i32 = year_text
    .parse()
    .map_err(|_| ProtoError::BadValue("date"))?;
  let month: u32 = month_text
    .parse()
    .map_err(|_| ProtoError::BadValue("date"))?;
  let day: u32 = day_text.parse().map_err(|_| ProtoError::BadValue("date"))?;
  if year < 0 {
    return Err(ProtoError::BadValue("date"));
  }
  let year = if before_common_era { 1 - year } else { year };
  if !(1..=12).contains(&month) || day == 0 || day > days_in_month(year, month) {
    return Err(ProtoError::BadValue("date"));
  }
  i32::try_from(day_from_civil(i64::from(year), month, day))
    .map_err(|_| ProtoError::BadValue("date"))
}

/// Days from the Unix epoch to a proleptic Gregorian date.
const fn day_from_civil(year: i64, month: u32, day: u32) -> i64 {
  let year = if month <= 2 { year - 1 } else { year };
  let era = if year >= 0 { year } else { year - 399 } / 400;
  let year_of_era = year - era * 400;
  let month_index = if month <= 2 {
    month as i64 + 9
  } else {
    month as i64 - 3
  };
  let day_of_year = (153 * month_index + 2) / 5 + day as i64 - 1;
  let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
  era * 146_097 + day_of_era - 719_468
}

const fn days_in_month(year: i32, month: u32) -> u32 {
  match month {
    1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
    4 | 6 | 9 | 11 => 30,
    2 if is_leap_year(year) => 29,
    2 => 28,
    _ => 0,
  }
}

const fn is_leap_year(year: i32) -> bool {
  year % 4 == 0 && (year % 100 != 0 || year % 400 == 0)
}

/// Parses `time` text as microseconds since midnight.
fn parse_time_of_day(text: &str) -> Result<i64> {
  let text = text.trim_ascii();
  let (negative, body) = match text.strip_prefix('-') {
    Some(rest) => (true, rest),
    None => (false, text.strip_prefix('+').unwrap_or(text)),
  };
  let (clock, fraction) = match body.split_once('.') {
    Some((clock, fraction)) => (clock, fraction),
    None => (body, ""),
  };
  let mut part_iter = clock.split(':');
  let hour = parse_time_part(part_iter.next())?;
  let minute = parse_time_part(part_iter.next())?;
  let second = parse_time_part(part_iter.next())?;
  if part_iter.next().is_some() || minute > 59 || second > 59 {
    return Err(ProtoError::BadValue("time"));
  }
  let micro = i64::from(hour) * 3_600_000_000
    + i64::from(minute) * 60_000_000
    + i64::from(second) * 1_000_000
    + parse_fraction(fraction)?;
  Ok(if negative { -micro } else { micro })
}

fn parse_time_part(part: Option<&str>) -> Result<u32> {
  match part {
    None => Err(ProtoError::BadValue("time")),
    Some(text) => text.parse().map_err(|_| ProtoError::BadValue("time")),
  }
}

/// Parses up to six fractional-second digits into microseconds.
fn parse_fraction(fraction: &str) -> Result<i64> {
  if fraction.len() > 6 {
    return Err(ProtoError::BadValue("time"));
  }
  let mut micro = 0_i64;
  for byte in fraction.bytes() {
    if !byte.is_ascii_digit() {
      return Err(ProtoError::BadValue("time"));
    }
    micro = micro * 10 + i64::from(byte - b'0');
  }
  for _ in fraction.len()..6 {
    micro *= 10;
  }
  Ok(micro)
}

/// Parses `timetz` text as microseconds plus seconds east of UTC.
fn parse_time_tz(text: &str) -> Result<(i64, i32)> {
  let (body, offset) = split_tz_offset(text.trim_ascii())?;
  Ok((parse_time_of_day(body)?, offset))
}

/// Parses PostgreSQL `interval` text.
fn parse_interval(text: &str) -> Result<PgInterval> {
  let mut interval = PgInterval::default();
  let mut pending = None;
  let mut saw_token = false;
  for token in text.split_ascii_whitespace() {
    saw_token = true;
    if token.contains(':') {
      let micro = parse_time_of_day(token)?;
      interval.micro = interval
        .micro
        .checked_add(micro)
        .ok_or(ProtoError::BadValue("interval"))?;
      pending = None;
      continue;
    }
    if let Ok(value) = token.parse::<i64>() {
      pending = Some(value);
      continue;
    }
    apply_interval_unit(&mut interval, token, pending.take().unwrap_or(1))?;
  }
  if let Some(value) = pending {
    let micro = value
      .checked_mul(1_000_000)
      .ok_or(ProtoError::BadValue("interval"))?;
    interval.micro = interval
      .micro
      .checked_add(micro)
      .ok_or(ProtoError::BadValue("interval"))?;
  }
  if saw_token {
    Ok(interval)
  } else {
    Err(ProtoError::BadValue("interval"))
  }
}

fn apply_interval_unit(interval: &mut PgInterval, unit: &str, value: i64) -> Result<()> {
  if unit.eq_ignore_ascii_case("year") || unit.eq_ignore_ascii_case("years") {
    add_interval_i32(&mut interval.month, value, 12)
  } else if unit.eq_ignore_ascii_case("mon")
    || unit.eq_ignore_ascii_case("mons")
    || unit.eq_ignore_ascii_case("month")
    || unit.eq_ignore_ascii_case("months")
  {
    add_interval_i32(&mut interval.month, value, 1)
  } else if unit.eq_ignore_ascii_case("day") || unit.eq_ignore_ascii_case("days") {
    add_interval_i32(&mut interval.day, value, 1)
  } else if unit.eq_ignore_ascii_case("hour") || unit.eq_ignore_ascii_case("hours") {
    add_interval_i64(&mut interval.micro, value, 3_600_000_000)
  } else if unit.eq_ignore_ascii_case("min")
    || unit.eq_ignore_ascii_case("mins")
    || unit.eq_ignore_ascii_case("minute")
    || unit.eq_ignore_ascii_case("minutes")
  {
    add_interval_i64(&mut interval.micro, value, 60_000_000)
  } else if unit.eq_ignore_ascii_case("sec")
    || unit.eq_ignore_ascii_case("secs")
    || unit.eq_ignore_ascii_case("second")
    || unit.eq_ignore_ascii_case("seconds")
  {
    add_interval_i64(&mut interval.micro, value, 1_000_000)
  } else if unit.eq_ignore_ascii_case("millisecond")
    || unit.eq_ignore_ascii_case("milliseconds")
    || unit.eq_ignore_ascii_case("ms")
  {
    add_interval_i64(&mut interval.micro, value, 1_000)
  } else if unit.eq_ignore_ascii_case("microsecond")
    || unit.eq_ignore_ascii_case("microseconds")
    || unit.eq_ignore_ascii_case("us")
  {
    add_interval_i64(&mut interval.micro, value, 1)
  } else {
    Err(ProtoError::BadValue("interval"))
  }
}

fn add_interval_i32(target: &mut i32, value: i64, factor: i64) -> Result<()> {
  let scaled = value
    .checked_mul(factor)
    .and_then(|scaled| i32::try_from(scaled).ok())
    .ok_or(ProtoError::BadValue("interval"))?;
  *target = target
    .checked_add(scaled)
    .ok_or(ProtoError::BadValue("interval"))?;
  Ok(())
}

fn add_interval_i64(target: &mut i64, value: i64, factor: i64) -> Result<()> {
  let scaled = value
    .checked_mul(factor)
    .ok_or(ProtoError::BadValue("interval"))?;
  *target = target
    .checked_add(scaled)
    .ok_or(ProtoError::BadValue("interval"))?;
  Ok(())
}

/// Parses pgvector's `[x,y,z]` text form.
fn parse_vector<'a>(text: &'a str, scratch: &'a mut Vec<f32>) -> Result<&'a [f32]> {
  let inner = text
    .trim_ascii()
    .strip_prefix('[')
    .and_then(|rest| rest.strip_suffix(']'))
    .ok_or(ProtoError::BadValue("vector"))?;
  scratch.clear();
  if inner.trim_ascii().is_empty() {
    return Ok(scratch.as_slice());
  }
  for part in inner.split(',') {
    let value = part
      .trim_ascii()
      .parse::<f32>()
      .map_err(|_| ProtoError::BadValue("vector"))?;
    if !value.is_finite() {
      return Err(ProtoError::BadValue("vector"));
    }
    scratch.push(if value == 0.0 { 0.0 } else { value });
  }
  Ok(scratch.as_slice())
}

/// Decodes pgvector's binary form: a dimension word, an unused word, floats.
fn decode_vector<'a>(raw: &'a [u8], scratch: &'a mut Vec<f32>) -> Result<&'a [f32]> {
  let mut r = Reader::new(raw);
  let dim = usize::from(r.u16()?);
  let _unused = r.u16()?;
  let need = dim.checked_mul(4).ok_or(ProtoError::BadValue("vector"))?;
  if r.remaining() != need {
    return Err(ProtoError::BadValue("vector"));
  }
  scratch.clear();
  scratch.reserve(dim);
  for _ in 0..dim {
    let value = f32::from_bits(r.u32()?);
    if !value.is_finite() {
      return Err(ProtoError::BadValue("vector"));
    }
    scratch.push(if value == 0.0 { 0.0 } else { value });
  }
  r.finish()?;
  Ok(scratch.as_slice())
}

/// Parses `pg_lsn` text, which the datum layer stores as an unsigned word.
fn parse_lsn(text: &str) -> Result<u64> {
  let text = text.trim_ascii();
  let (hi, lo) = text.split_once('/').ok_or(ProtoError::BadValue("pg lsn"))?;
  if hi.is_empty() || lo.is_empty() || hi.len() > 8 || lo.len() > 8 {
    return Err(ProtoError::BadValue("pg lsn"));
  }
  let hi = u32::from_str_radix(hi, 16).map_err(|_| ProtoError::BadValue("pg lsn"))?;
  let lo = u32::from_str_radix(lo, 16).map_err(|_| ProtoError::BadValue("pg lsn"))?;
  Ok((u64::from(hi) << 32) | u64::from(lo))
}

/// Decodes binary `bit`/`varbit` into its textual bit string.
fn decode_var_bit<'a>(raw: &'a [u8], scratch: &'a mut String) -> Result<&'a str> {
  let mut r = Reader::new(raw);
  let bit_cnt = r.i32()?;
  let bit_cnt =
    usize::try_from(bit_cnt).map_err(|_| ProtoError::BadNumber("varbit", i64::from(bit_cnt)))?;
  let byte_cnt = bit_cnt.div_ceil(8);
  let byte_li = r.take(byte_cnt)?;
  r.finish()?;
  scratch.clear();
  scratch.reserve(bit_cnt);
  for (index, &byte) in byte_li.iter().enumerate() {
    let used = (bit_cnt - index * 8).min(8);
    for shift in (8 - used..8).rev() {
      scratch.push(if (byte & (1 << shift)) == 0 { '0' } else { '1' });
    }
  }
  Ok(scratch.as_str())
}

fn decode_timestamp(raw: &[u8]) -> Result<Datum<'_>> {
  let micro = i64::from_be_bytes(fixed(raw)?);
  if micro == i64::MAX || micro == i64::MIN {
    return Err(ProtoError::Unsupported("timestamp", "infinity"));
  }
  let unix = micro
    .checked_add(PG_EPOCH_UNIX_MICRO)
    .ok_or(ProtoError::BadValue("timestamp"))?;
  Timestamp::from_microsecond(unix)
    .map(Datum::Timestamp)
    .map_err(|_| ProtoError::BadValue("timestamp"))
}

fn decode_bytea<'a>(raw: &'a [u8], scratch: &'a mut Vec<u8>) -> Result<&'a [u8]> {
  scratch.clear();
  if let Some(hex) = raw
    .strip_prefix(b"\\x")
    .or_else(|| raw.strip_prefix(b"\\X"))
  {
    if hex.len() % 2 != 0 {
      return Err(ProtoError::BadValue("bytea"));
    }
    for &[high, low] in hex.as_chunks::<2>().0 {
      let high = hex_val(high).ok_or(ProtoError::BadValue("bytea"))?;
      let low = hex_val(low).ok_or(ProtoError::BadValue("bytea"))?;
      scratch.push(high << 4 | low);
    }
    return Ok(scratch.as_slice());
  }
  if !raw.contains(&b'\\') {
    return Ok(raw);
  }
  let mut byte_iter = raw.iter().copied();
  while let Some(byte) = byte_iter.next() {
    if byte != b'\\' {
      scratch.push(byte);
      continue;
    }
    match byte_iter.next() {
      Some(b'\\') => scratch.push(b'\\'),
      // PostgreSQL only accepts octal escapes whose first digit is 0..=3 so
      // that three digits always fit in one octet.
      Some(first @ b'0'..=b'3') => {
        let mut value = first - b'0';
        for _ in 0..2 {
          let Some(next @ b'0'..=b'7') = byte_iter.next() else {
            return Err(ProtoError::BadValue("bytea"));
          };
          value = (value << 3) + (next - b'0');
        }
        scratch.push(value);
      }
      _ => return Err(ProtoError::BadValue("bytea")),
    }
  }
  Ok(scratch.as_slice())
}

#[inline]
fn hex_val(byte: u8) -> Option<u8> {
  match byte {
    b'0'..=b'9' => Some(byte - b'0'),
    b'a'..=b'f' => Some(byte - b'a' + 10),
    b'A'..=b'F' => Some(byte - b'A' + 10),
    _ => None,
  }
}

#[inline]
fn push_int<T: itoa::Integer>(out: &mut Vec<u8>, value: T) {
  out.extend_from_slice(ItoaBuffer::new().format(value).as_bytes());
}

fn write_f32(out: &mut Vec<u8>, value: f32) {
  if value.is_nan() {
    out.extend_from_slice(b"NaN");
  } else if value.is_infinite() {
    out.extend_from_slice(if value.is_sign_negative() {
      &b"-Infinity"[..]
    } else {
      &b"Infinity"[..]
    });
  } else {
    out.extend_from_slice(ZmijBuffer::new().format_finite(value).as_bytes());
  }
}

fn write_f64(out: &mut Vec<u8>, value: f64) {
  if value.is_nan() {
    out.extend_from_slice(b"NaN");
  } else if value.is_infinite() {
    out.extend_from_slice(if value.is_sign_negative() {
      &b"-Infinity"[..]
    } else {
      &b"Infinity"[..]
    });
  } else {
    out.extend_from_slice(ZmijBuffer::new().format_finite(value).as_bytes());
  }
}

fn write_bytea(out: &mut Vec<u8>, raw: &[u8]) {
  const HEX: &[u8; 16] = b"0123456789abcdef";
  out.extend_from_slice(b"\\x");
  for &byte in raw {
    out.push(HEX[usize::from(byte >> 4)]);
    out.push(HEX[usize::from(byte & 0x0f)]);
  }
}

fn write_uuid(out: &mut Vec<u8>, uuid: &[u8; 16]) {
  const HEX: &[u8; 16] = b"0123456789abcdef";
  for (index, &byte) in uuid.iter().enumerate() {
    if matches!(index, 4 | 6 | 8 | 10) {
      out.push(b'-');
    }
    out.push(HEX[usize::from(byte >> 4)]);
    out.push(HEX[usize::from(byte & 0x0f)]);
  }
}

fn write_timestamp(out: &mut Vec<u8>, timestamp: Timestamp) -> Result<()> {
  // PostgreSQL timestamps have microsecond precision.
  let timestamp = Timestamp::from_microsecond(timestamp.as_microsecond())
    .map_err(|_| ProtoError::BadValue("timestamp"))?;
  let start = out.len();
  BrokenDownTime::from(timestamp)
    .format("%Y-%m-%d %H:%M:%S%.6f", &mut VecWriter(out))
    .map_err(|_| ProtoError::BadValue("timestamp"))?;
  trim_fraction(out, start);
  Ok(())
}

/// Drops trailing zeros and a bare decimal point from a formatted timestamp.
fn trim_fraction(out: &mut Vec<u8>, start: usize) {
  let Some(dot) = out[start..].iter().position(|&byte| byte == b'.') else {
    return;
  };
  let dot = start + dot;
  let mut end = out.len();
  while end > dot + 1 && out[end - 1] == b'0' {
    end -= 1;
  }
  if end == dot + 1 {
    end = dot;
  }
  out.truncate(end);
}

fn write_inet(out: &mut Vec<u8>, net: &IpNet) -> Result<()> {
  let ip = net.addr();
  let full = match ip {
    IpAddr::V4(_) => net.prefix_len() == 32,
    IpAddr::V6(_) => net.prefix_len() == 128,
  };
  // PostgreSQL omits the netmask when it covers the whole address.
  if full {
    write!(VecWriter(out), "{ip}")
  } else {
    write!(VecWriter(out), "{net}")
  }
  .map_err(|_| ProtoError::BadValue("inet"))
}

fn write_inet_binary(out: &mut Vec<u8>, net: &IpNet, is_cidr: bool) {
  match net.addr() {
    IpAddr::V4(ip) => {
      out.push(PGSQL_AF_INET);
      out.push(net.prefix_len());
      out.push(u8::from(is_cidr));
      out.push(4);
      out.extend_from_slice(&ip.octets());
    }
    IpAddr::V6(ip) => {
      out.push(PGSQL_AF_INET6);
      out.push(net.prefix_len());
      out.push(u8::from(is_cidr));
      out.push(16);
      out.extend_from_slice(&ip.octets());
    }
  }
}

fn write_cidr(out: &mut Vec<u8>, net: &IpNet) -> Result<()> {
  let net = net.trunc();
  write!(VecWriter(out), "{net}").map_err(|_| ProtoError::BadValue("cidr"))
}

fn read_inet_binary(raw: &[u8]) -> Result<IpNet> {
  let mut r = Reader::new(raw);
  let family = r.u8()?;
  let prefix_len = r.u8()?;
  let _cidr = r.u8()?;
  let len = usize::from(r.u8()?);
  let ip = match (family, len) {
    (PGSQL_AF_INET, 4) => {
      let octet_raw: [u8; 4] = fixed(r.take(4)?)?;
      IpAddr::from(octet_raw)
    }
    (PGSQL_AF_INET6, 16) => {
      let octet_raw: [u8; 16] = fixed(r.take(16)?)?;
      IpAddr::from(octet_raw)
    }
    _ => return Err(ProtoError::BadValue("inet")),
  };
  r.finish()?;
  IpNet::new(ip, prefix_len).map_err(|_| ProtoError::BadValue("inet"))
}

struct NumericSplit {
  negative: bool,
  integer: String,
  fraction: String,
}

fn finite_numeric_split(value: &PgNumeric) -> Result<NumericSplit> {
  let (unscaled, exp) = value.unscaled().ok_or(ProtoError::BadValue("numeric"))?;
  let text = unscaled.to_string();
  let (negative, digit_raw) = match text.strip_prefix('-') {
    Some(rest) => (true, rest),
    None => (false, text.as_str()),
  };
  if digit_raw.len() > NUMERIC_MAX_DIGIT {
    return Err(ProtoError::LengthLimit {
      what: "numeric digits",
      len: digit_raw.len(),
    });
  }
  let all_zero = digit_raw.bytes().all(|byte| byte == b'0');
  if all_zero {
    let scale = if exp > 0 {
      usize::try_from(exp).map_err(|_| ProtoError::BadValue("numeric scale"))?
    } else {
      0
    };
    if scale > NUMERIC_MAX_SCALE {
      return Err(ProtoError::LengthLimit {
        what: "numeric scale",
        len: scale,
      });
    }
    return Ok(NumericSplit {
      negative: false,
      integer: String::from("0"),
      fraction: "0".repeat(scale),
    });
  }
  if exp <= 0 {
    let zero_len =
      usize::try_from(exp.unsigned_abs()).map_err(|_| ProtoError::BadValue("numeric scale"))?;
    if zero_len > NUMERIC_MAX_DIGIT {
      return Err(ProtoError::LengthLimit {
        what: "numeric digits",
        len: zero_len,
      });
    }
    let mut integer = String::with_capacity(digit_raw.len() + zero_len);
    integer.push_str(digit_raw);
    integer.extend(repeat_n('0', zero_len));
    return Ok(NumericSplit {
      negative,
      integer,
      fraction: String::new(),
    });
  }
  let scale = usize::try_from(exp).map_err(|_| ProtoError::BadValue("numeric scale"))?;
  if scale > NUMERIC_MAX_SCALE {
    return Err(ProtoError::LengthLimit {
      what: "numeric scale",
      len: scale,
    });
  }
  if digit_raw.len() > scale {
    let split = digit_raw.len() - scale;
    Ok(NumericSplit {
      negative,
      integer: digit_raw[..split].to_owned(),
      fraction: digit_raw[split..].to_owned(),
    })
  } else {
    let pad = scale - digit_raw.len();
    let mut fraction = String::with_capacity(scale);
    fraction.extend(repeat_n('0', pad));
    fraction.push_str(digit_raw);
    Ok(NumericSplit {
      negative,
      integer: String::from("0"),
      fraction,
    })
  }
}

fn write_numeric_text(out: &mut Vec<u8>, value: &PgNumeric) -> Result<()> {
  if value.is_finite() || value.is_nan() || value.is_infinite() {
    value.write_text_bytes(out);
  }
  Ok(())
}

/// Fast zero-allocation PostgreSQL `numeric` wire binary encoder for `Small`.
fn write_small_numeric_binary(out: &mut Vec<u8>, coef: i128, scale: i16) -> Result<()> {
  const POW10_U128: [u128; 4] = [1, 10, 100, 1000];
  if !(0..=MAX_SMALL_SCALE).contains(&scale) {
    return Err(ProtoError::BadValue("numeric scale"));
  }
  let scale_u = usize::try_from(scale).map_err(|_| ProtoError::BadValue("numeric scale"))?;
  if coef == 0 {
    out.extend_from_slice(&0_i16.to_be_bytes());
    out.extend_from_slice(&0_i16.to_be_bytes());
    out.extend_from_slice(&NUMERIC_POS.to_be_bytes());
    out.extend_from_slice(&(scale_u as u16).to_be_bytes());
    return Ok(());
  }
  let mut cur = coef.unsigned_abs();
  let mut rev_group_li = [0_u16; 24];
  let mut group_cnt = 0_usize;

  let rem = scale_u % 4;
  let full_frac = scale_u / 4;
  if rem != 0 {
    let div = POW10_U128[rem];
    let tail = (cur % div) as u16;
    cur /= div;
    rev_group_li[group_cnt] = tail * (POW10_U128[4 - rem] as u16);
    group_cnt += 1;
  }
  for _ in 0..full_frac {
    rev_group_li[group_cnt] = (cur % 10_000) as u16;
    cur /= 10_000;
    group_cnt += 1;
  }
  let mut int_group_cnt = 0_usize;
  while cur > 0 {
    rev_group_li[group_cnt] = (cur % 10_000) as u16;
    cur /= 10_000;
    group_cnt += 1;
    int_group_cnt += 1;
  }

  let mut start = 0_usize;
  let mut weight = int_group_cnt as i16 - 1;
  while start < group_cnt && rev_group_li[group_cnt - 1 - start] == 0 {
    start += 1;
    weight -= 1;
  }
  let mut end = group_cnt;
  while end > start && rev_group_li[group_cnt - end] == 0 {
    end -= 1;
  }
  let digit_len = (end - start) as i16;
  let sign = if coef < 0 { NUMERIC_NEG } else { NUMERIC_POS };
  out.extend_from_slice(&digit_len.to_be_bytes());
  out.extend_from_slice(&weight.to_be_bytes());
  out.extend_from_slice(&sign.to_be_bytes());
  out.extend_from_slice(&(scale_u as u16).to_be_bytes());
  for idx in start..end {
    out.extend_from_slice(&rev_group_li[group_cnt - 1 - idx].to_be_bytes());
  }
  Ok(())
}

fn write_numeric_binary(out: &mut Vec<u8>, value: &PgNumeric) -> Result<()> {
  match value {
    PgNumeric::NaN => return write_numeric_special(out, NUMERIC_NAN),
    PgNumeric::Infinity => return write_numeric_special(out, NUMERIC_PINF),
    PgNumeric::NegInfinity => return write_numeric_special(out, NUMERIC_NINF),
    PgNumeric::Small { coef, scale } if (0..=MAX_SMALL_SCALE).contains(scale) => {
      return write_small_numeric_binary(out, coef.get(), *scale);
    }
    PgNumeric::Small { .. } | PgNumeric::Big(_) => {}
  }
  let split = finite_numeric_split(value)?;
  let mut int_group_li = group_integer(&split.integer);
  let mut weight = int_group_li.len() as i32 - 1;
  int_group_li.extend(group_fraction(&split.fraction));
  let mut start = 0;
  while start < int_group_li.len() && int_group_li[start] == 0 {
    start += 1;
    weight -= 1;
  }
  let mut end = int_group_li.len();
  while end > start && int_group_li[end - 1] == 0 {
    end -= 1;
  }
  let digit_li = &int_group_li[start..end];
  let (digit_len, weight, sign) = if digit_li.is_empty() {
    (0, 0, NUMERIC_POS)
  } else {
    let sign = if split.negative {
      NUMERIC_NEG
    } else {
      NUMERIC_POS
    };
    (digit_li.len(), weight, sign)
  };
  let scale = split.fraction.len();
  if scale > NUMERIC_MAX_SCALE {
    return Err(ProtoError::LengthLimit {
      what: "numeric scale",
      len: scale,
    });
  }
  let digit_len = i16::try_from(digit_len)
    .map_err(|_| ProtoError::BadNumber("numeric digits", digit_len as i64))?;
  let weight = i16::try_from(weight)
    .map_err(|_| ProtoError::BadNumber("numeric weight", i64::from(weight)))?;
  out.extend_from_slice(&digit_len.to_be_bytes());
  out.extend_from_slice(&weight.to_be_bytes());
  out.extend_from_slice(&sign.to_be_bytes());
  out.extend_from_slice(&(scale as u16).to_be_bytes());
  for &digit in digit_li {
    out.extend_from_slice(&digit.to_be_bytes());
  }
  Ok(())
}

fn write_numeric_special(out: &mut Vec<u8>, sign: u16) -> Result<()> {
  out.extend_from_slice(&0_i16.to_be_bytes());
  out.extend_from_slice(&0_i16.to_be_bytes());
  out.extend_from_slice(&sign.to_be_bytes());
  out.extend_from_slice(&0_u16.to_be_bytes());
  Ok(())
}

fn group_integer(digit_raw: &str) -> SmallVec<[u16; 32]> {
  let raw = digit_raw.as_bytes();
  let mut group_li = SmallVec::new();
  let mut end = raw.len();
  while end > 0 {
    let start = end.saturating_sub(4);
    let mut group = 0_u16;
    for &byte in &raw[start..end] {
      group = group * 10 + u16::from(byte - b'0');
    }
    group_li.push(group);
    end = start;
  }
  group_li.reverse();
  group_li
}

fn group_fraction(digit_raw: &str) -> SmallVec<[u16; 32]> {
  let raw = digit_raw.as_bytes();
  let mut group_li = SmallVec::new();
  for chunk in raw.chunks(4) {
    let mut group = 0_u16;
    for &byte in chunk {
      group = group * 10 + u16::from(byte - b'0');
    }
    for _ in chunk.len()..4 {
      group *= 10;
    }
    group_li.push(group);
  }
  group_li
}

fn read_numeric_binary(raw: &[u8]) -> Result<PgNumeric> {
  let mut r = Reader::new(raw);
  let digit_len = r.i16()?;
  if digit_len < 0 {
    return Err(ProtoError::BadNumber(
      "numeric digits",
      i64::from(digit_len),
    ));
  }
  let weight = r.i16()?;
  let sign = r.u16()?;
  let dscale = r.u16()?;
  match sign {
    NUMERIC_NAN => {
      r.finish()?;
      return Ok(PgNumeric::NaN);
    }
    NUMERIC_PINF => {
      r.finish()?;
      return Ok(PgNumeric::Infinity);
    }
    NUMERIC_NINF => {
      r.finish()?;
      return Ok(PgNumeric::NegInfinity);
    }
    NUMERIC_POS | NUMERIC_NEG => {}
    _ => return Err(ProtoError::BadValue("numeric sign")),
  }
  let count = digit_len as usize;
  let mut digit_li = Vec::with_capacity(count.min(r.remaining() / 2));
  for _ in 0..count {
    let digit = r.u16()?;
    if digit >= NUMERIC_BASE {
      return Err(ProtoError::BadValue("numeric digit"));
    }
    digit_li.push(digit);
  }
  r.finish()?;
  if dscale as usize > NUMERIC_MAX_SCALE {
    return Err(ProtoError::LengthLimit {
      what: "numeric scale",
      len: dscale as usize,
    });
  }
  if i16::try_from(dscale).is_ok_and(|s| s <= MAX_SMALL_SCALE)
    && let Some(small) = try_read_small_numeric(&digit_li, weight, sign == NUMERIC_NEG, dscale)?
  {
    return Ok(small);
  }
  let mut text = String::with_capacity(16 + count * 4);
  if sign == NUMERIC_NEG {
    text.push('-');
  }
  if digit_li.is_empty() {
    text.push('0');
  } else if weight >= 0 {
    for index in 0..=weight {
      let group = digit_li.get(index as usize).copied().unwrap_or(0);
      if index == 0 {
        push_group_unpadded(&mut text, group);
      } else {
        push_group(&mut text, group);
      }
    }
  } else {
    text.push('0');
  }
  let frac_start = i32::from(weight) + 1;
  let mut fraction = String::new();
  if frac_start < 0 {
    // `weight` below -1 means the first stored digit starts after some empty
    // fraction groups, each worth four decimal digits.
    fraction.extend(repeat_n('0', frac_start.unsigned_abs() as usize * 4));
    for &group in &digit_li {
      push_group(&mut fraction, group);
    }
  } else {
    let start = (frac_start as usize).min(count);
    for &group in &digit_li[start..] {
      push_group(&mut fraction, group);
    }
  }
  let scale = dscale as usize;
  if fraction.len() > scale {
    // Truncating non-zero digits would silently lose precision.
    if fraction.as_bytes()[scale..]
      .iter()
      .any(|&byte| byte != b'0')
    {
      return Err(ProtoError::BadValue("numeric"));
    }
    fraction.truncate(scale);
  } else {
    fraction.extend(repeat_n('0', scale - fraction.len()));
  }
  if !fraction.is_empty() {
    text.push('.');
    text.push_str(&fraction);
  }
  text
    .parse::<PgNumeric>()
    .map_err(|_| ProtoError::BadValue("numeric"))
}

fn push_group(text: &mut String, group: u16) {
  push_padded4(text, group);
}

fn push_group_unpadded(text: &mut String, mut value: u16) {
  let mut buf = [0_u8; 4];
  let mut pos = buf.len();
  loop {
    pos -= 1;
    buf[pos] = b'0' + (value % 10) as u8;
    value /= 10;
    if value == 0 {
      break;
    }
  }
  // SAFETY: `buf` only contains ASCII digits.
  text.push_str(unsafe { str::from_utf8_unchecked(&buf[pos..]) });
}

fn push_padded4(text: &mut String, mut value: u16) {
  let mut buf = [b'0'; 4];
  for slot in buf.iter_mut().rev() {
    *slot = b'0' + (value % 10) as u8;
    value /= 10;
  }
  // SAFETY: `buf` only contains ASCII digits.
  text.push_str(unsafe { str::from_utf8_unchecked(&buf) });
}

fn try_read_small_numeric(
  digit_li: &[u16],
  weight: i16,
  negative: bool,
  dscale: u16,
) -> Result<Option<PgNumeric>> {
  const POW10_U128: [u128; 39] = build_pow10_u128();
  let scale = i32::from(dscale);
  let mut acc: u128 = 0;

  for (idx, &group) in digit_li.iter().enumerate() {
    let pos = i32::from(weight) - i32::try_from(idx).unwrap_or(i32::MAX);
    if pos < 0 {
      let frac_group = -pos;
      if frac_group * 4 > scale {
        if (frac_group - 1) * 4 >= scale {
          if group != 0 {
            return Err(ProtoError::BadValue("numeric"));
          }
          continue;
        }
        let keep = (scale - (frac_group - 1) * 4) as usize;
        let div = POW10_U128[4 - keep] as u16;
        if group % div != 0 {
          return Err(ProtoError::BadValue("numeric"));
        }
        let Some(next) = acc.checked_add(u128::from(group / div)) else {
          return Ok(None);
        };
        acc = next;
        continue;
      }
    }
    let exp10 = pos * 4 + scale;
    let Ok(exp_u) = usize::try_from(exp10) else {
      return Ok(None);
    };
    if exp_u >= POW10_U128.len() {
      return Ok(None);
    }
    let Some(term) = u128::from(group).checked_mul(POW10_U128[exp_u]) else {
      return Ok(None);
    };
    let Some(next) = acc.checked_add(term) else {
      return Ok(None);
    };
    acc = next;
  }

  let Ok(signed) = i128::try_from(acc) else {
    return Ok(None);
  };
  let coef = if negative {
    let Some(neg) = signed.checked_neg() else {
      return Ok(None);
    };
    neg
  } else {
    signed
  };
  Ok(Some(PgNumeric::small(coef, dscale as i16)))
}

const fn build_pow10_u128() -> [u128; 39] {
  let mut table = [1_u128; 39];
  let mut idx = 1;
  while idx < 39 {
    table[idx] = table[idx - 1] * 10;
    idx += 1;
  }
  table
}

/// Decodes raw UTF-8 JSON text into an indexed binary [`JsonbDoc`].
pub fn decode_jsonb_text(raw: &[u8]) -> Result<JsonbDoc> {
  JsonbDoc::from_json_bytes(raw).map_err(|_| ProtoError::BadValue("jsonb"))
}

/// Decodes PostgreSQL wire binary `jsonb` (`[0x01, JSON...]`) into [`JsonbDoc`].
pub fn decode_jsonb_binary(raw: &[u8]) -> Result<JsonbDoc> {
  match raw.split_first() {
    Some((&1, body)) => JsonbDoc::from_json_bytes(body).map_err(|_| ProtoError::BadValue("jsonb")),
    _ => Err(ProtoError::BadValue("jsonb")),
  }
}

/// Parses a PostgreSQL text-format array `{...}` directly into a flat [`PgArray`].
pub fn decode_pg_array_text(elem_ty: SqlType, raw: &[u8]) -> Result<PgArray> {
  if !is_calendar_elem(elem_ty) && elem_ty != SqlType::Vector {
    // Non-calendar scalar/varlen arrays are parsed directly inside `core/base`.
    return PgArray::parse_pg_text(elem_ty, raw).map_err(|_| ProtoError::BadValue("array text"));
  }
  let text = raw_str(raw)?;
  let parsed =
    anydb_base::parse_array_text_tokens(text).map_err(|_| ProtoError::BadValue("array text"))?;
  if parsed.item_li.is_empty() {
    return Ok(PgArray::empty(elem_ty));
  }
  if parsed.item_li.len() > MAX_ARRAY_LEN {
    return Err(ProtoError::LengthLimit {
      what: "array length",
      len: parsed.item_li.len(),
    });
  }
  let has_null = parsed.item_li.iter().any(Option::is_none);
  let mut builder =
    PgArrayBuilder::with_dim_li(elem_ty, &parsed.dim_li, &parsed.lbound_li, has_null, 0)
      .map_err(|_| ProtoError::BadValue("array text"))?;
  let mut buf = DecodeBuf::new();
  for item in parsed.item_li {
    match item {
      None => builder.push_null(),
      Some(elem_str) => {
        let datum = buf.decode_text(elem_ty, elem_str.as_bytes())?;
        builder
          .push_datum(datum)
          .map_err(|_| ProtoError::BadValue("array element"))?;
      }
    }
  }
  Ok(builder.finish())
}

const fn is_calendar_elem(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Date
      | SqlType::Time
      | SqlType::TimeTz
      | SqlType::Timestamp
      | SqlType::TimestampTz
      | SqlType::Interval
  )
}

/// Decodes a PostgreSQL wire binary array directly into a single flat [`PgArray`].
pub fn decode_pg_array_binary(raw: &[u8]) -> Result<PgArray> {
  decode_pg_array_binary_with(raw, |oid| SqlType::from_oid(anydb_base::Oid(oid)))
}

/// Decodes a PostgreSQL wire binary array using a custom element-OID resolver for extension types.
pub fn decode_pg_array_binary_with(
  raw: &[u8],
  resolve_elem: impl FnOnce(u32) -> Option<SqlType>,
) -> Result<PgArray> {
  let mut r = Reader::new(raw);
  let ndim = r.i32()?;
  if !(0..=6).contains(&ndim) {
    return Err(ProtoError::BadNumber("array dimension", i64::from(ndim)));
  }
  let has_null = r.i32()?;
  if !matches!(has_null, 0 | 1) {
    return Err(ProtoError::BadValue("array null flag"));
  }
  let elem_oid = r.u32()?;
  let elem_ty = resolve_elem(elem_oid).ok_or(ProtoError::BadValue("array element OID"))?;
  if ndim == 0 {
    r.finish()?;
    return Ok(PgArray::empty(elem_ty));
  }
  let mut dim_li = SmallVec::<[i32; 6]>::with_capacity(ndim as usize);
  let mut lbound_li = SmallVec::<[i32; 6]>::with_capacity(ndim as usize);
  let mut total_len: usize = 1;
  for _ in 0..ndim {
    let dim = r.i32()?;
    let lbound = r.i32()?;
    if dim < 0 {
      return Err(ProtoError::BadNumber("array length", i64::from(dim)));
    }
    total_len = total_len
      .checked_mul(dim as usize)
      .ok_or(ProtoError::TooLarge)?;
    if total_len > MAX_ARRAY_LEN {
      return Err(ProtoError::LengthLimit {
        what: "array length",
        len: total_len,
      });
    }
    dim_li.push(dim);
    lbound_li.push(lbound);
  }
  let mut builder = PgArrayBuilder::with_dim_li(elem_ty, &dim_li, &lbound_li, has_null != 0, 0)
    .map_err(|_| ProtoError::BadValue("array dims"))?;
  match elem_ty {
    SqlType::Int4 => {
      for _ in 0..total_len {
        match nullable_len(r.i32()?, "array element length")? {
          None => builder.push_null(),
          Some(4) => {
            let val = i32::from_be_bytes(fixed(r.take(4)?)?);
            builder.push_fixed_bytes(&val.to_le_bytes());
          }
          Some(_) => return Err(ProtoError::BadValue("int4 array element")),
        }
      }
    }
    SqlType::Int8 => {
      for _ in 0..total_len {
        match nullable_len(r.i32()?, "array element length")? {
          None => builder.push_null(),
          Some(8) => {
            let val = i64::from_be_bytes(fixed(r.take(8)?)?);
            builder.push_fixed_bytes(&val.to_le_bytes());
          }
          Some(_) => return Err(ProtoError::BadValue("int8 array element")),
        }
      }
    }
    SqlType::Float8 => {
      for _ in 0..total_len {
        match nullable_len(r.i32()?, "array element length")? {
          None => builder.push_null(),
          Some(8) => {
            let val = f64::from_bits(u64::from_be_bytes(fixed(r.take(8)?)?));
            builder.push_fixed_bytes(&val.to_le_bytes());
          }
          Some(_) => return Err(ProtoError::BadValue("float8 array element")),
        }
      }
    }
    SqlType::Text | SqlType::Varchar | SqlType::Bpchar | SqlType::Name | SqlType::Char => {
      for _ in 0..total_len {
        match nullable_len(r.i32()?, "array element length")? {
          None => builder.push_null(),
          Some(size) => {
            let bytes = r.take(size)?;
            let _ = raw_str(bytes)?;
            builder.push_varlen_bytes(bytes);
          }
        }
      }
    }
    _ => {
      let mut buf = DecodeBuf::new();
      for _ in 0..total_len {
        match nullable_len(r.i32()?, "array element length")? {
          None => builder.push_null(),
          Some(size) => {
            let datum = buf.decode_binary(elem_ty, r.take(size)?)?;
            builder
              .push_datum(datum)
              .map_err(|_| ProtoError::BadValue("array element"))?;
          }
        }
      }
    }
  }
  r.finish()?;
  Ok(builder.finish())
}

/// Encodes a packed [`PgArrayRef`] in PostgreSQL wire binary format without intermediate `Vec<OwnedDatum>`.
pub fn write_pg_array_binary(arr: PgArrayRef<'_>, out: &mut Vec<u8>) -> Result<()> {
  let len = arr.len();
  if len > MAX_ARRAY_LEN {
    return Err(ProtoError::LengthLimit {
      what: "array length",
      len,
    });
  }
  let ndim = arr.ndim();
  out.extend_from_slice(&(ndim as i32).to_be_bytes());
  out.extend_from_slice(&i32::from(arr.has_null()).to_be_bytes());
  out.extend_from_slice(&arr.elem_oid().to_be_bytes());
  if ndim == 0 || len == 0 {
    return Ok(());
  }
  for d in 0..ndim {
    let dim_len = arr.dim_len(d).unwrap_or(0);
    let lbound = arr.lbound(d).unwrap_or(1);
    out.extend_from_slice(&dim_len.to_be_bytes());
    out.extend_from_slice(&lbound.to_be_bytes());
  }
  let elem_ty = arr.elem_type();
  match elem_ty {
    SqlType::Int4 => {
      for idx in 0..len {
        match arr.get_i32(idx) {
          None => out.extend_from_slice(&(-1_i32).to_be_bytes()),
          Some(v) => {
            out.extend_from_slice(&4_i32.to_be_bytes());
            out.extend_from_slice(&v.to_be_bytes());
          }
        }
      }
    }
    SqlType::Int8 => {
      for idx in 0..len {
        match arr.get_i64(idx) {
          None => out.extend_from_slice(&(-1_i32).to_be_bytes()),
          Some(v) => {
            out.extend_from_slice(&8_i32.to_be_bytes());
            out.extend_from_slice(&v.to_be_bytes());
          }
        }
      }
    }
    SqlType::Float8 => {
      for idx in 0..len {
        match arr.get_f64(idx) {
          None => out.extend_from_slice(&(-1_i32).to_be_bytes()),
          Some(v) => {
            out.extend_from_slice(&8_i32.to_be_bytes());
            out.extend_from_slice(&v.to_bits().to_be_bytes());
          }
        }
      }
    }
    SqlType::Text | SqlType::Varchar | SqlType::Bpchar | SqlType::Name | SqlType::Char => {
      for idx in 0..len {
        match arr.raw_elem_slice(idx) {
          None => out.extend_from_slice(&(-1_i32).to_be_bytes()),
          Some(raw) => {
            let sz = i32::try_from(raw.len()).map_err(|_| ProtoError::TooLarge)?;
            out.extend_from_slice(&sz.to_be_bytes());
            out.extend_from_slice(raw);
          }
        }
      }
    }
    _ => {
      for idx in 0..len {
        if arr.is_null(idx) {
          out.extend_from_slice(&(-1_i32).to_be_bytes());
          continue;
        }
        let owned = arr
          .get_owned(idx)
          .ok_or(ProtoError::BadValue("array element"))?;
        let len_pos = out.len();
        out.extend_from_slice(&[0; 4]);
        encode_datum_typed(elem_ty, owned.as_datum(), FormatCode::Binary, out)?;
        let sz = i32::try_from(out.len() - len_pos - 4).map_err(|_| ProtoError::TooLarge)?;
        out[len_pos..len_pos + 4].copy_from_slice(&sz.to_be_bytes());
      }
    }
  }
  Ok(())
}

#[inline]
fn fixed<const N: usize>(raw: &[u8]) -> Result<[u8; N]> {
  raw.try_into().map_err(|_| ProtoError::Eof {
    need: N,
    got: raw.len(),
  })
}

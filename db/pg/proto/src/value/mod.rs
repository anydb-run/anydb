//! Text and binary codecs for [`Datum`], including extension integers.
//!
//! Integer text is written with [`itoa`], float text with [`zmij`], and every
//! scalar writes straight into the caller's buffer. Scalars are split into
//! `temporal`, `numeric` and `net` submodules, while `array` owns the flat
//! `SqlArray` text and binary codecs.

mod array;
mod net;
mod numeric;
mod temporal;

use core::{
  fmt::{self, Write as _},
  iter::repeat_n,
  result::Result as StdResult,
  str::{self, FromStr},
};
use std::net::IpAddr;

use anydb_base::{
  Datum, JsonbDoc, JsonbRef, MAX_SMALL_SCALE, MICRO_PER_DAY, OwnedDatum, SqlArray, SqlArrayBuilder,
  SqlArrayRef, SqlDecimal, SqlInterval, SqlType, write_date, write_time, write_time_tz,
};
use anydb_int::{
  ExtInt, Int8, Int16, Int32, Int64, Int128, Uint8, Uint16, Uint32, Uint64, Uint128,
};
pub use array::{
  decode_array_binary, decode_array_text, decode_pg_array_binary, decode_pg_array_binary_with,
  decode_pg_array_text, encode_array_binary, encode_array_text, write_pg_array_binary,
};
use ipnet::IpNet;
use itoa::Buffer as ItoaBuffer;
use jiff::{
  Error as JiffError, Timestamp,
  fmt::{Write as JiffWrite, strtime::BrokenDownTime},
  tz::TimeZone,
};
use memchr::memchr;
use net::{parse_inet, read_inet_binary, require_cidr, write_cidr, write_inet, write_inet_binary};
use numeric::{read_numeric_binary, write_numeric_binary, write_numeric_text};
use smallvec::SmallVec;
use temporal::{
  decode_timestamp, parse_date, parse_interval, parse_time_of_day, parse_time_tz, parse_timestamp,
  parse_timestamp_tz, write_timestamp,
};
use uuid::Uuid;
use zmij::Buffer as ZmijBuffer;

use crate::{
  buf::{Reader, nullable_len},
  error::{ProtoError, Result},
  limit::MAX_ARRAY_LEN,
  oid::FormatCode,
  repl::PgLsn,
};

/// Days from the Unix epoch (1970-01-01) to the PostgreSQL epoch (2000-01-01).
pub const PG_EPOCH_UNIX_DAY: i32 = 10_957;

/// Microseconds between the Unix epoch and the PostgreSQL epoch (2000-01-01).
pub const PG_EPOCH_UNIX_MICRO: i64 = 946_684_800_000_000;

/// PostgreSQL `numeric` positive sign.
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
      let jb = JsonbRef::from_bytes(raw).ok_or(ProtoError::BadValue("jsonb"))?;
      jb.write_json(out);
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
      let jb = JsonbRef::from_bytes(raw).ok_or(ProtoError::BadValue("jsonb"))?;
      out.push(1);
      jb.write_json(out);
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
  if let Datum::Array(arr) = datum
    && let Some(expected_elem) = sql_type.array_element()
    && arr.elem_type() != expected_elem
  {
    return Err(ProtoError::BadValue("array element type"));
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
  match (sql_type, format, datum) {
    (SqlType::Bit | SqlType::VarBit, FormatCode::Binary, Datum::Text(bits)) => {
      write_bit_binary(out, bits)
    }
    (SqlType::PgLsn, FormatCode::Text, Datum::Uint8(raw)) => {
      write!(VecWriter(out), "{}", PgLsn(raw)).map_err(|_| ProtoError::BadValue("pg lsn"))
    }
    (SqlType::Cidr, FormatCode::Text, Datum::Inet(net)) => write_cidr(out, &net),
    (SqlType::Cidr, FormatCode::Binary, Datum::Inet(net)) => {
      // `cidr_recv` rejects host bits, so truncate before encoding.
      write_inet_binary(out, &net.trunc(), true);
      Ok(())
    }
    (SqlType::Inet, FormatCode::Text, Datum::Inet(net)) => write_inet(out, &net),
    _ => encode_datum(datum, format, out),
  }
}

/// Writes PostgreSQL's binary `bit`/`varbit` form: a bit count followed by
/// MSB-first packed bytes.
fn write_bit_binary(out: &mut Vec<u8>, bits: &str) -> Result<()> {
  let bit_cnt = i32::try_from(bits.len()).map_err(|_| ProtoError::BadValue("varbit"))?;
  out.extend_from_slice(&bit_cnt.to_be_bytes());
  let mut byte = 0_u8;
  let mut used = 0_u8;
  for bit in bits.bytes() {
    match bit {
      b'0' => byte <<= 1,
      b'1' => {
        byte = (byte << 1) | 1;
      }
      _ => return Err(ProtoError::BadValue("varbit")),
    }
    used += 1;
    if used == 8 {
      out.push(byte);
      byte = 0;
      used = 0;
    }
  }
  if used > 0 {
    out.push(byte << (8 - used));
  }
  Ok(())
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
  numeric: Option<SqlDecimal>,
  bytea: Vec<u8>,
  vector: Vec<f32>,
  text: String,
  array: Option<SqlArray>,
  jsonb: Option<JsonbDoc>,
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
    self.array = None;
    self.jsonb = None;
  }

  /// Decodes one non-NULL value in text format.
  pub fn decode_text<'a>(&'a mut self, sql_type: SqlType, raw: &'a [u8]) -> Result<Datum<'a>> {
    self.reset();
    match sql_type {
      SqlType::Bool => Ok(Datum::Bool(parse_bool(raw_str(raw)?)?)),
      SqlType::Int1 => parse_ext(raw, Int8::parse_text).map(|v| Datum::Int1(v.get())),
      SqlType::Uint1 => parse_ext(raw, Uint8::parse_text).map(|v| Datum::Uint1(v.get())),
      SqlType::Int2 => parse_ext(raw, Int16::parse_text).map(|v| Datum::Int2(v.get())),
      SqlType::Uint2 => parse_ext(raw, Uint16::parse_text).map(|v| Datum::Uint2(v.get())),
      SqlType::Int4 => parse_ext(raw, Int32::parse_text).map(|v| Datum::Int4(v.get())),
      SqlType::Uint4 => parse_ext(raw, Uint32::parse_text).map(|v| Datum::Uint4(v.get())),
      SqlType::Oid => parse_ext(raw, Uint32::parse_text).map(|v| Datum::Oid(v.get())),
      SqlType::Xid | SqlType::Cid => {
        parse_ext(raw, Uint32::parse_text).map(|v| Datum::Uint4(v.get()))
      }
      SqlType::Int8 => parse_ext(raw, Int64::parse_text).map(|v| Datum::Int8(v.get())),
      SqlType::Uint8 => parse_ext(raw, Uint64::parse_text).map(|v| Datum::Uint8(v.get())),
      SqlType::Int128 => parse_ext(raw, Int128::parse_text).map(|v| Datum::Int128(v.get())),
      SqlType::Uint128 => parse_ext(raw, Uint128::parse_text).map(|v| Datum::Uint128(v.get())),
      SqlType::Float4 => parse_f32(raw_str(raw)?).map(Datum::Float4),
      SqlType::Float8 => parse_f64(raw_str(raw)?).map(Datum::Float8),
      SqlType::Text
      | SqlType::Char
      | SqlType::Name
      | SqlType::Varchar
      | SqlType::Bpchar
      | SqlType::Json
      | SqlType::Cstring
      | SqlType::Unknown => Ok(Datum::Text(raw_str(raw)?)),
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
      SqlType::Jsonb => {
        self.jsonb =
          Some(JsonbDoc::from_json_bytes(raw).map_err(|_| ProtoError::BadValue("jsonb"))?);
        match self.jsonb.as_ref() {
          Some(doc) => Ok(Datum::Jsonb(doc.as_bytes())),
          None => Err(ProtoError::BadValue("jsonb")),
        }
      }
      SqlType::PgLsn => parse_lsn(raw_str(raw)?).map(Datum::Uint8),
      SqlType::Bit | SqlType::VarBit => {
        let bit_text = raw_str(raw)?;
        if !bit_text.bytes().all(|byte| matches!(byte, b'0' | b'1')) {
          return Err(ProtoError::BadValue("varbit"));
        }
        Ok(Datum::Text(bit_text))
      }
      SqlType::Inet => parse_inet(raw_str(raw)?).map(Datum::Inet),
      SqlType::Cidr => {
        let net = parse_inet(raw_str(raw)?)?;
        require_cidr(net).map(Datum::Inet)
      }
      SqlType::Numeric => {
        let value = raw_str(raw)?
          .trim_ascii()
          .parse::<SqlDecimal>()
          .map_err(|_| ProtoError::BadValue("numeric"))?;
        self.numeric = Some(value);
        match self.numeric.as_ref() {
          Some(value) => Ok(Datum::Numeric(value)),
          None => Err(ProtoError::BadValue("numeric")),
        }
      }
      other if other.is_array() => {
        let elem_ty = other.array_element().unwrap_or(SqlType::Text);
        self.array = Some(decode_pg_array_text(elem_ty, raw)?);
        match self.array.as_ref() {
          Some(arr) => Ok(Datum::Array(arr.as_ref())),
          None => Err(ProtoError::BadValue("array")),
        }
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
      SqlType::Uint4 | SqlType::Xid | SqlType::Cid => {
        Ok(Datum::Uint4(u32::from_be_bytes(fixed(raw)?)))
      }
      SqlType::Oid => Ok(Datum::Oid(u32::from_be_bytes(fixed(raw)?))),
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
      SqlType::Text
      | SqlType::Char
      | SqlType::Name
      | SqlType::Varchar
      | SqlType::Bpchar
      | SqlType::Json
      | SqlType::Cstring
      | SqlType::Unknown => Ok(Datum::Text(raw_str(raw)?)),
      SqlType::Bytea => Ok(Datum::Bytea(raw)),
      SqlType::Uuid => Ok(Datum::Uuid(Uuid::from_bytes(fixed(raw)?))),
      SqlType::Timestamp | SqlType::TimestampTz => decode_timestamp(raw),
      SqlType::Date => {
        let pg_day = i32::from_be_bytes(fixed(raw)?);
        // PostgreSQL encodes `+infinity` as `DATEVAL_NOBEGIN` (`i32::MAX`) and
        // `-infinity` as `DATEVAL_NOEND` (`i32::MIN`).
        if pg_day == i32::MAX || pg_day == i32::MIN {
          return Err(ProtoError::Unsupported("date", "infinity"));
        }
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
        Ok(Datum::Interval(SqlInterval { month, day, micro }))
      }
      SqlType::Vector => {
        let value_li = decode_vector(raw, &mut self.vector)?;
        Ok(Datum::Vector(value_li))
      }
      SqlType::Jsonb => match raw.split_first() {
        // The binary `jsonb` payload starts with its format version.
        Some((&1, body)) => {
          self.jsonb =
            Some(JsonbDoc::from_json_bytes(body).map_err(|_| ProtoError::BadValue("jsonb"))?);
          match self.jsonb.as_ref() {
            Some(doc) => Ok(Datum::Jsonb(doc.as_bytes())),
            None => Err(ProtoError::BadValue("jsonb")),
          }
        }
        _ => Err(ProtoError::BadValue("jsonb")),
      },
      SqlType::PgLsn => Ok(Datum::Uint8(u64::from_be_bytes(fixed(raw)?))),
      SqlType::Bit | SqlType::VarBit => {
        let value = decode_var_bit(raw, &mut self.text)?;
        Ok(Datum::Text(value))
      }
      SqlType::Inet => read_inet_binary(raw).map(Datum::Inet),
      SqlType::Cidr => require_cidr(read_inet_binary(raw)?).map(Datum::Inet),
      SqlType::Numeric => {
        self.numeric = Some(read_numeric_binary(raw)?);
        match self.numeric.as_ref() {
          Some(value) => Ok(Datum::Numeric(value)),
          None => Err(ProtoError::BadValue("numeric")),
        }
      }
      SqlType::AnyArray => {
        self.array = Some(decode_pg_array_binary(raw)?);
        match self.array.as_ref() {
          Some(arr) => Ok(Datum::Array(arr.as_ref())),
          None => Err(ProtoError::BadValue("array")),
        }
      }
      other if other.is_array() => {
        let arr = decode_pg_array_binary(raw)?;
        if let Some(expected_elem) = other.array_element()
          && arr.as_ref().elem_type() != expected_elem
        {
          return Err(ProtoError::BadValue("array element type"));
        }
        self.array = Some(arr);
        match self.array.as_ref() {
          Some(arr) => Ok(Datum::Array(arr.as_ref())),
          None => Err(ProtoError::BadValue("array")),
        }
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

#[inline]
fn raw_str(raw: &[u8]) -> Result<&str> {
  Ok(str::from_utf8(raw)?)
}

#[inline]
fn parse_ext<T, E>(raw: &[u8], parse: impl Fn(&str) -> StdResult<T, E>) -> Result<T> {
  let text = raw_str(raw)?;
  parse(text).map_err(|_| ProtoError::BadValue("integer"))
}

fn parse_bool(text: &str) -> Result<bool> {
  const TRUE: &[&str] = &["t", "true", "1", "y", "yes", "on"];
  const FALSE: &[&str] = &["f", "false", "0", "n", "no", "off"];
  let text = text.trim_ascii();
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

/// Parses `pg_lsn` text through [`PgLsn`], the single LSN parser.
fn parse_lsn(text: &str) -> Result<u64> {
  Ok(PgLsn::from_str(text.trim_ascii())?.as_u64())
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

fn decode_bytea<'a>(raw: &'a [u8], scratch: &'a mut Vec<u8>) -> Result<&'a [u8]> {
  scratch.clear();
  if let Some(hex) = raw
    .strip_prefix(b"\\x")
    .or_else(|| raw.strip_prefix(b"\\X"))
  {
    if hex.len() % 2 != 0 {
      return Err(ProtoError::BadValue("bytea"));
    }
    scratch.reserve(hex.len() / 2);
    for &[high, low] in hex.as_chunks::<2>().0 {
      let high = hex_val(high).ok_or(ProtoError::BadValue("bytea"))?;
      let low = hex_val(low).ok_or(ProtoError::BadValue("bytea"))?;
      scratch.push(high << 4 | low);
    }
    return Ok(scratch.as_slice());
  }
  if memchr(b'\\', raw).is_none() {
    return Ok(raw);
  }
  scratch.reserve(raw.len());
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
  out.reserve(2 + raw.len() * 2);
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

#[inline]
fn fixed<const N: usize>(raw: &[u8]) -> Result<[u8; N]> {
  raw.try_into().map_err(|_| ProtoError::Eof {
    need: N,
    got: raw.len(),
  })
}

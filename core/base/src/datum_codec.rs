//! Single binary value codec shared by executor spill runs and trigger spill
//! segments.
//!
//! The wire layout is a one-byte tag followed by a fixed or length-prefixed
//! payload. Every variant encodes without catalog access and decodes into an
//! owned datum; vectors reject non-finite elements on both sides.

use core::str::{self, FromStr};

use jiff::Timestamp;
use uuid::Uuid;

use crate::{
  array::SqlArray,
  datum::{Datum, OwnedDatum, SqlInterval},
  error::{Error, Result},
  json::JsonbDoc,
  numeric::SqlDecimal,
};

const TAG_NULL: u8 = 0;
const TAG_BOOL: u8 = 1;
const TAG_I8: u8 = 2;
const TAG_I16: u8 = 3;
const TAG_I32: u8 = 4;
const TAG_I64: u8 = 5;
const TAG_U8: u8 = 6;
const TAG_U16: u8 = 7;
const TAG_U32: u8 = 8;
const TAG_U64: u8 = 9;
const TAG_I128: u8 = 10;
const TAG_U128: u8 = 11;
const TAG_F32: u8 = 12;
const TAG_F64: u8 = 13;
const TAG_TEXT: u8 = 14;
const TAG_BYTEA: u8 = 15;
const TAG_UUID: u8 = 16;
const TAG_TIMESTAMP: u8 = 17;
const TAG_DATE: u8 = 18;
const TAG_TIME: u8 = 19;
const TAG_TIMETZ: u8 = 20;
const TAG_INTERVAL: u8 = 21;
const TAG_VECTOR: u8 = 22;
const TAG_OID: u8 = 23;
const TAG_JSONB: u8 = 24;
const TAG_INET: u8 = 25;
const TAG_NUMERIC: u8 = 26;
const TAG_ARRAY: u8 = 27;
const TAG_NUMERIC_BIN: u8 = 28;

/// Appends one tagged binary datum to `out`.
pub fn encode_datum(value: Datum<'_>, out: &mut Vec<u8>) -> Result<()> {
  match value {
    Datum::Null => out.push(TAG_NULL),
    Datum::Bool(v) => {
      out.push(TAG_BOOL);
      out.push(u8::from(v));
    }
    Datum::Int1(v) => {
      out.push(TAG_I8);
      out.push(v as u8);
    }
    Datum::Int2(v) => {
      out.push(TAG_I16);
      out.extend_from_slice(&v.to_le_bytes());
    }
    Datum::Int4(v) => {
      out.push(TAG_I32);
      out.extend_from_slice(&v.to_le_bytes());
    }
    Datum::Int8(v) => {
      out.push(TAG_I64);
      out.extend_from_slice(&v.to_le_bytes());
    }
    Datum::Uint1(v) => {
      out.push(TAG_U8);
      out.push(v);
    }
    Datum::Uint2(v) => {
      out.push(TAG_U16);
      out.extend_from_slice(&v.to_le_bytes());
    }
    Datum::Uint4(v) => {
      out.push(TAG_U32);
      out.extend_from_slice(&v.to_le_bytes());
    }
    Datum::Uint8(v) => {
      out.push(TAG_U64);
      out.extend_from_slice(&v.to_le_bytes());
    }
    Datum::Int128(v) => {
      out.push(TAG_I128);
      out.extend_from_slice(&v.get().to_le_bytes());
    }
    Datum::Uint128(v) => {
      out.push(TAG_U128);
      out.extend_from_slice(&v.get().to_le_bytes());
    }
    Datum::Float4(v) => {
      out.push(TAG_F32);
      out.extend_from_slice(&v.to_bits().to_le_bytes());
    }
    Datum::Float8(v) => {
      out.push(TAG_F64);
      out.extend_from_slice(&v.to_bits().to_le_bytes());
    }
    Datum::Text(v) => {
      out.push(TAG_TEXT);
      put_bytes(out, v.as_bytes())?;
    }
    Datum::Bytea(v) => {
      out.push(TAG_BYTEA);
      put_bytes(out, v)?;
    }
    Datum::Uuid(v) => {
      out.push(TAG_UUID);
      out.extend_from_slice(v.as_bytes());
    }
    Datum::Timestamp(v) => {
      out.push(TAG_TIMESTAMP);
      out.extend_from_slice(&v.as_second().to_le_bytes());
      out.extend_from_slice(&v.subsec_nanosecond().to_le_bytes());
    }
    Datum::Date(v) => {
      out.push(TAG_DATE);
      out.extend_from_slice(&v.to_le_bytes());
    }
    Datum::Time(v) => {
      out.push(TAG_TIME);
      out.extend_from_slice(&v.to_le_bytes());
    }
    Datum::TimeTz(v, offset) => {
      out.push(TAG_TIMETZ);
      out.extend_from_slice(&v.to_le_bytes());
      out.extend_from_slice(&offset.to_le_bytes());
    }
    Datum::Interval(v) => {
      out.push(TAG_INTERVAL);
      out.extend_from_slice(&v.month.to_le_bytes());
      out.extend_from_slice(&v.day.to_le_bytes());
      out.extend_from_slice(&v.micro.to_le_bytes());
    }
    Datum::Vector(v) => {
      if v.iter().any(|element| !element.is_finite()) {
        return Err(Error::NumericNotFinite);
      }
      out.push(TAG_VECTOR);
      let count = u32::try_from(v.len()).map_err(|_| Error::Codec("vector length overflow"))?;
      out.extend_from_slice(&count.to_le_bytes());
      for element in v {
        out.extend_from_slice(&element.to_le_bytes());
      }
    }
    Datum::Oid(v) => {
      out.push(TAG_OID);
      out.extend_from_slice(&v.to_le_bytes());
    }
    Datum::Jsonb(v) => {
      out.push(TAG_JSONB);
      put_bytes(out, v.as_bytes())?;
    }
    Datum::Inet(v) => {
      out.push(TAG_INET);
      put_bytes(out, v.to_string().as_bytes())?;
    }
    Datum::Numeric(v) => match v {
      SqlDecimal::Small(small) => {
        out.push(TAG_NUMERIC_BIN);
        out.extend_from_slice(&small.coef().to_le_bytes());
        out.extend_from_slice(&small.scale().to_le_bytes());
      }
      _ => {
        out.push(TAG_NUMERIC);
        let mut text = Vec::with_capacity(32);
        v.write_text_bytes(&mut text);
        put_bytes(out, &text)?;
      }
    },
    Datum::Array(v) => {
      out.push(TAG_ARRAY);
      put_bytes(out, v.as_bytes())?;
    }
  }
  Ok(())
}

/// Decodes one tagged binary datum starting at `offset`, returning the value
/// and the number of consumed bytes.
pub fn decode_datum(raw: &[u8], offset: usize) -> Result<(OwnedDatum, usize)> {
  let tag = *raw.get(offset).ok_or(Error::Codec("value tag"))?;
  let body = offset
    .checked_add(1)
    .ok_or(Error::Codec("value offset overflow"))?;
  let (value, used) = match tag {
    TAG_NULL => (OwnedDatum::Null, 0),
    TAG_BOOL => (
      OwnedDatum::Bool(*raw.get(body).ok_or(Error::Codec("bool"))? != 0),
      1,
    ),
    TAG_I8 => (OwnedDatum::Int1(read_i8(raw, body)?), 1),
    TAG_I16 => (OwnedDatum::Int2(read_i16(raw, body)?), 2),
    TAG_I32 => (OwnedDatum::Int4(read_i32(raw, body)?), 4),
    TAG_I64 => (OwnedDatum::Int8(read_i64(raw, body)?), 8),
    TAG_U8 => (OwnedDatum::Uint1(read_u8(raw, body)?), 1),
    TAG_U16 => (OwnedDatum::Uint2(read_u16(raw, body)?), 2),
    TAG_U32 => (OwnedDatum::Uint4(read_u32(raw, body)?), 4),
    TAG_U64 => (OwnedDatum::Uint8(read_u64(raw, body)?), 8),
    TAG_I128 => (OwnedDatum::Int128(read_i128(raw, body)?.into()), 16),
    TAG_U128 => (OwnedDatum::Uint128(read_u128(raw, body)?.into()), 16),
    TAG_F32 => (OwnedDatum::Float4(f32::from_bits(read_u32(raw, body)?)), 4),
    TAG_F64 => (OwnedDatum::Float8(f64::from_bits(read_u64(raw, body)?)), 8),
    TAG_TEXT => {
      let (payload, used) = read_bytes(raw, body)?;
      let text = str::from_utf8(payload).map_err(|_| Error::Codec("text is not UTF-8"))?;
      (OwnedDatum::Text(text.to_owned().into()), used)
    }
    TAG_BYTEA => {
      let (payload, used) = read_bytes(raw, body)?;
      (OwnedDatum::Bytea(payload.to_vec().into()), used)
    }
    TAG_UUID => {
      let end = body.checked_add(16).ok_or(Error::Codec("uuid"))?;
      let raw_uuid: [u8; 16] = raw
        .get(body..end)
        .and_then(|slice| <[u8; 16]>::try_from(slice).ok())
        .ok_or(Error::Codec("uuid"))?;
      (OwnedDatum::Uuid(Uuid::from_bytes(raw_uuid)), 16)
    }
    TAG_TIMESTAMP => {
      let second = read_i64(raw, body)?;
      let nano = read_i32(
        raw,
        body
          .checked_add(8)
          .ok_or(Error::Codec("timestamp"))?,
      )?;
      let value = Timestamp::new(second, nano).map_err(|_| Error::Codec("timestamp"))?;
      (OwnedDatum::Timestamp(value), 12)
    }
    TAG_DATE => (OwnedDatum::Date(read_i32(raw, body)?), 4),
    TAG_TIME => (OwnedDatum::Time(read_i64(raw, body)?), 8),
    TAG_TIMETZ => {
      let micro = read_i64(raw, body)?;
      let offset = read_i32(
        raw,
        body.checked_add(8).ok_or(Error::Codec("timetz"))?,
      )?;
      (OwnedDatum::TimeTz(micro, offset), 12)
    }
    TAG_INTERVAL => {
      let month = read_i32(raw, body)?;
      let day = read_i32(raw, body.checked_add(4).ok_or(Error::Codec("interval"))?)?;
      let micro = read_i64(raw, body.checked_add(8).ok_or(Error::Codec("interval"))?)?;
      (OwnedDatum::Interval(SqlInterval { month, day, micro }), 16)
    }
    TAG_VECTOR => {
      let count = read_u32(raw, body).map_err(|_| Error::Codec("malformed vector payload"))? as usize;
      let start = body
        .checked_add(4)
        .ok_or(Error::Codec("malformed vector payload"))?;
      let byte_len = count
        .checked_mul(4)
        .ok_or(Error::Codec("malformed vector payload"))?;
      let end = start
        .checked_add(byte_len)
        .ok_or(Error::Codec("malformed vector payload"))?;
      let payload = raw
        .get(start..end)
        .ok_or(Error::Codec("malformed vector payload"))?;
      let mut vector = Vec::with_capacity(count);
      for chunk in payload.as_chunks::<4>().0 {
        let element = f32::from_le_bytes(*chunk);
        if !element.is_finite() {
          return Err(Error::Codec("vector element is not finite"));
        }
        vector.push(element);
      }
      (OwnedDatum::Vector(vector), 4usize.saturating_add(byte_len))
    }
    TAG_OID => (OwnedDatum::Oid(read_u32(raw, body)?), 4),
    TAG_JSONB => {
      let (payload, used) = read_bytes(raw, body)?;
      let doc = JsonbDoc::from_vec(payload.to_vec()).ok_or(Error::Codec("jsonb"))?;
      (OwnedDatum::Jsonb(doc), used)
    }
    TAG_INET => {
      let (payload, used) = read_bytes(raw, body)?;
      let text = str::from_utf8(payload).map_err(|_| Error::Codec("inet is not UTF-8"))?;
      let net = text.parse().map_err(|_| Error::Codec("inet is invalid"))?;
      (OwnedDatum::Inet(net), used)
    }
    TAG_NUMERIC => {
      let (payload, used) = read_bytes(raw, body)?;
      let text = str::from_utf8(payload).map_err(|_| Error::Codec("numeric is not UTF-8"))?;
      let num = SqlDecimal::from_str(text).map_err(|_| Error::Codec("numeric is invalid"))?;
      (OwnedDatum::Numeric(num), used)
    }
    TAG_NUMERIC_BIN => {
      let coef = read_i128(raw, body)?;
      let scale = read_i16(
        raw,
        body.checked_add(16).ok_or(Error::Codec("numeric"))?,
      )?;
      (OwnedDatum::Numeric(SqlDecimal::small(coef, scale)), 18)
    }
    TAG_ARRAY => {
      let (payload, used) = read_bytes(raw, body)?;
      let arr = SqlArray::from_raw_bytes(payload.to_vec().into())
        .ok_or(Error::Codec("array is invalid"))?;
      (OwnedDatum::Array(arr), used)
    }
    _ => return Err(Error::Codec("unknown value tag")),
  };
  Ok((value, used + 1))
}

fn put_bytes(out: &mut Vec<u8>, raw: &[u8]) -> Result<()> {
  let len = u32::try_from(raw.len()).map_err(|_| Error::Codec("payload length overflow"))?;
  out.extend_from_slice(&len.to_le_bytes());
  out.extend_from_slice(raw);
  Ok(())
}

fn read_bytes(raw: &[u8], offset: usize) -> Result<(&[u8], usize)> {
  let len = read_u32(raw, offset)? as usize;
  let start = offset
    .checked_add(4)
    .ok_or(Error::Codec("byte offset overflow"))?;
  let end = start
    .checked_add(len)
    .ok_or(Error::Codec("byte length overflow"))?;
  let payload = raw
    .get(start..end)
    .ok_or(Error::Codec("byte payload"))?;
  Ok((
    payload,
    len
      .checked_add(4)
      .ok_or(Error::Codec("byte length overflow"))?,
  ))
}

fn read_u8(raw: &[u8], offset: usize) -> Result<u8> {
  raw.get(offset).copied().ok_or(Error::Codec("u8"))
}

fn read_i8(raw: &[u8], offset: usize) -> Result<i8> {
  read_u8(raw, offset).map(|value| value as i8)
}

fn read_u16(raw: &[u8], offset: usize) -> Result<u16> {
  array::<2>(raw, offset).map(u16::from_le_bytes)
}

fn read_i16(raw: &[u8], offset: usize) -> Result<i16> {
  array::<2>(raw, offset).map(i16::from_le_bytes)
}

fn read_u32(raw: &[u8], offset: usize) -> Result<u32> {
  array::<4>(raw, offset).map(u32::from_le_bytes)
}

fn read_i32(raw: &[u8], offset: usize) -> Result<i32> {
  array::<4>(raw, offset).map(i32::from_le_bytes)
}

fn read_u64(raw: &[u8], offset: usize) -> Result<u64> {
  array::<8>(raw, offset).map(u64::from_le_bytes)
}

fn read_i64(raw: &[u8], offset: usize) -> Result<i64> {
  array::<8>(raw, offset).map(i64::from_le_bytes)
}

fn read_u128(raw: &[u8], offset: usize) -> Result<u128> {
  array::<16>(raw, offset).map(u128::from_le_bytes)
}

fn read_i128(raw: &[u8], offset: usize) -> Result<i128> {
  array::<16>(raw, offset).map(i128::from_le_bytes)
}

fn array<const N: usize>(raw: &[u8], offset: usize) -> Result<[u8; N]> {
  let end = offset
    .checked_add(N)
    .ok_or(Error::Codec("fixed field offset overflow"))?;
  raw
    .get(offset..end)
    .and_then(|slice| <[u8; N]>::try_from(slice).ok())
    .ok_or(Error::Codec("fixed field"))
}

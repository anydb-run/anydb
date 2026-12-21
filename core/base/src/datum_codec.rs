//! Single binary value codec shared by catalog metadata, executor spill runs
//! and trigger spill segments.
//!
//! The wire layout is a one-byte tag followed by big-endian integer fields and
//! `u32`-length-prefixed variable payloads via [`WireWriter`] and
//! [`WireReader`], matching the persisted catalog metadata format verbatim.
//! Vectors reject non-finite elements on both encode and decode.

use core::mem;

use bigdecimal::{
  BigDecimal,
  num_bigint::{BigInt, Sign},
};
use jiff::Timestamp;
use uuid::Uuid;

use crate::{
  array::SqlArray,
  datum::{Datum, OwnedDatum, SqlInterval},
  error::{Error, Result},
  json::JsonbDoc,
  numeric::{MAX_SMALL_SCALE, SqlDecimal},
  wire::{WireReader, WireWriter},
};

const TAG_NULL: u8 = 0;
const TAG_BOOL: u8 = 1;
const TAG_I8: u8 = 2;
const TAG_U8: u8 = 3;
const TAG_I16: u8 = 4;
const TAG_U16: u8 = 5;
const TAG_I32: u8 = 6;
const TAG_U32: u8 = 7;
const TAG_I64: u8 = 8;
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

const NUMERIC_NAN: u8 = 0;
const NUMERIC_INF: u8 = 1;
const NUMERIC_NEG_INF: u8 = 2;
const NUMERIC_SMALL: u8 = 3;
const NUMERIC_BIG: u8 = 4;

const SIGN_ZERO: u8 = 0;
const SIGN_MINUS: u8 = 1;
const SIGN_PLUS: u8 = 2;

/// Appends one tagged binary datum to `out`.
pub fn encode_datum(value: Datum<'_>, out: &mut Vec<u8>) -> Result<()> {
  let mut w = WireWriter {
    buf: mem::take(out),
  };
  let result = encode_datum_wire(value, &mut w);
  *out = w.buf;
  result
}

/// Encodes one tagged binary datum directly into a [`WireWriter`].
fn encode_datum_wire(value: Datum<'_>, w: &mut WireWriter) -> Result<()> {
  match value {
    Datum::Null => w.u8(TAG_NULL),
    Datum::Bool(v) => {
      w.u8(TAG_BOOL);
      w.u8(u8::from(v));
    }
    Datum::Int1(v) => {
      w.u8(TAG_I8);
      w.u8(v as u8);
    }
    Datum::Uint1(v) => {
      w.u8(TAG_U8);
      w.u8(v);
    }
    Datum::Int2(v) => {
      w.u8(TAG_I16);
      w.i32(i32::from(v));
    }
    Datum::Uint2(v) => {
      w.u8(TAG_U16);
      w.u32(u32::from(v));
    }
    Datum::Int4(v) => {
      w.u8(TAG_I32);
      w.i32(v);
    }
    Datum::Uint4(v) => {
      w.u8(TAG_U32);
      w.u32(v);
    }
    Datum::Int8(v) => {
      w.u8(TAG_I64);
      w.i64(v);
    }
    Datum::Uint8(v) => {
      w.u8(TAG_U64);
      w.u64(v);
    }
    Datum::Int128(v) => {
      w.u8(TAG_I128);
      w.i128(v.get());
    }
    Datum::Uint128(v) => {
      w.u8(TAG_U128);
      w.u128(v.get());
    }
    Datum::Float4(v) => {
      w.u8(TAG_F32);
      w.f32(v);
    }
    Datum::Float8(v) => {
      w.u8(TAG_F64);
      w.u64(v.to_bits());
    }
    Datum::Text(v) => {
      w.u8(TAG_TEXT);
      w.text(v)?;
    }
    Datum::Bytea(v) => {
      w.u8(TAG_BYTEA);
      w.raw(v)?;
    }
    Datum::Uuid(v) => {
      w.u8(TAG_UUID);
      w.buf.extend_from_slice(v.as_bytes());
    }
    Datum::Timestamp(v) => {
      w.u8(TAG_TIMESTAMP);
      w.i64(v.as_microsecond());
    }
    Datum::Date(v) => {
      w.u8(TAG_DATE);
      w.i32(v);
    }
    Datum::Time(v) => {
      w.u8(TAG_TIME);
      w.i64(v);
    }
    Datum::TimeTz(v, offset) => {
      w.u8(TAG_TIMETZ);
      w.i64(v);
      w.i32(offset);
    }
    Datum::Interval(v) => {
      w.u8(TAG_INTERVAL);
      w.i32(v.month);
      w.i32(v.day);
      w.i64(v.micro);
    }
    Datum::Vector(v) => {
      if v.iter().any(|element| !element.is_finite()) {
        return Err(Error::NumericNotFinite);
      }
      w.u8(TAG_VECTOR);
      let count = u32::try_from(v.len()).map_err(|_| Error::Codec("vector length overflow"))?;
      w.u32(count);
      for element in v {
        w.f32(*element);
      }
    }
    Datum::Oid(v) => {
      w.u8(TAG_OID);
      w.u32(v);
    }
    Datum::Jsonb(v) => {
      w.u8(TAG_JSONB);
      w.raw(v.as_bytes())?;
    }
    Datum::Inet(v) => {
      w.u8(TAG_INET);
      w.display(v)?;
    }
    Datum::Numeric(v) => {
      w.u8(TAG_NUMERIC);
      match v {
        SqlDecimal::NaN => w.u8(NUMERIC_NAN),
        SqlDecimal::Infinity => w.u8(NUMERIC_INF),
        SqlDecimal::NegInfinity => w.u8(NUMERIC_NEG_INF),
        SqlDecimal::Small(small) => {
          w.u8(NUMERIC_SMALL);
          w.i128(small.coef());
          w.i16(small.scale());
        }
        SqlDecimal::Big(big) => {
          let (unscaled, scale) = big.as_bigint_and_exponent();
          let (sign, mag) = unscaled.to_bytes_be();
          let sign_byte = match sign {
            Sign::NoSign => SIGN_ZERO,
            Sign::Minus => SIGN_MINUS,
            Sign::Plus => SIGN_PLUS,
          };
          w.u8(NUMERIC_BIG);
          w.u8(sign_byte);
          w.i64(scale);
          w.raw(&mag)?;
        }
      }
    }
    Datum::Array(v) => {
      w.u8(TAG_ARRAY);
      w.raw(v.as_bytes())?;
    }
  }
  Ok(())
}

/// Decodes one tagged binary datum starting at `offset`, returning the value
/// and the number of consumed bytes.
pub fn decode_datum(raw: &[u8], offset: usize) -> Result<(OwnedDatum, usize)> {
  let slice = raw.get(offset..).ok_or(Error::Codec("value tag"))?;
  let mut r = WireReader::new(slice);
  let value = decode_datum_wire(&mut r)?;
  let used = slice.len().saturating_sub(r.remaining());
  Ok((value, used))
}

/// Decodes one tagged binary datum from a [`WireReader`].
fn decode_datum_wire(r: &mut WireReader<'_>) -> Result<OwnedDatum> {
  let tag = r.u8().map_err(|_| Error::Codec("value tag"))?;
  Ok(match tag {
    TAG_NULL => OwnedDatum::Null,
    TAG_BOOL => OwnedDatum::Bool(r.bool().map_err(|_| Error::Codec("bool"))?),
    TAG_I8 => OwnedDatum::Int1(r.u8()? as i8),
    TAG_U8 => OwnedDatum::Uint1(r.u8()?),
    TAG_I16 => OwnedDatum::Int2(i16::try_from(r.i32()?).map_err(|_| Error::Codec("i16"))?),
    TAG_U16 => OwnedDatum::Uint2(u16::try_from(r.u32()?).map_err(|_| Error::Codec("u16"))?),
    TAG_I32 => OwnedDatum::Int4(r.i32()?),
    TAG_U32 => OwnedDatum::Uint4(r.u32()?),
    TAG_I64 => OwnedDatum::Int8(r.i64()?),
    TAG_U64 => OwnedDatum::Uint8(r.u64()?),
    TAG_I128 => OwnedDatum::Int128(r.i128()?.into()),
    TAG_U128 => OwnedDatum::Uint128(r.u128()?.into()),
    TAG_F32 => OwnedDatum::Float4(r.f32()?),
    TAG_F64 => OwnedDatum::Float8(f64::from_bits(r.u64()?)),
    TAG_TEXT => {
      let text = r.str_ref().map_err(|_| Error::Codec("text is not UTF-8"))?;
      OwnedDatum::Text(text.to_owned().into())
    }
    TAG_BYTEA => OwnedDatum::Bytea(r.raw()?.to_vec().into()),
    TAG_UUID => {
      let raw_uuid = r.take(16).map_err(|_| Error::Codec("uuid"))?;
      let buf: [u8; 16] = raw_uuid.try_into().map_err(|_| Error::Codec("uuid"))?;
      OwnedDatum::Uuid(Uuid::from_bytes(buf))
    }
    TAG_TIMESTAMP => {
      let micro = r.i64()?;
      let value = Timestamp::from_microsecond(micro).map_err(|_| Error::Codec("timestamp"))?;
      OwnedDatum::Timestamp(value)
    }
    TAG_DATE => OwnedDatum::Date(r.i32()?),
    TAG_TIME => OwnedDatum::Time(r.i64()?),
    TAG_TIMETZ => OwnedDatum::TimeTz(r.i64()?, r.i32()?),
    TAG_INTERVAL => OwnedDatum::Interval(SqlInterval {
      month: r.i32()?,
      day: r.i32()?,
      micro: r.i64()?,
    }),
    TAG_VECTOR => {
      let count = r
        .u32()
        .map_err(|_| Error::Codec("malformed vector payload"))? as usize;
      let byte_len = count
        .checked_mul(4)
        .ok_or(Error::Codec("malformed vector payload"))?;
      let payload = r
        .take(byte_len)
        .map_err(|_| Error::Codec("malformed vector payload"))?;
      let mut vector = Vec::with_capacity(count);
      for chunk in payload.as_chunks::<4>().0 {
        let element = f32::from_le_bytes(*chunk);
        if !element.is_finite() {
          return Err(Error::Codec("vector element is not finite"));
        }
        vector.push(element);
      }
      OwnedDatum::Vector(vector)
    }
    TAG_OID => OwnedDatum::Oid(r.u32()?),
    TAG_JSONB => {
      let doc = JsonbDoc::from_vec(r.raw()?.to_vec()).ok_or(Error::Codec("jsonb"))?;
      OwnedDatum::Jsonb(doc)
    }
    TAG_INET => {
      let text = r.str_ref().map_err(|_| Error::Codec("inet is not UTF-8"))?;
      let net = text.parse().map_err(|_| Error::Codec("inet is invalid"))?;
      OwnedDatum::Inet(net)
    }
    TAG_NUMERIC => {
      let kind = r.u8().map_err(|_| Error::Codec("numeric kind"))?;
      let num = match kind {
        NUMERIC_NAN => SqlDecimal::NaN,
        NUMERIC_INF => SqlDecimal::Infinity,
        NUMERIC_NEG_INF => SqlDecimal::NegInfinity,
        NUMERIC_SMALL => {
          let coef = r.i128()?;
          let scale = r.i16()?;
          if !(0..=MAX_SMALL_SCALE).contains(&scale) {
            return Err(Error::Codec("numeric small scale is invalid"));
          }
          SqlDecimal::small(coef, scale)
        }
        NUMERIC_BIG => {
          let sign = match r.u8().map_err(|_| Error::Codec("numeric sign"))? {
            SIGN_ZERO => Sign::NoSign,
            SIGN_MINUS => Sign::Minus,
            SIGN_PLUS => Sign::Plus,
            _ => return Err(Error::Codec("numeric sign is invalid")),
          };
          let scale = r.i64()?;
          let mag = r.raw()?;
          let unscaled = BigInt::from_bytes_be(sign, mag);
          SqlDecimal::finite(BigDecimal::new(unscaled, scale))
        }
        _ => return Err(Error::Codec("unknown numeric kind")),
      };
      OwnedDatum::Numeric(num)
    }
    TAG_ARRAY => {
      let arr = SqlArray::from_raw_bytes(r.raw()?.to_vec().into())
        .ok_or(Error::Codec("array is invalid"))?;
      OwnedDatum::Array(arr)
    }
    _ => return Err(Error::Codec("unknown value tag")),
  })
}

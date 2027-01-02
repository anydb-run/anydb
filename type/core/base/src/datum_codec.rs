//! Compact tagged binary codec shared by catalog metadata, executor spill runs
//! and trigger spill segments.
//!
//! The layout is a one-byte tag plus the payload:
//!
//! - fixed-width fields are little-endian across every scalar, float and
//!   vector element;
//! - variable payloads (`text`, `bytea`, `jsonb`, `array`, vector element
//!   count and the `numeric` magnitude) carry a canonical unsigned LEB128
//!   varint length prefix, so short values pay a single header byte;
//! - `inet` stores `family (1B) + prefix (1B) + address (4B or 16B)` instead of
//!   its text form;
//! - inline `numeric` stores `scale (1B) + zigzag 128-bit LEB128 coefficient`,
//!   removing the fixed 18-byte tail of the previous layout.
//!
//! Encoding a vector is atomic: a non-finite element rolls `out` back to its
//! previous length. Vectors reject non-finite elements on decode as well.

use core::{
  mem::{size_of, size_of_val},
  str,
};

use anydb_hash::{Hash16, Hash32};
use anydb_spi_type::{OwnedBit, OwnedTsQuery, OwnedTsVector};
use bigdecimal::{
  BigDecimal,
  num_bigint::{BigInt, Sign},
};
use byte_varint::{
  decode_var_i64, decode_var_i128, decode_var_u64, push_var_i64, push_var_i128, push_var_u64,
};
use jiff::Timestamp;
use uuid::Uuid;

use crate::{
  array::SqlArray,
  datum::{Datum, OwnedDatum, SqlInterval, decode_inet_bytes, encode_inet_bytes},
  error::{Error, Result},
  json::JsonbDoc,
  numeric::{MAX_FRACTION_DIGIT_LEN, MAX_INTEGER_DIGIT_LEN, MAX_SMALL_SCALE, SqlDecimal},
};

const MAX_NUMERIC_BIG_MAG_BYTES: usize = 64 * 1024;

#[inline]
const fn normalize_f32(value: f32) -> f32 {
  let bits = value.to_bits();
  let abs_bits = bits & 0x7FFF_FFFF;
  if abs_bits > 0x7F80_0000 {
    f32::NAN
  } else if abs_bits == 0 {
    0.0
  } else {
    value
  }
}

#[inline]
const fn normalize_f64(value: f64) -> f64 {
  let bits = value.to_bits();
  let abs_bits = bits & 0x7FFF_FFFF_FFFF_FFFF;
  if abs_bits > 0x7FF0_0000_0000_0000 {
    f64::NAN
  } else if abs_bits == 0 {
    0.0
  } else {
    value
  }
}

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
const TAG_MACADDR: u8 = 28;
const TAG_MACADDR8: u8 = 29;
const TAG_BIT: u8 = 30;
const TAG_TSVECTOR: u8 = 31;
const TAG_TSQUERY: u8 = 32;
const TAG_HASH16: u8 = 33;
const TAG_HASH32: u8 = 34;

const NUMERIC_NAN: u8 = 0;
const NUMERIC_INF: u8 = 1;
const NUMERIC_NEG_INF: u8 = 2;
const NUMERIC_SMALL: u8 = 3;
const NUMERIC_BIG: u8 = 4;

const SIGN_ZERO: u8 = 0;
const SIGN_MINUS: u8 = 1;
const SIGN_PLUS: u8 = 2;

/// Address family byte for an IPv4 `inet`.
const INET_FAMILY_V4: u8 = 4;
/// Address family byte for an IPv6 `inet`.
const INET_FAMILY_V6: u8 = 6;

/// Element count of one stack block staging vector bytes.
const VECTOR_BLOCK_ELEM_CNT: usize = 16;
/// Byte size of one staged vector block (`f32` is four bytes).
const VECTOR_BLOCK_BYTE_LEN: usize = VECTOR_BLOCK_ELEM_CNT * size_of::<f32>();

/// Error text shared by every malformed length or coefficient varint.
const VARINT_INVALID: &str = "varint is invalid";
/// Error text shared by every payload cut short before its declared end.
const VALUE_TRUNCATED: &str = "value truncated";

/// Appends a varint length prefix followed by `raw`.
#[inline]
fn push_bytes(out: &mut Vec<u8>, raw: &[u8]) {
  push_var_u64(out, raw.len() as u64);
  out.extend_from_slice(raw);
}

/// Appends one tagged binary datum to `out`.
///
/// A non-finite vector element leaves `out` unchanged, returning
/// [`Error::NumericNotFinite`].
pub fn encode_datum(value: Datum<'_>, out: &mut Vec<u8>) -> Result<()> {
  match value {
    Datum::Null => out.push(TAG_NULL),
    Datum::Bool(v) => {
      out.push(TAG_BOOL);
      out.push(u8::from(v));
    }
    Datum::Int1(v) => {
      out.push(TAG_I8);
      out.push(v.to_le_bytes()[0]);
    }
    Datum::Uint1(v) => {
      out.push(TAG_U8);
      out.push(v);
    }
    Datum::Int2(v) => {
      out.push(TAG_I16);
      out.extend_from_slice(&v.to_le_bytes());
    }
    Datum::Uint2(v) => {
      out.push(TAG_U16);
      out.extend_from_slice(&v.to_le_bytes());
    }
    Datum::Int4(v) => {
      out.push(TAG_I32);
      out.extend_from_slice(&v.to_le_bytes());
    }
    Datum::Uint4(v) => {
      out.push(TAG_U32);
      out.extend_from_slice(&v.to_le_bytes());
    }
    Datum::Int8(v) => {
      out.push(TAG_I64);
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
      out.extend_from_slice(&normalize_f32(v).to_le_bytes());
    }
    Datum::Float8(v) => {
      out.push(TAG_F64);
      out.extend_from_slice(&normalize_f64(v).to_bits().to_le_bytes());
    }
    Datum::Text(v) => {
      out.push(TAG_TEXT);
      push_bytes(out, v.as_bytes());
    }
    Datum::Bytea(v) => {
      out.push(TAG_BYTEA);
      push_bytes(out, v);
    }
    Datum::Uuid(v) => {
      out.push(TAG_UUID);
      out.extend_from_slice(v.as_bytes());
    }
    Datum::Hash16(v) => {
      out.push(TAG_HASH16);
      out.extend_from_slice(v.as_bytes());
    }
    Datum::Hash32(v) => {
      out.push(TAG_HASH32);
      out.extend_from_slice(v);
    }
    Datum::Timestamp(v) => {
      out.push(TAG_TIMESTAMP);
      out.extend_from_slice(&v.as_microsecond().to_le_bytes());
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
    Datum::Vector(v) => encode_vector(v, out)?,
    Datum::Oid(v) => {
      out.push(TAG_OID);
      out.extend_from_slice(&v.to_le_bytes());
    }
    Datum::Jsonb(v) => {
      out.push(TAG_JSONB);
      push_bytes(out, v.as_bytes());
    }
    Datum::Inet(v) => {
      out.push(TAG_INET);
      encode_inet_bytes(v, out);
    }
    Datum::Numeric(v) => encode_numeric(v, out),
    Datum::Array(v) => {
      out.push(TAG_ARRAY);
      push_bytes(out, v.as_bytes());
    }
    Datum::MacAddr(v) => {
      out.push(TAG_MACADDR);
      out.extend_from_slice(&v);
    }
    Datum::MacAddr8(v) => {
      out.push(TAG_MACADDR8);
      out.extend_from_slice(&v);
    }
    Datum::Bit(v) => {
      out.push(TAG_BIT);
      push_bytes(out, v.as_bytes());
    }
    Datum::TsVector(v) => {
      out.push(TAG_TSVECTOR);
      push_bytes(out, v.as_bytes());
    }
    Datum::TsQuery(v) => {
      out.push(TAG_TSQUERY);
      push_bytes(out, v.as_bytes());
    }
  }
  Ok(())
}

/// Appends one tagged vector, staging sixteen elements per stack block.
///
/// The whole datum rolls back when any element is not finite, so `out` never
/// keeps a half-written payload.
fn encode_vector(value: &[f32], out: &mut Vec<u8>) -> Result<()> {
  let start = out.len();
  out.push(TAG_VECTOR);
  push_var_u64(out, value.len() as u64);
  out.reserve(value.len().saturating_mul(size_of::<f32>()));
  for block in value.chunks(VECTOR_BLOCK_ELEM_CNT) {
    let mut raw = [0_u8; VECTOR_BLOCK_BYTE_LEN];
    for (slot, element) in block.iter().enumerate() {
      if !element.is_finite() {
        out.truncate(start);
        return Err(Error::NumericNotFinite);
      }
      let offset = slot * size_of::<f32>();
      raw[offset..offset + size_of::<f32>()].copy_from_slice(&element.to_le_bytes());
    }
    out.extend_from_slice(&raw[..size_of_val(block)]);
  }
  Ok(())
}

/// Appends one tagged `numeric` datum to `out`.
fn encode_numeric(value: &SqlDecimal, out: &mut Vec<u8>) {
  out.push(TAG_NUMERIC);
  encode_numeric_payload(value, out);
}

/// Appends the compact scientific-notation `numeric` payload without a leading `TAG_NUMERIC`.
pub fn encode_numeric_payload(value: &SqlDecimal, out: &mut Vec<u8>) {
  match value {
    SqlDecimal::NaN => out.push(NUMERIC_NAN),
    SqlDecimal::Infinity => out.push(NUMERIC_INF),
    SqlDecimal::NegInfinity => out.push(NUMERIC_NEG_INF),
    SqlDecimal::Small(small) => {
      out.push(NUMERIC_SMALL);
      // `SmallDecimal` keeps its scale inside `0..=MAX_SMALL_SCALE`.
      out.push(small.scale() as u8);
      push_var_i128(out, small.coef());
    }
    SqlDecimal::Big(big) => {
      let (unscaled, scale) = big.as_bigint_and_exponent();
      let (sign, mag) = unscaled.to_bytes_be();
      let sign_byte = match sign {
        Sign::NoSign => SIGN_ZERO,
        Sign::Minus => SIGN_MINUS,
        Sign::Plus => SIGN_PLUS,
      };
      out.push(NUMERIC_BIG);
      out.push(sign_byte);
      push_var_i64(out, scale);
      push_bytes(out, &mag);
    }
  }
}

/// Decodes one compact scientific-notation `numeric` payload without a leading `TAG_NUMERIC`.
pub fn decode_numeric_payload(raw: &[u8]) -> Result<(SqlDecimal, usize)> {
  let mut cursor = Cursor::new(raw);
  let value = decode_numeric_body(&mut cursor)?;
  Ok((value, cursor.pos))
}

fn decode_numeric_body(c: &mut Cursor<'_>) -> Result<SqlDecimal> {
  let kind = c.u8().map_err(|_| Error::Codec("numeric kind"))?;
  Ok(match kind {
    NUMERIC_NAN => SqlDecimal::NaN,
    NUMERIC_INF => SqlDecimal::Infinity,
    NUMERIC_NEG_INF => SqlDecimal::NegInfinity,
    NUMERIC_SMALL => {
      let scale = i16::from(c.u8().map_err(|_| Error::Codec("numeric small scale"))?);
      if scale > MAX_SMALL_SCALE {
        return Err(Error::Codec("numeric small scale is invalid"));
      }
      let coef = c
        .var_i128()
        .map_err(|_| Error::Codec("numeric small coefficient"))?;
      SqlDecimal::small(coef, scale)
    }
    NUMERIC_BIG => {
      let sign = match c.u8().map_err(|_| Error::Codec("numeric sign"))? {
        SIGN_ZERO => Sign::NoSign,
        SIGN_MINUS => Sign::Minus,
        SIGN_PLUS => Sign::Plus,
        _ => return Err(Error::Codec("numeric sign is invalid")),
      };
      let scale = c.var_i64().map_err(|_| Error::Codec("numeric scale"))?;
      let Ok(max_scale) = i64::try_from(MAX_FRACTION_DIGIT_LEN) else {
        return Err(Error::Codec("numeric scale limit out of range"));
      };
      let Ok(max_int_digits) = i64::try_from(MAX_INTEGER_DIGIT_LEN) else {
        return Err(Error::Codec("numeric precision limit out of range"));
      };
      let min_scale = -max_int_digits;
      if scale > max_scale || scale < min_scale {
        return Err(Error::Codec("numeric scale out of range"));
      }
      let mag = c.bytes().map_err(|_| Error::Codec("numeric magnitude"))?;
      if mag.len() > MAX_NUMERIC_BIG_MAG_BYTES {
        return Err(Error::Codec("numeric magnitude out of range"));
      }
      match sign {
        Sign::NoSign if !mag.is_empty() => {
          return Err(Error::Codec("numeric zero sign with non-empty magnitude"));
        }
        Sign::Minus | Sign::Plus if mag.is_empty() || mag[0] == 0 => {
          return Err(Error::Codec("numeric magnitude is non-canonical"));
        }
        _ => {}
      }
      let approx_min_digits = (mag.len().saturating_sub(1) * 2408) / 1000;
      let Ok(approx_min_digits_i64) = i64::try_from(approx_min_digits) else {
        return Err(Error::Codec("numeric precision out of range"));
      };
      if approx_min_digits_i64.saturating_sub(scale) > max_int_digits {
        return Err(Error::Codec("numeric precision out of range"));
      }
      let unscaled = BigInt::from_bytes_be(sign, mag);
      let out = SqlDecimal::finite(BigDecimal::new(unscaled, scale));
      if out.is_small() {
        return Err(Error::Codec("non-canonical big numeric"));
      }
      out
    }
    _ => return Err(Error::Codec("unknown numeric kind")),
  })
}

/// Decodes one tagged binary datum starting at `offset`, returning the value
/// and the number of consumed bytes.
pub fn decode_datum(raw: &[u8], offset: usize) -> Result<(OwnedDatum, usize)> {
  let slice = raw.get(offset..).ok_or(Error::Codec("value tag"))?;
  let mut cursor = Cursor::new(slice);
  let value = decode_value(&mut cursor)?;
  Ok((value, cursor.pos))
}

/// Bounds-checked slice cursor over the remaining encoded bytes.
struct Cursor<'a> {
  raw: &'a [u8],
  pos: usize,
}

impl<'a> Cursor<'a> {
  /// Starts reading at the first byte of `raw`.
  #[inline]
  const fn new(raw: &'a [u8]) -> Self {
    Self { raw, pos: 0 }
  }

  /// Unread suffix of the input.
  #[inline]
  fn rest(&self) -> &'a [u8] {
    self.raw.get(self.pos..).unwrap_or_default()
  }

  /// Consumes exactly `len` bytes, rejecting a payload longer than the input.
  #[inline]
  fn take(&mut self, len: usize) -> Result<&'a [u8]> {
    let end = self
      .pos
      .checked_add(len)
      .ok_or(Error::Codec(VALUE_TRUNCATED))?;
    let raw = self
      .raw
      .get(self.pos..end)
      .ok_or(Error::Codec(VALUE_TRUNCATED))?;
    self.pos = end;
    Ok(raw)
  }

  /// Consumes one fixed-size byte array.
  #[inline]
  fn array<const N: usize>(&mut self) -> Result<[u8; N]> {
    let raw = self.take(N)?;
    let mut buf = [0_u8; N];
    buf.copy_from_slice(raw);
    Ok(buf)
  }

  /// Consumes one byte.
  #[inline]
  fn u8(&mut self) -> Result<u8> {
    self.array::<1>().map(|[byte]| byte)
  }

  /// Consumes one canonical unsigned LEB128 varint.
  #[inline]
  fn var_u64(&mut self) -> Result<u64> {
    let (value, used) = decode_var_u64(self.rest()).map_err(|_| Error::Codec(VARINT_INVALID))?;
    self.pos += used;
    Ok(value)
  }

  /// Consumes one canonical zigzag signed LEB128 varint.
  #[inline]
  fn var_i64(&mut self) -> Result<i64> {
    let (value, used) = decode_var_i64(self.rest()).map_err(|_| Error::Codec(VARINT_INVALID))?;
    self.pos += used;
    Ok(value)
  }

  /// Consumes one canonical zigzag 128-bit LEB128 varint.
  #[inline]
  fn var_i128(&mut self) -> Result<i128> {
    let (value, used) = decode_var_i128(self.rest()).map_err(|_| Error::Codec(VARINT_INVALID))?;
    self.pos += used;
    Ok(value)
  }

  /// Consumes one varint length prefix as a platform index.
  #[inline]
  fn var_len(&mut self) -> Result<usize> {
    let len = self.var_u64()?;
    usize::try_from(len).map_err(|_| Error::Codec(VARINT_INVALID))
  }

  /// Consumes a varint-length-prefixed byte payload.
  ///
  /// The length is bounds-checked against the remaining input before any
  /// buffer is allocated, so a huge prefix cannot force a huge allocation.
  #[inline]
  fn bytes(&mut self) -> Result<&'a [u8]> {
    let len = self.var_len()?;
    self.take(len)
  }
}

/// Decodes one tagged datum body from `c`.
fn decode_value(c: &mut Cursor<'_>) -> Result<OwnedDatum> {
  let tag = c.u8().map_err(|_| Error::Codec("value tag"))?;
  Ok(match tag {
    TAG_NULL => OwnedDatum::Null,
    TAG_BOOL => OwnedDatum::Bool(match c.u8()? {
      0 => false,
      1 => true,
      _ => return Err(Error::Codec("bool")),
    }),
    TAG_I8 => OwnedDatum::Int1(c.u8()? as i8),
    TAG_U8 => OwnedDatum::Uint1(c.u8()?),
    TAG_I16 => OwnedDatum::Int2(i16::from_le_bytes(c.array::<2>()?)),
    TAG_U16 => OwnedDatum::Uint2(u16::from_le_bytes(c.array::<2>()?)),
    TAG_I32 => OwnedDatum::Int4(i32::from_le_bytes(c.array::<4>()?)),
    TAG_U32 => OwnedDatum::Uint4(u32::from_le_bytes(c.array::<4>()?)),
    TAG_I64 => OwnedDatum::Int8(i64::from_le_bytes(c.array::<8>()?)),
    TAG_U64 => OwnedDatum::Uint8(u64::from_le_bytes(c.array::<8>()?)),
    TAG_I128 => OwnedDatum::Int128(i128::from_le_bytes(c.array::<16>()?).into()),
    TAG_U128 => OwnedDatum::Uint128(u128::from_le_bytes(c.array::<16>()?).into()),
    TAG_F32 => OwnedDatum::Float4(normalize_f32(f32::from_le_bytes(c.array::<4>()?))),
    TAG_F64 => OwnedDatum::Float8(normalize_f64(f64::from_bits(u64::from_le_bytes(
      c.array::<8>()?,
    )))),
    TAG_TEXT => {
      let text = str::from_utf8(c.bytes()?).map_err(|_| Error::Codec("text is not UTF-8"))?;
      OwnedDatum::Text(text.to_owned().into())
    }
    TAG_BYTEA => OwnedDatum::Bytea(c.bytes()?.to_vec().into()),
    TAG_UUID => OwnedDatum::Uuid(Uuid::from_bytes(c.array::<16>()?)),
    TAG_HASH16 => OwnedDatum::Hash16(Hash16::new(c.array::<16>()?)),
    TAG_HASH32 => OwnedDatum::Hash32(Box::new(Hash32::new(c.array::<32>()?))),
    TAG_TIMESTAMP => {
      let micro = i64::from_le_bytes(c.array::<8>()?);
      let value = Timestamp::from_microsecond(micro).map_err(|_| Error::Codec("timestamp"))?;
      OwnedDatum::Timestamp(value)
    }
    TAG_DATE => OwnedDatum::Date(i32::from_le_bytes(c.array::<4>()?)),
    TAG_TIME => OwnedDatum::Time(i64::from_le_bytes(c.array::<8>()?)),
    TAG_TIMETZ => OwnedDatum::TimeTz(
      i64::from_le_bytes(c.array::<8>()?),
      i32::from_le_bytes(c.array::<4>()?),
    ),
    TAG_INTERVAL => OwnedDatum::Interval(SqlInterval {
      month: i32::from_le_bytes(c.array::<4>()?),
      day: i32::from_le_bytes(c.array::<4>()?),
      micro: i64::from_le_bytes(c.array::<8>()?),
    }),
    TAG_VECTOR => {
      let count = c
        .var_len()
        .map_err(|_| Error::Codec("malformed vector payload"))?;
      let byte_len = count
        .checked_mul(size_of::<f32>())
        .ok_or(Error::Codec("malformed vector payload"))?;
      let payload = c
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
    TAG_OID => OwnedDatum::Oid(u32::from_le_bytes(c.array::<4>()?)),
    TAG_JSONB => {
      let doc = JsonbDoc::from_vec(c.bytes()?.to_vec()).ok_or(Error::Codec("jsonb"))?;
      OwnedDatum::Jsonb(doc)
    }
    TAG_INET => {
      let family = c.u8().map_err(|_| Error::Codec("inet family"))?;
      let prefix = c.u8().map_err(|_| Error::Codec("inet prefix"))?;
      let len = match family {
        INET_FAMILY_V4 => 6,
        INET_FAMILY_V6 => 18,
        _ => return Err(Error::Codec("unknown inet family")),
      };
      let mut raw = [0_u8; 18];
      raw[0] = family;
      raw[1] = prefix;
      raw[2..len].copy_from_slice(c.take(len - 2).map_err(|_| Error::Codec("inet address"))?);
      let net = decode_inet_bytes(&raw[..len]).ok_or(Error::Codec("inet prefix is invalid"))?;
      OwnedDatum::Inet(net)
    }
    TAG_NUMERIC => OwnedDatum::Numeric(decode_numeric_body(c)?),
    TAG_ARRAY => {
      let arr = SqlArray::from_raw_bytes(c.bytes()?.to_vec().into())
        .ok_or(Error::Codec("array is invalid"))?;
      OwnedDatum::Array(arr)
    }
    TAG_MACADDR => OwnedDatum::MacAddr(c.array::<6>()?),
    TAG_MACADDR8 => OwnedDatum::MacAddr8(c.array::<8>()?),
    TAG_BIT => {
      let bit = OwnedBit::from_wire(c.bytes()?.to_vec().into_boxed_slice())
        .map_err(|_| Error::Codec("bit is invalid"))?;
      OwnedDatum::Bit(bit)
    }
    TAG_TSVECTOR => {
      let value = OwnedTsVector::from_wire(c.bytes()?.to_vec().into_boxed_slice())
        .map_err(|_| Error::Codec("tsvector is invalid"))?;
      OwnedDatum::TsVector(value)
    }
    TAG_TSQUERY => {
      let value = OwnedTsQuery::from_wire(c.bytes()?.to_vec().into_boxed_slice())
        .map_err(|_| Error::Codec("tsquery is invalid"))?;
      OwnedDatum::TsQuery(value)
    }
    _ => return Err(Error::Codec("unknown value tag")),
  })
}

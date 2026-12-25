//! Deterministic binary row, order-preserving index key, and FTS codecs for mocks.

use anydb_spi_rel::{RelErr, RelResult, decode_spi_row, encode_spi_row};
pub(crate) use anydb_spi_rel::{extract_key_li, has_null_datum, has_null_owned, tokenize_text};
use anydb_spi_type::{ColId, Datum, InetAddr, OwnedDatum};

const KEY_TAG_NULL: u8 = 0;
const KEY_TAG_BOOL: u8 = 1;
const KEY_TAG_INT1: u8 = 2;
const KEY_TAG_UINT1: u8 = 3;
const KEY_TAG_INT2: u8 = 4;
const KEY_TAG_UINT2: u8 = 5;
const KEY_TAG_INT4: u8 = 6;
const KEY_TAG_UINT4: u8 = 7;
const KEY_TAG_INT8: u8 = 8;
const KEY_TAG_UINT8: u8 = 9;
const KEY_TAG_INT128: u8 = 10;
const KEY_TAG_UINT128: u8 = 11;
const KEY_TAG_FLOAT4: u8 = 12;
const KEY_TAG_FLOAT8: u8 = 13;
const KEY_TAG_TEXT: u8 = 14;
const KEY_TAG_BYTEA: u8 = 15;
const KEY_TAG_UUID: u8 = 16;
const KEY_TAG_TIMESTAMP: u8 = 17;
const KEY_TAG_DATE: u8 = 18;
const KEY_TAG_TIME: u8 = 19;
const KEY_TAG_TIMETZ: u8 = 20;
const KEY_TAG_INTERVAL: u8 = 21;
const KEY_TAG_OID: u8 = 22;
const KEY_TAG_JSONB: u8 = 23;
const KEY_TAG_INET: u8 = 24;
const KEY_TAG_NUMERIC: u8 = 25;
const KEY_TAG_ARRAY: u8 = 26;
const KEY_TAG_VECTOR: u8 = 27;

/// Encodes a list of `(ColId, OwnedDatum)` pairs into a canonical `SROW` buffer.
pub fn encode_row(col_li: &[(ColId, OwnedDatum)]) -> RelResult<Vec<u8>> {
  encode_spi_row(col_li)
}

/// Decodes a canonical `SROW` row, propagating malformed row errors.
pub fn decode_row(raw: &[u8]) -> RelResult<Vec<(ColId, OwnedDatum)>> {
  decode_spi_row(raw)
}

/// Encodes borrowed key datums in deterministic `ordkey`-aligned byte order.
pub fn encode_key_col(col_li: &[Datum<'_>], out: &mut Vec<u8>) {
  for datum in col_li {
    let _ = encode_datum_ord(*datum, out);
  }
}

/// Fallible borrowed key encoding rejecting vector dimensions above `u32::MAX`.
pub(crate) fn try_encode_key_col(col_li: &[Datum<'_>], out: &mut Vec<u8>) -> RelResult<()> {
  for datum in col_li {
    encode_datum_ord(*datum, out)?;
  }
  Ok(())
}

/// Fallible owned key encoding rejecting vector dimensions above `u32::MAX`.
pub(crate) fn try_encode_owned_key_col(col_li: &[OwnedDatum], out: &mut Vec<u8>) -> RelResult<()> {
  for datum in col_li {
    encode_datum_ord(datum.as_datum(), out)?;
  }
  Ok(())
}

fn encode_datum_ord(datum: Datum<'_>, out: &mut Vec<u8>) -> RelResult<()> {
  match datum {
    Datum::Null => out.push(KEY_TAG_NULL),
    Datum::Bool(v) => {
      out.push(KEY_TAG_BOOL);
      out.push(u8::from(v));
    }
    Datum::Int1(v) => {
      out.push(KEY_TAG_INT1);
      out.push((v as u8) ^ 0x80);
    }
    Datum::Uint1(v) => {
      out.push(KEY_TAG_UINT1);
      out.push(v);
    }
    Datum::Int2(v) => {
      out.push(KEY_TAG_INT2);
      out.extend_from_slice(&((v as u16) ^ 0x8000).to_be_bytes());
    }
    Datum::Uint2(v) => {
      out.push(KEY_TAG_UINT2);
      out.extend_from_slice(&v.to_be_bytes());
    }
    Datum::Int4(v) => {
      out.push(KEY_TAG_INT4);
      out.extend_from_slice(&((v as u32) ^ (1u32 << 31)).to_be_bytes());
    }
    Datum::Uint4(v) => {
      out.push(KEY_TAG_UINT4);
      out.extend_from_slice(&v.to_be_bytes());
    }
    Datum::Int8(v) => {
      out.push(KEY_TAG_INT8);
      out.extend_from_slice(&((v as u64) ^ (1u64 << 63)).to_be_bytes());
    }
    Datum::Uint8(v) => {
      out.push(KEY_TAG_UINT8);
      out.extend_from_slice(&v.to_be_bytes());
    }
    Datum::Int128(v) => {
      out.push(KEY_TAG_INT128);
      out.extend_from_slice(&((v.get() as u128) ^ (1u128 << 127)).to_be_bytes());
    }
    Datum::Uint128(v) => {
      out.push(KEY_TAG_UINT128);
      out.extend_from_slice(&v.get().to_be_bytes());
    }
    Datum::Float4(v) => {
      out.push(KEY_TAG_FLOAT4);
      out.extend_from_slice(&ord_f32(v).to_be_bytes());
    }
    Datum::Float8(v) => {
      out.push(KEY_TAG_FLOAT8);
      out.extend_from_slice(&ord_f64(v).to_be_bytes());
    }
    Datum::Text(v) => {
      out.push(KEY_TAG_TEXT);
      push_escaped(out, v.as_bytes());
    }
    Datum::Bytea(v) => {
      out.push(KEY_TAG_BYTEA);
      push_escaped(out, v);
    }
    Datum::Uuid(v) => {
      out.push(KEY_TAG_UUID);
      out.extend_from_slice(&v.0);
    }
    Datum::Timestamp(v) => {
      out.push(KEY_TAG_TIMESTAMP);
      out.extend_from_slice(&((v as u64) ^ (1u64 << 63)).to_be_bytes());
    }
    Datum::Date(v) => {
      out.push(KEY_TAG_DATE);
      out.extend_from_slice(&((v as u32) ^ (1u32 << 31)).to_be_bytes());
    }
    Datum::Time(v) => {
      out.push(KEY_TAG_TIME);
      out.extend_from_slice(&((v as u64) ^ (1u64 << 63)).to_be_bytes());
    }
    Datum::TimeTz(v, off) => {
      out.push(KEY_TAG_TIMETZ);
      out.extend_from_slice(&((v as u64) ^ (1u64 << 63)).to_be_bytes());
      out.extend_from_slice(&((off as u32) ^ (1u32 << 31)).to_be_bytes());
    }
    Datum::Interval(v) => {
      out.push(KEY_TAG_INTERVAL);
      out.extend_from_slice(&((v.month as u32) ^ (1u32 << 31)).to_be_bytes());
      out.extend_from_slice(&((v.day as u32) ^ (1u32 << 31)).to_be_bytes());
      out.extend_from_slice(&((v.micro as u64) ^ (1u64 << 63)).to_be_bytes());
    }
    Datum::Oid(v) => {
      out.push(KEY_TAG_OID);
      out.extend_from_slice(&v.to_be_bytes());
    }
    Datum::Jsonb(v) => {
      out.push(KEY_TAG_JSONB);
      push_escaped(out, v.as_bytes());
    }
    Datum::Inet(v) => {
      out.push(KEY_TAG_INET);
      match v {
        InetAddr::V4 { addr, prefix } => {
          out.push(4);
          out.push(prefix);
          out.extend_from_slice(&addr);
        }
        InetAddr::V6 { addr, prefix } => {
          out.push(6);
          out.push(prefix);
          out.extend_from_slice(&addr);
        }
      }
    }
    Datum::Numeric(v) => {
      out.push(KEY_TAG_NUMERIC);
      push_escaped(out, v.as_bytes());
    }
    Datum::Array(v) => {
      out.push(KEY_TAG_ARRAY);
      push_escaped(out, v.as_bytes());
    }
    Datum::Vector(v) => {
      let dim = u32::try_from(v.len())
        .map_err(|_| RelErr::TypeMismatch(Box::from("vector dimension exceeds u32::MAX")))?;
      out.push(KEY_TAG_VECTOR);
      out.extend_from_slice(&dim.to_be_bytes());
      for &elem in v {
        out.extend_from_slice(&ord_f32(elem).to_be_bytes());
      }
    }
  }
  Ok(())
}

pub(crate) fn push_escaped(out: &mut Vec<u8>, bytes: &[u8]) {
  out.reserve(bytes.len() + 2);
  for &b in bytes {
    if b == 0 {
      out.push(0);
      out.push(0xFF);
    } else {
      out.push(b);
    }
  }
  out.push(0);
  out.push(0);
}

#[inline]
fn ord_f32(v: f32) -> u32 {
  let bits = v.to_bits();
  let mask = ((bits as i32) >> 31) as u32 | (1u32 << 31);
  bits ^ mask
}

#[inline]
fn ord_f64(v: f64) -> u64 {
  let bits = v.to_bits();
  let mask = ((bits as i64) >> 63) as u64 | (1u64 << 63);
  bits ^ mask
}

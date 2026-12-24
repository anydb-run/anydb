//! Deterministic binary row, order-preserving index key, and FTS codecs for mocks.

pub(crate) use anydb_spi_rel::{
  cmp_owned_datum, extract_key_li, has_null_datum, has_null_owned, tokenize_text,
};
use anydb_spi_rel::{
  RelResult, decode_spi_row, encode_spi_row, hash_partition_bucket as spi_hash_partition_bucket,
};
use anydb_spi_type::{ColId, Datum, OwnedDatum};
use ihash::hash64;

const TAG_NULL: u8 = 0;
const TAG_BOOL: u8 = 1;
const TAG_INT1: u8 = 2;
const TAG_INT2: u8 = 3;
const TAG_INT4: u8 = 4;
const TAG_INT8: u8 = 5;
const TAG_UINT8: u8 = 6;
const TAG_FLOAT4: u8 = 7;
const TAG_FLOAT8: u8 = 8;
const TAG_TEXT: u8 = 9;
const TAG_BYTEA: u8 = 10;
const TAG_TIMESTAMP: u8 = 11;
const TAG_DATE: u8 = 12;

/// Encodes a list of `(ColId, OwnedDatum)` pairs into a canonical `SROW` buffer.
pub fn encode_row(col_li: &[(ColId, OwnedDatum)]) -> RelResult<Vec<u8>> {
  encode_spi_row(col_li)
}

/// Decodes a canonical `SROW` row, propagating malformed row errors.
pub fn decode_row(raw: &[u8]) -> RelResult<Vec<(ColId, OwnedDatum)>> {
  decode_spi_row(raw)
}

/// Encodes borrowed key datums in deterministic order-preserving byte order.
pub fn encode_key_col(col_li: &[Datum<'_>], out: &mut Vec<u8>) {
  for datum in col_li {
    encode_datum_ord(*datum, out);
  }
}

/// Encodes owned key datums in deterministic order-preserving byte order.
pub fn encode_owned_key_col(col_li: &[OwnedDatum], out: &mut Vec<u8>) {
  for datum in col_li {
    encode_datum_ord(datum.as_datum(), out);
  }
}

/// Computes a deterministic hash bucket remainder for partition routing.
pub fn hash_partition_bucket(key_li: &[Datum<'_>], modulus: u32) -> u32 {
  spi_hash_partition_bucket(key_li, modulus, encode_key_col, hash64)
}

fn encode_datum_ord(datum: Datum<'_>, out: &mut Vec<u8>) {
  match datum {
    Datum::Null => out.push(TAG_NULL),
    Datum::Bool(v) => {
      out.push(TAG_BOOL);
      out.push(u8::from(v));
    }
    Datum::Int1(v) => {
      out.push(TAG_INT1);
      out.push((v as u8) ^ 0x80);
    }
    Datum::Int2(v) => {
      out.push(TAG_INT2);
      out.extend_from_slice(&((v as u16) ^ 0x8000).to_be_bytes());
    }
    Datum::Int4(v) => {
      out.push(TAG_INT4);
      out.extend_from_slice(&((v as u32) ^ (1u32 << 31)).to_be_bytes());
    }
    Datum::Int8(v) => {
      out.push(TAG_INT8);
      out.extend_from_slice(&((v as u64) ^ (1u64 << 63)).to_be_bytes());
    }
    Datum::Uint8(v) => {
      out.push(TAG_UINT8);
      out.extend_from_slice(&v.to_be_bytes());
    }
    Datum::Float4(v) => {
      out.push(TAG_FLOAT4);
      out.extend_from_slice(&ord_f32(v).to_be_bytes());
    }
    Datum::Float8(v) => {
      out.push(TAG_FLOAT8);
      out.extend_from_slice(&ord_f64(v).to_be_bytes());
    }
    Datum::Text(v) => {
      out.push(TAG_TEXT);
      push_escaped(out, v.as_bytes());
    }
    Datum::Bytea(v) => {
      out.push(TAG_BYTEA);
      push_escaped(out, v);
    }
    Datum::Timestamp(v) => {
      out.push(TAG_TIMESTAMP);
      out.extend_from_slice(&((v as u64) ^ (1u64 << 63)).to_be_bytes());
    }
    Datum::Date(v) => {
      out.push(TAG_DATE);
      out.extend_from_slice(&((v as u32) ^ (1u32 << 31)).to_be_bytes());
    }
    other => {
      out.push(0xFE);
      out.extend_from_slice(&hash64(format!("{other:?}").as_bytes()).to_be_bytes());
    }
  }
}

fn push_escaped(out: &mut Vec<u8>, bytes: &[u8]) {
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

fn ord_f32(v: f32) -> u32 {
  let bits = v.to_bits();
  if bits & (1u32 << 31) != 0 {
    !bits
  } else {
    bits ^ (1u32 << 31)
  }
}

fn ord_f64(v: f64) -> u64 {
  let bits = v.to_bits();
  if bits & (1u64 << 63) != 0 {
    !bits
  } else {
    bits ^ (1u64 << 63)
  }
}

//! Separate codecs for comparable keys and stored values.

use std::borrow::Cow;

use anydb_base::Datum;
use anydb_spi_type::InetAddr;
use icode::varint::{
  MAX_VARINT_LEN, decode_var_i64, decode_var_u64, encode_var_i64, encode_var_u64,
};
use ordkey::{
  decode_bytes_cow, decode_f64_arr, decode_i64_arr, encode_bytes, encode_f64_arr, encode_i64_arr,
};

use crate::{
  decimal,
  error::{Error, Result},
  key_codec::{TupleBuf, TupleKeySink},
  row_int::encode_date_wire,
  vector::{self, VectorFloat32Ref},
};

/// SQL `NULL`.
const NIL_TAG: u8 = 0x00;
/// Memcomparable byte string.
pub const BYTEA_TAG: u8 = 0x01;
/// Length-prefixed byte string.
const COMPACT_BYTEA_TAG: u8 = 0x02;
/// Comparable signed integer.
pub const INT_TAG: u8 = 0x03;
/// Comparable unsigned integer.
pub const UINT_TAG: u8 = 0x04;
/// Comparable float, normalized for PostgreSQL `NaN` ordering.
const FLOAT_TAG: u8 = 0x05;
/// Compact decimal payload.
const DECIMAL_TAG: u8 = 0x06;
/// Duration in nanoseconds.
const DURATION_TAG: u8 = 0x07;
/// Varint signed integer.
const VAR_INT_TAG: u8 = 0x08;
/// Varint unsigned integer.
const VAR_UINT_TAG: u8 = 0x09;
/// Binary JSON payload.
const JSON_TAG: u8 = 0x0A;
/// `VectorFloat32` payload.
const VECTOR_FLOAT32_TAG: u8 = 0x14;
/// Order-preserving comparable `VectorFloat32` key payload.
const VECTOR_KEY_TAG: u8 = 0x15;
/// One decoded scalar. Bytes hold the logical string without key padding.
/// Decimal and JSON values borrow their payload after the tag.
#[derive(Debug, Clone, PartialEq)]
pub enum KeyDatum<'a> {
  /// SQL `NULL`.
  Null,
  /// Byte string.
  Bytea(Cow<'a, [u8]>),
  /// Comparable signed integer.
  Int(i64),
  /// Comparable unsigned integer.
  Uint(u64),
  /// Comparable float.
  Float(f64),
  /// Compact decimal payload starting with `[precision, fraction]`.
  Decimal(&'a [u8]),
  /// Duration in nanoseconds.
  Duration(i64),
  /// Binary JSON payload starting with its type byte.
  Json(&'a [u8]),
  /// Dense `float4` vector.
  Vector(VectorFloat32Ref<'a>),
}

/// Encodes one datum in comparable key form.
pub fn encode_key<B: TupleBuf>(value: &KeyDatum<'_>, out: &mut B) -> Result<()> {
  encode(value, true, out)
}

/// Encodes one datum in non-comparable value form.
pub fn encode_value<B: TupleBuf>(value: &KeyDatum<'_>, out: &mut B) -> Result<()> {
  encode(value, false, out)
}

/// Encodes a slice of datums in comparable key form.
pub fn encode_key_li<B: TupleBuf>(value_li: &[KeyDatum<'_>], out: &mut B) -> Result<()> {
  for value in value_li {
    encode(value, true, out)?;
  }
  Ok(())
}

/// Writes one datum, selecting the comparable or value representation.
fn encode<B: TupleBuf>(value: &KeyDatum<'_>, comparable: bool, out: &mut B) -> Result<()> {
  match value {
    KeyDatum::Null => out.push(NIL_TAG),
    KeyDatum::Bytea(raw) => {
      if comparable {
        out.push(BYTEA_TAG);
        encode_bytes(raw, &mut TupleKeySink(out));
      } else {
        out.push(COMPACT_BYTEA_TAG);
        let mut buf = [0_u8; MAX_VARINT_LEN];
        out.extend_from_slice(encode_var_i64(raw.len() as i64, &mut buf));
        out.extend_from_slice(raw);
      }
    }
    KeyDatum::Int(value) => {
      if comparable {
        out.push(INT_TAG);
        out.extend_from_slice(&encode_i64_arr(*value));
      } else {
        out.push(VAR_INT_TAG);
        let mut buf = [0_u8; MAX_VARINT_LEN];
        out.extend_from_slice(encode_var_i64(*value, &mut buf));
      }
    }
    KeyDatum::Uint(value) => {
      if comparable {
        out.push(UINT_TAG);
        out.extend_from_slice(&value.to_be_bytes());
      } else {
        out.push(VAR_UINT_TAG);
        let mut buf = [0_u8; MAX_VARINT_LEN];
        out.extend_from_slice(encode_var_u64(*value, &mut buf));
      }
    }
    KeyDatum::Float(value) => {
      out.push(FLOAT_TAG);
      // Keys compare signed zeros and all NaNs as equal. Values retain every bit.
      let number = match *value {
        v if comparable && v.is_nan() => f64::NAN,
        0.0 if comparable => 0.0,
        v => v,
      };
      out.extend_from_slice(&encode_f64_arr(number));
    }
    KeyDatum::Decimal(raw) => {
      if decimal::encoded(raw)?.len() != raw.len() {
        return Err(Error::Decimal);
      }
      out.push(DECIMAL_TAG);
      out.extend_from_slice(raw);
    }
    KeyDatum::Duration(value) => {
      out.push(DURATION_TAG);
      out.extend_from_slice(&encode_i64_arr(*value));
    }
    KeyDatum::Json(raw) => {
      if json_len(raw)? != raw.len() {
        return Err(Error::Json);
      }
      out.push(JSON_TAG);
      out.extend_from_slice(raw);
    }
    KeyDatum::Vector(vector) => {
      if comparable {
        out.push(VECTOR_KEY_TAG);
        vector.encode_order(out);
      } else {
        out.push(VECTOR_FLOAT32_TAG);
        vector.encode(out);
      }
    }
  }
  Ok(())
}

/// Validates a `COMPACT_BYTEA_TAG` payload and returns `(slice, total_width)`.
fn compact_bytea_slice(rest: &[u8]) -> Result<(&[u8], usize)> {
  let (len, prefix_len) = decode_var_i64(rest).map_err(|_| Error::VarInt)?;
  let len = usize::try_from(len).map_err(|_| Error::InvalidLength {
    kind: "compact bytes",
    actual: rest.len(),
  })?;
  let end = prefix_len.checked_add(len).ok_or(Error::InvalidLength {
    kind: "compact bytes",
    actual: rest.len(),
  })?;
  let raw = rest.get(prefix_len..end).ok_or(Error::InvalidLength {
    kind: "compact bytes",
    actual: rest.len(),
  })?;
  Ok((raw, end))
}

/// Decodes one persisted comparable key datum, advancing `data` past it.
pub fn decode_key<'a>(data: &mut &'a [u8]) -> Result<KeyDatum<'a>> {
  decode::<true>(data)
}

/// Decodes one persisted non-comparable value datum, advancing `data` past it.
pub fn decode_value<'a>(data: &mut &'a [u8]) -> Result<KeyDatum<'a>> {
  decode::<false>(data)
}

fn decode<'a, const KEY: bool>(data: &mut &'a [u8]) -> Result<KeyDatum<'a>> {
  let (&tag, rest) = data
    .split_first()
    .ok_or(Error::UnexpectedEof("datum tag"))?;
  let (value, consumed) = match tag {
    NIL_TAG => (KeyDatum::Null, 0),
    BYTEA_TAG if KEY => {
      let (raw, used) =
        decode_bytes_cow(rest).map_err(|_| Error::UnexpectedEof("memcomparable bytes"))?;
      (KeyDatum::Bytea(raw), used)
    }
    COMPACT_BYTEA_TAG if !KEY => {
      let (raw, end) = compact_bytea_slice(rest)?;
      (KeyDatum::Bytea(Cow::Borrowed(raw)), end)
    }
    INT_TAG if KEY => {
      let chunk = rest
        .first_chunk::<8>()
        .ok_or(Error::UnexpectedEof("i64 datum"))?;
      (KeyDatum::Int(decode_i64_arr(*chunk)), 8)
    }
    UINT_TAG if KEY => {
      let chunk = rest.get(..8).ok_or(Error::UnexpectedEof("u64 datum"))?;
      let mut buf = [0_u8; 8];
      buf.copy_from_slice(chunk);
      (KeyDatum::Uint(u64::from_be_bytes(buf)), 8)
    }
    FLOAT_TAG => {
      let bytes = rest
        .first_chunk()
        .ok_or(Error::UnexpectedEof("float datum"))?;
      (KeyDatum::Float(decode_f64_arr(*bytes)), 8)
    }
    DECIMAL_TAG => {
      let raw = decimal::encoded(rest)?;
      (KeyDatum::Decimal(raw), raw.len())
    }
    DURATION_TAG => {
      let chunk = rest
        .first_chunk::<8>()
        .ok_or(Error::UnexpectedEof("duration datum"))?;
      (KeyDatum::Duration(decode_i64_arr(*chunk)), 8)
    }
    VAR_INT_TAG if !KEY => {
      let (value, used) = decode_var_i64(rest).map_err(|_| Error::VarInt)?;
      (KeyDatum::Int(value), used)
    }
    VAR_UINT_TAG if !KEY => {
      let (value, used) = decode_var_u64(rest).map_err(|_| Error::VarInt)?;
      (KeyDatum::Uint(value), used)
    }
    JSON_TAG => {
      let len = json_len(rest)?;
      let raw = rest.get(..len).ok_or(Error::UnexpectedEof("json datum"))?;
      (KeyDatum::Json(raw), len)
    }
    VECTOR_FLOAT32_TAG if !KEY => {
      let mut tail = rest;
      let vector = VectorFloat32Ref::decode(&mut tail)?;
      let used = rest.len() - tail.len();
      (KeyDatum::Vector(vector), used)
    }
    VECTOR_KEY_TAG if KEY => {
      let (vector, used) = vector::decode_order_key(rest)?;
      (KeyDatum::Vector(vector), used)
    }
    other => return Err(Error::InvalidTag(other)),
  };
  *data = rest
    .get(consumed..)
    .ok_or(Error::UnexpectedEof("datum payload"))?;
  Ok(value)
}

/// Measures one persisted comparable key datum without materializing it.
///
/// Mirrors [`decode_key`] validation without allocating.
pub fn key_datum_len(raw: &[u8]) -> Result<usize> {
  datum_len::<true>(raw)
}

/// Measures one persisted non-comparable value datum without materializing it.
///
/// Mirrors [`decode_value`] validation without allocating.
pub fn value_datum_len(raw: &[u8]) -> Result<usize> {
  datum_len::<false>(raw)
}

/// Measures one datum without materializing it.
fn datum_len<const KEY: bool>(raw: &[u8]) -> Result<usize> {
  let (&tag, rest) = raw.split_first().ok_or(Error::UnexpectedEof("datum tag"))?;
  let width = match tag {
    NIL_TAG => 0,
    BYTEA_TAG if KEY => {
      decode_bytes_cow(rest)
        .map_err(|_| Error::UnexpectedEof("memcomparable bytes"))?
        .1
    }
    COMPACT_BYTEA_TAG if !KEY => compact_bytea_slice(rest)?.1,
    INT_TAG | UINT_TAG if KEY => {
      if rest.len() < 8 {
        return Err(Error::UnexpectedEof("fixed-width datum"));
      }
      8
    }
    FLOAT_TAG | DURATION_TAG => {
      if rest.len() < 8 {
        return Err(Error::UnexpectedEof("fixed-width datum"));
      }
      8
    }
    DECIMAL_TAG => decimal::encoded(rest)?.len(),
    VAR_INT_TAG | VAR_UINT_TAG if !KEY => decode_var_u64(rest).map_err(|_| Error::VarInt)?.1,
    JSON_TAG => json_len(rest)?,
    VECTOR_FLOAT32_TAG if !KEY => {
      let mut tail = rest;
      VectorFloat32Ref::decode(&mut tail)?;
      rest.len() - tail.len()
    }
    VECTOR_KEY_TAG if KEY => VectorFloat32Ref::order_key_len(rest)?,
    other => return Err(Error::InvalidTag(other)),
  };
  Ok(1 + width)
}

/// Decodes a persisted boolean integer datum, accepting only `0` and `1`.
#[inline]
pub const fn decode_bool_i64(value: i64) -> Option<bool> {
  match value {
    0 => Some(false),
    1 => Some(true),
    _ => None,
  }
}

/// Length of one binary JSON payload including its type byte.
fn json_len(raw: &[u8]) -> Result<usize> {
  let (&tag, value) = raw.split_first().ok_or(Error::Json)?;
  let value_len = match tag {
    // Object and Array: element count, total size, entries and data.
    0x01 | 0x03 => {
      let size_raw = value.get(4..8).ok_or(Error::Json)?;
      let mut size_buf = [0_u8; 4];
      size_buf.copy_from_slice(size_raw);
      let size = u32::from_le_bytes(size_buf) as usize;
      if size < 8 {
        return Err(Error::Json);
      }
      size
    }
    // String: varint length followed by UTF-8 bytes.
    0x0C => {
      let (len, prefix) = decode_var_u64(value).map_err(|_| Error::VarInt)?;
      prefix
        .checked_add(usize::try_from(len).map_err(|_| Error::Json)?)
        .ok_or(Error::Json)?
    }
    // I64, U64, Double, Date, Datetime and Timestamp.
    0x09 | 0x0A | 0x0B | 0x0E | 0x0F | 0x10 => 8,
    // Literal.
    0x04 => 1,
    // Opaque: MySQL type byte, varint length, bytes.
    0x0D => {
      let (_, prefix) = value.split_first().ok_or(Error::Json)?;
      let (len, prefix_len) = decode_var_u64(prefix).map_err(|_| Error::VarInt)?;
      let len = usize::try_from(len).map_err(|_| Error::Json)?;
      prefix_len
        .checked_add(len)
        .and_then(|value_len| value_len.checked_add(1))
        .ok_or(Error::Json)?
    }
    // Time: eight-byte duration plus four-byte fractional seconds.
    0x11 => 12,
    _ => return Err(Error::Json),
  };
  let total = value_len.checked_add(1).ok_or(Error::Json)?;
  if raw.len() < total {
    return Err(Error::UnexpectedEof("json datum"));
  }
  Ok(total)
}

/// Project a borrowed scalar onto the numeric axis shared by ANALYZE and the planner.
pub fn histogram_value(datum: Datum<'_>) -> Option<f64> {
  match datum {
    Datum::Int1(v) => Some(f64::from(v)),
    Datum::Uint1(v) => Some(f64::from(v)),
    Datum::Int2(v) => Some(f64::from(v)),
    Datum::Uint2(v) => Some(f64::from(v)),
    Datum::Int4(v) => Some(f64::from(v)),
    Datum::Uint4(v) => Some(f64::from(v)),
    Datum::Int8(v) => Some(v as f64),
    Datum::Uint8(v) => Some(v as f64),
    Datum::Float4(v) => Some(f64::from(v)),
    Datum::Float8(v) => Some(v),
    Datum::Numeric(v) => v.to_f64_lossy(),
    // Match `encode_date_wire` so `Date` projections align with stored index/histogram bounds.
    Datum::Date(day) => Some(encode_date_wire(day) as f64),
    Datum::Timestamp(ts) => Some(ts.as_microsecond() as f64),
    _ => None,
  }
}

/// Appends canonical PostgreSQL `inet` comparison bytes:
/// `family (0=V4, 1=V6) || masked_network || prefix (1B) || addr`.
pub fn encode_inet_key_into<B: TupleBuf>(addr: InetAddr, out: &mut B) -> Result<()> {
  match addr {
    InetAddr::V4 { addr, prefix } => {
      if prefix > 32 {
        return Err(Error::InvalidLength {
          kind: "ipv4 prefix",
          actual: usize::from(prefix),
        });
      }
      let mask = if prefix == 0 {
        0_u32
      } else {
        !0_u32 << (32 - prefix)
      };
      let masked = (u32::from_be_bytes(addr) & mask).to_be_bytes();
      out.reserve(10);
      out.push(0);
      out.extend_from_slice(&masked);
      out.push(prefix);
      out.extend_from_slice(&addr);
    }
    InetAddr::V6 { addr, prefix } => {
      if prefix > 128 {
        return Err(Error::InvalidLength {
          kind: "ipv6 prefix",
          actual: usize::from(prefix),
        });
      }
      let mask = if prefix == 0 {
        0_u128
      } else {
        !0_u128 << (128 - prefix)
      };
      let masked = (u128::from_be_bytes(addr) & mask).to_be_bytes();
      out.reserve(34);
      out.push(1);
      out.extend_from_slice(&masked);
      out.push(prefix);
      out.extend_from_slice(&addr);
    }
  }
  Ok(())
}

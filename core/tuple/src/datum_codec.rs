//! TiKV comparable datum codec.
//!
//! The tag values, integer sign flip, byte padding, float normalization and
//! variable-length integer encoding match `tidb_query_datatype::codec::datum`.

use std::borrow::Cow;

use crate::{
  decimal,
  error::{Error, Result},
  key_codec::{TupleBuf, decode_i64, decode_memcmp, encode_i64, encode_memcmp, memcmp_span},
  varint::{decode_var_i64, decode_var_u64, encode_var_i64, encode_var_u64},
  vector::{self, VectorFloat32Ref},
};

/// SQL `NULL`.
const NIL_TAG: u8 = 0x00;
/// Memcomparable byte string, also the encoding of [`KeyDatum::Min`].
pub const BYTEA_TAG: u8 = 0x01;
/// Length-prefixed byte string.
const COMPACT_BYTEA_TAG: u8 = 0x02;
/// Comparable signed integer.
pub const INT_TAG: u8 = 0x03;
/// Comparable unsigned integer.
pub const UINT_TAG: u8 = 0x04;
/// Comparable float, normalized for PostgreSQL `NaN` ordering.
const FLOAT_TAG: u8 = 0x05;
/// TiKV `MyDecimal` payload.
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
/// Upper sentinel above every value.
pub const MAX_TAG: u8 = 0xFA;

/// A value in TiKV's comparable datum encoding.
///
/// `Bytea` stores the logical byte string, not the padded memcomparable form.
/// `Decimal` and `Json` borrow their TiKV payload after the tag. `Min` encodes
/// as the backward-compatible empty `BYTEA` datum.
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
  /// TiKV `MyDecimal` payload starting with `[precision, fraction]`.
  Decimal(&'a [u8]),
  /// Duration in nanoseconds.
  Duration(i64),
  /// Binary JSON payload starting with its type byte.
  Json(&'a [u8]),
  /// Dense `float4` vector.
  Vector(VectorFloat32Ref<'a>),
  /// Lower sentinel for an index prefix.
  Min,
  /// Upper sentinel.
  Max,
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
  ensure_min_last(value_li)?;
  for value in value_li {
    encode(value, true, out)?;
  }
  Ok(())
}

/// Rejects a [`KeyDatum::Min`] followed by another datum.
fn ensure_min_last(value_li: &[KeyDatum<'_>]) -> Result<()> {
  if let Some(pos) = value_li
    .iter()
    .position(|value| matches!(value, KeyDatum::Min))
    && pos + 1 != value_li.len()
  {
    return Err(Error::MinNotLast);
  }
  Ok(())
}

/// Writes one datum, selecting the comparable or value representation.
fn encode<B: TupleBuf>(value: &KeyDatum<'_>, comparable: bool, out: &mut B) -> Result<()> {
  match value {
    KeyDatum::Null => out.push(NIL_TAG),
    KeyDatum::Min if comparable => out.push(BYTEA_TAG),
    KeyDatum::Min => return Err(Error::InvalidTag(BYTEA_TAG)),
    KeyDatum::Max if comparable => out.push(MAX_TAG),
    KeyDatum::Max => return Err(Error::InvalidTag(MAX_TAG)),
    KeyDatum::Bytea(raw) => {
      if comparable {
        out.push(BYTEA_TAG);
        encode_memcmp(raw, out);
      } else {
        out.push(COMPACT_BYTEA_TAG);
        encode_var_i64(raw.len() as i64, out);
        out.extend_from_slice(raw);
      }
    }
    KeyDatum::Int(value) => {
      if comparable {
        out.push(INT_TAG);
        out.extend_from_slice(&encode_i64(*value));
      } else {
        out.push(VAR_INT_TAG);
        encode_var_i64(*value, out);
      }
    }
    KeyDatum::Uint(value) => {
      if comparable {
        out.push(UINT_TAG);
        out.extend_from_slice(&value.to_be_bytes());
      } else {
        out.push(VAR_UINT_TAG);
        encode_var_u64(*value, out);
      }
    }
    KeyDatum::Float(value) => {
      out.push(FLOAT_TAG);
      let bit = if comparable {
        encode_comparable_f64(*value)
      } else {
        encode_value_f64(*value)
      };
      out.extend_from_slice(&bit.to_be_bytes());
    }
    KeyDatum::Decimal(raw) => {
      if decimal::encoded_len(raw)? != raw.len() {
        return Err(Error::Decimal);
      }
      out.push(DECIMAL_TAG);
      out.extend_from_slice(raw);
    }
    KeyDatum::Duration(value) => {
      out.push(DURATION_TAG);
      out.extend_from_slice(&encode_i64(*value));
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

/// Permitted tag domain for datum decoding and width measurement.
#[derive(Clone, Copy)]
enum DatumDomain {
  /// Persisted comparable key entries (rejects value-only tags and sentinels).
  Key,
  /// Persisted non-comparable value entries (rejects key-only tags and sentinels).
  Value,
  /// External TiKV protocol boundary accepting both key and value forms plus `Min`/`Max`.
  Protocol,
}

#[inline]
const fn allows_key_tag(domain: DatumDomain) -> bool {
  matches!(domain, DatumDomain::Key | DatumDomain::Protocol)
}

#[inline]
const fn allows_value_tag(domain: DatumDomain) -> bool {
  matches!(domain, DatumDomain::Value | DatumDomain::Protocol)
}

/// Validates a `COMPACT_BYTEA_TAG` payload and returns `(slice, total_width)`.
fn compact_bytea_slice(rest: &[u8]) -> Result<(&[u8], usize)> {
  let (len, prefix_len) = decode_var_i64(rest)?;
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
///
/// Rejects value-only tags as well as `KeyDatum::Min` and `KeyDatum::Max` sentinels.
pub fn decode_key<'a>(data: &mut &'a [u8]) -> Result<KeyDatum<'a>> {
  decode_with_domain(data, DatumDomain::Key)
}

/// Decodes one persisted non-comparable value datum, advancing `data` past it.
///
/// Rejects key-only tags as well as `KeyDatum::Min` and `KeyDatum::Max` sentinels.
pub fn decode_value<'a>(data: &mut &'a [u8]) -> Result<KeyDatum<'a>> {
  decode_with_domain(data, DatumDomain::Value)
}

/// Decodes one datum, advancing `data` past it.
///
/// Exclusively for external TiKV protocol boundaries (`kv/tikv` coprocessor
/// responses and `analyze` payloads) where key and value forms may appear
/// alongside range sentinels. Internal persisted storage must call
/// [`decode_key`] or [`decode_value`].
pub fn decode<'a>(data: &mut &'a [u8]) -> Result<KeyDatum<'a>> {
  decode_with_domain(data, DatumDomain::Protocol)
}

/// Decodes one datum restricted to `domain`, advancing `data` past it.
fn decode_with_domain<'a>(data: &mut &'a [u8], domain: DatumDomain) -> Result<KeyDatum<'a>> {
  let (&tag, rest) = data
    .split_first()
    .ok_or(Error::UnexpectedEof("datum tag"))?;
  let (value, consumed) = match tag {
    NIL_TAG => (KeyDatum::Null, 0),
    // A lone `KeyDatum::Min` carries the tag without a frame, mirroring
    // `encode`; only external protocol decoding accepts sentinels.
    BYTEA_TAG if matches!(domain, DatumDomain::Protocol) && rest.is_empty() => (KeyDatum::Min, 0),
    BYTEA_TAG if allows_key_tag(domain) => {
      let (raw, used) = decode_memcmp(rest)?;
      (KeyDatum::Bytea(Cow::Owned(raw)), used)
    }
    COMPACT_BYTEA_TAG if allows_value_tag(domain) => {
      let (raw, end) = compact_bytea_slice(rest)?;
      (KeyDatum::Bytea(Cow::Borrowed(raw)), end)
    }
    INT_TAG if allows_key_tag(domain) => {
      let chunk = rest.get(..8).ok_or(Error::UnexpectedEof("i64 datum"))?;
      (KeyDatum::Int(decode_i64(chunk)?), 8)
    }
    UINT_TAG if allows_key_tag(domain) => {
      let chunk = rest.get(..8).ok_or(Error::UnexpectedEof("u64 datum"))?;
      let mut buf = [0_u8; 8];
      buf.copy_from_slice(chunk);
      (KeyDatum::Uint(u64::from_be_bytes(buf)), 8)
    }
    FLOAT_TAG => {
      let chunk = rest.get(..8).ok_or(Error::UnexpectedEof("float datum"))?;
      let mut buf = [0_u8; 8];
      buf.copy_from_slice(chunk);
      (
        KeyDatum::Float(decode_comparable_f64(u64::from_be_bytes(buf))),
        8,
      )
    }
    DECIMAL_TAG => {
      let len = decimal::encoded_len(rest)?;
      let raw = rest
        .get(..len)
        .ok_or(Error::UnexpectedEof("decimal datum"))?;
      (KeyDatum::Decimal(raw), len)
    }
    DURATION_TAG => {
      let chunk = rest
        .get(..8)
        .ok_or(Error::UnexpectedEof("duration datum"))?;
      (KeyDatum::Duration(decode_i64(chunk)?), 8)
    }
    VAR_INT_TAG if allows_value_tag(domain) => {
      let (value, used) = decode_var_i64(rest)?;
      (KeyDatum::Int(value), used)
    }
    VAR_UINT_TAG if allows_value_tag(domain) => {
      let (value, used) = decode_var_u64(rest)?;
      (KeyDatum::Uint(value), used)
    }
    JSON_TAG => {
      let len = json_len(rest)?;
      let raw = rest.get(..len).ok_or(Error::UnexpectedEof("json datum"))?;
      (KeyDatum::Json(raw), len)
    }
    VECTOR_FLOAT32_TAG if allows_value_tag(domain) => {
      let mut tail = rest;
      let vector = VectorFloat32Ref::decode(&mut tail)?;
      let used = rest.len() - tail.len();
      (KeyDatum::Vector(vector), used)
    }
    VECTOR_KEY_TAG if allows_key_tag(domain) => {
      let (vector, used) = vector::decode_order_key(rest)?;
      (KeyDatum::Vector(vector), used)
    }
    MAX_TAG if matches!(domain, DatumDomain::Protocol) => (KeyDatum::Max, 0),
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
  datum_len_with_domain(raw, DatumDomain::Key)
}

/// Measures one persisted non-comparable value datum without materializing it.
///
/// Mirrors [`decode_value`] validation without allocating.
pub fn value_datum_len(raw: &[u8]) -> Result<usize> {
  datum_len_with_domain(raw, DatumDomain::Value)
}

/// Measures one datum restricted to `domain` without materializing it.
fn datum_len_with_domain(raw: &[u8], domain: DatumDomain) -> Result<usize> {
  let (&tag, rest) = raw.split_first().ok_or(Error::UnexpectedEof("datum tag"))?;
  let width = match tag {
    NIL_TAG => 0,
    MAX_TAG if matches!(domain, DatumDomain::Protocol) => 0,
    BYTEA_TAG if matches!(domain, DatumDomain::Protocol) && rest.is_empty() => 0,
    BYTEA_TAG if allows_key_tag(domain) => memcmp_span(rest)?.total,
    COMPACT_BYTEA_TAG if allows_value_tag(domain) => compact_bytea_slice(rest)?.1,
    INT_TAG | UINT_TAG if allows_key_tag(domain) => {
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
    DECIMAL_TAG => decimal::encoded_len(rest)?,
    VAR_INT_TAG | VAR_UINT_TAG if allows_value_tag(domain) => decode_var_u64(rest)?.1,
    JSON_TAG => json_len(rest)?,
    VECTOR_FLOAT32_TAG if allows_value_tag(domain) => {
      let mut tail = rest;
      VectorFloat32Ref::decode(&mut tail)?;
      rest.len() - tail.len()
    }
    VECTOR_KEY_TAG if allows_key_tag(domain) => VectorFloat32Ref::order_key_len(rest)?,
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

/// Encodes a float so that PostgreSQL ordering holds after byte comparison.
///
/// `-0.0` collapses to `+0.0`, and every `NaN` (including negative payloads)
/// becomes the canonical positive quiet `NaN` before the sign-bit flip. This
/// makes `NaN` sort above `+Infinity` and compare equal to itself.
fn encode_comparable_f64(value: f64) -> u64 {
  const CANONICAL_NAN: u64 = 0x7ff8_0000_0000_0000;
  const SIGN_MARK: u64 = 1 << 63;
  let bit = if value.is_nan() {
    CANONICAL_NAN
  } else if value == 0.0 {
    0
  } else {
    value.to_bits()
  };
  if bit & SIGN_MARK == 0 {
    bit | SIGN_MARK
  } else {
    !bit
  }
}

/// Encodes a float value exactly as TiKV's `encode_f64_to_comparable_u64`.
///
/// Unlike `encode_comparable_f64`, this keeps the sign of `-0.0` and the raw
/// `NaN` payload, so value encoding is byte-identical to TiKV.
pub fn encode_value_f64(value: f64) -> u64 {
  const SIGN_MARK: u64 = 1 << 63;
  let bit = value.to_bits();
  if value.is_sign_positive() {
    bit | SIGN_MARK
  } else {
    !bit
  }
}

/// Reverses `encode_comparable_f64` and [`encode_value_f64`].
pub fn decode_comparable_f64(bit: u64) -> f64 {
  const SIGN_MARK: u64 = 1 << 63;
  let raw = if bit & SIGN_MARK != 0 {
    bit & !SIGN_MARK
  } else {
    !bit
  };
  f64::from_bits(raw)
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
      let (len, prefix) = decode_var_u64(value)?;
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
      let (len, prefix_len) = decode_var_u64(prefix)?;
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

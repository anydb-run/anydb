//! TiKV comparable datum codec.
//!
//! The tag values, integer sign flip, byte padding, float normalization and
//! variable-length integer encoding match `tidb_query_datatype::codec::datum`.

use std::borrow::Cow;

use crate::{
  error::{Error, Result},
  key_codec::{TupleBuf, checked_memcmp_len, decode_i64, decode_memcmp, encode_i64, encode_memcmp},
  vector::VectorFloat32Ref,
};

/// SQL `NULL`.
pub const NIL_TAG: u8 = 0x00;
/// Memcomparable byte string.
pub const BYTES_TAG: u8 = 0x01;
/// Length-prefixed byte string.
pub const COMPACT_BYTES_TAG: u8 = 0x02;
/// Comparable signed integer.
pub const INT_TAG: u8 = 0x03;
/// Comparable unsigned integer.
pub const UINT_TAG: u8 = 0x04;
/// Comparable float, normalized for PostgreSQL `NaN` ordering.
pub const FLOAT_TAG: u8 = 0x05;
/// TiKV `MyDecimal` payload.
pub const DECIMAL_TAG: u8 = 0x06;
/// Duration in nanoseconds.
pub const DURATION_TAG: u8 = 0x07;
/// Varint signed integer.
pub const VAR_INT_TAG: u8 = 0x08;
/// Varint unsigned integer.
pub const VAR_UINT_TAG: u8 = 0x09;
/// Binary JSON payload.
pub const JSON_TAG: u8 = 0x0A;
/// `VectorFloat32` payload.
pub const VECTOR_FLOAT32_TAG: u8 = 0x14;
/// Upper sentinel above every value.
pub const MAX_TAG: u8 = 0xFA;

/// A value in TiKV's comparable datum encoding.
///
/// `Bytea` stores the logical byte string, not the padded memcomparable form.
/// `Decimal` and `Json` borrow their TiKV payload after the tag. `Min` encodes
/// as the backward-compatible empty `BYTES` datum.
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

/// Encodes a slice of datums in non-comparable value form.
pub fn encode_value_li<B: TupleBuf>(value_li: &[KeyDatum<'_>], out: &mut B) -> Result<()> {
  ensure_min_last(value_li)?;
  for value in value_li {
    encode(value, false, out)?;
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
    KeyDatum::Min => out.push(BYTES_TAG),
    KeyDatum::Max => out.push(MAX_TAG),
    KeyDatum::Bytea(raw) => {
      if comparable {
        out.push(BYTES_TAG);
        encode_memcmp(raw, out);
      } else {
        out.push(COMPACT_BYTES_TAG);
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
      if decimal_len(raw)? != raw.len() {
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
      out.push(VECTOR_FLOAT32_TAG);
      vector.encode(out);
    }
  }
  Ok(())
}

/// Decodes one datum, advancing `data` past it.
pub fn decode<'a>(data: &mut &'a [u8]) -> Result<KeyDatum<'a>> {
  let (&tag, rest) = data
    .split_first()
    .ok_or(Error::UnexpectedEof("datum tag"))?;
  let (value, consumed) = match tag {
    NIL_TAG => (KeyDatum::Null, 0),
    BYTES_TAG => {
      let (raw, used) = decode_memcmp(rest)?;
      (KeyDatum::Bytea(Cow::Owned(raw)), used)
    }
    COMPACT_BYTES_TAG => {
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
      (KeyDatum::Bytea(Cow::Borrowed(raw)), end)
    }
    INT_TAG => (KeyDatum::Int(decode_i64(rest)?), 8),
    UINT_TAG => {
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
      let len = decimal_len(rest)?;
      let raw = rest
        .get(..len)
        .ok_or(Error::UnexpectedEof("decimal datum"))?;
      (KeyDatum::Decimal(raw), len)
    }
    DURATION_TAG => (KeyDatum::Duration(decode_i64(rest)?), 8),
    VAR_INT_TAG => {
      let (value, used) = decode_var_i64(rest)?;
      (KeyDatum::Int(value), used)
    }
    VAR_UINT_TAG => {
      let (value, used) = decode_var_u64(rest)?;
      (KeyDatum::Uint(value), used)
    }
    JSON_TAG => {
      let len = json_len(rest)?;
      let raw = rest.get(..len).ok_or(Error::UnexpectedEof("json datum"))?;
      (KeyDatum::Json(raw), len)
    }
    VECTOR_FLOAT32_TAG => {
      let mut tail = rest;
      let vector = VectorFloat32Ref::decode(&mut tail)?;
      let used = rest.len() - tail.len();
      (KeyDatum::Vector(vector), used)
    }
    MAX_TAG => (KeyDatum::Max, 0),
    other => return Err(Error::InvalidTag(other)),
  };
  *data = rest
    .get(consumed..)
    .ok_or(Error::UnexpectedEof("datum payload"))?;
  Ok(value)
}

/// One datum slice and the remaining input.
pub type DatumSplit<'a> = (&'a [u8], &'a [u8]);

/// Splits the first datum from `data`, returning it and the remaining input.
pub fn split_datum(data: &[u8]) -> Result<DatumSplit<'_>> {
  let (&tag, rest) = data
    .split_first()
    .ok_or(Error::UnexpectedEof("datum tag"))?;
  let len = match tag {
    NIL_TAG | MAX_TAG => 0,
    // A lone `KeyDatum::Min` carries the tag without a frame; every other byte
    // string must be a complete, well-formed memcomparable frame.
    BYTES_TAG if rest.is_empty() => 0,
    BYTES_TAG => checked_memcmp_len(rest)?,
    COMPACT_BYTES_TAG => {
      let (len, prefix_len) = decode_var_i64(rest)?;
      prefix_len
        .checked_add(usize::try_from(len).map_err(|_| Error::InvalidLength {
          kind: "compact bytes",
          actual: rest.len(),
        })?)
        .ok_or(Error::InvalidLength {
          kind: "compact bytes",
          actual: rest.len(),
        })?
    }
    INT_TAG | UINT_TAG | FLOAT_TAG | DURATION_TAG => 8,
    DECIMAL_TAG => decimal_len(rest)?,
    VAR_INT_TAG | VAR_UINT_TAG => {
      let (_, used) = decode_var_u64(rest)?;
      used
    }
    JSON_TAG => json_len(rest)?,
    VECTOR_FLOAT32_TAG => {
      if rest.is_empty() {
        0
      } else {
        let dim_raw = rest
          .get(..4)
          .ok_or(Error::UnexpectedEof("vector dimension"))?;
        let mut dim_buf = [0_u8; 4];
        dim_buf.copy_from_slice(dim_raw);
        let dim = u32::from_le_bytes(dim_buf) as usize;
        dim
          .checked_mul(4)
          .and_then(|size| size.checked_add(4))
          .ok_or(Error::InvalidLength {
            kind: "vector",
            actual: rest.len(),
          })?
      }
    }
    other => return Err(Error::InvalidTag(other)),
  };
  let total = len.checked_add(1).ok_or(Error::InvalidLength {
    kind: "datum payload",
    actual: data.len(),
  })?;
  if data.len() < total {
    return Err(Error::UnexpectedEof("datum payload"));
  }
  Ok(data.split_at(total))
}

/// Encodes a float so that PostgreSQL ordering holds after byte comparison.
///
/// `-0.0` collapses to `+0.0`, and every `NaN` (including negative payloads)
/// becomes the canonical positive quiet `NaN` before the sign-bit flip. This
/// makes `NaN` sort above `+Infinity` and compare equal to itself.
pub fn encode_comparable_f64(value: f64) -> u64 {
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
/// Unlike [`encode_comparable_f64`], this keeps the sign of `-0.0` and the raw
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

/// Reverses [`encode_comparable_f64`] and [`encode_value_f64`].
pub fn decode_comparable_f64(bit: u64) -> f64 {
  const SIGN_MARK: u64 = 1 << 63;
  let raw = if bit & SIGN_MARK != 0 {
    bit & !SIGN_MARK
  } else {
    !bit
  };
  f64::from_bits(raw)
}

/// Number of digits grouped into one decimal word.
const DIGITS_PER_WORD: usize = 9;
/// Width of one decimal word.
const WORD_SIZE: usize = 4;
/// Bytes needed for `n` leading decimal digits.
const DIG_2_BYTES: [usize; 10] = [0, 1, 1, 2, 2, 3, 3, 4, 4, 4];

/// Length of one TiKV `MyDecimal` payload including its two-byte header.
fn decimal_len(raw: &[u8]) -> Result<usize> {
  let (&precision, tail) = raw.split_first().ok_or(Error::Decimal)?;
  let (&fraction, _) = tail.split_first().ok_or(Error::Decimal)?;
  // TiKV `DecimalDecoder::read_decimal` requires a non-zero precision of at
  // most 81 digits and at least one payload byte carrying the sign.
  if precision == 0 || precision > 81 || precision < fraction {
    return Err(Error::Decimal);
  }
  let int_cnt = usize::from(precision - fraction);
  let frac_cnt = usize::from(fraction);
  let int_word = int_cnt / DIGITS_PER_WORD;
  let frac_word = frac_cnt / DIGITS_PER_WORD;
  let int_left = int_cnt - int_word * DIGITS_PER_WORD;
  let frac_left = frac_cnt - frac_word * DIGITS_PER_WORD;
  let len = 2
    + int_word * WORD_SIZE
    + DIG_2_BYTES[int_left]
    + frac_word * WORD_SIZE
    + DIG_2_BYTES[frac_left];
  if len < 3 || raw.len() < len {
    return Err(Error::UnexpectedEof("decimal datum"));
  }
  Ok(len)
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

/// Writes an unsigned varint exactly as TiKV `encode_var_u64`.
pub fn encode_var_u64<B: TupleBuf>(mut value: u64, out: &mut B) {
  out.reserve(10);
  while value >= 0x80 {
    out.push(0x80 | (value & 0x7F) as u8);
    value >>= 7;
  }
  out.push(value as u8);
}

/// Writes a signed varint exactly as TiKV `encode_var_i64`.
pub fn encode_var_i64<B: TupleBuf>(value: i64, out: &mut B) {
  let mut raw = (value as u64) << 1;
  if value < 0 {
    raw = !raw;
  }
  encode_var_u64(raw, out);
}

/// Reads an unsigned varint, returning its value and encoded length.
pub fn decode_var_u64(raw: &[u8]) -> Result<(u64, usize)> {
  let mut value = 0_u64;
  let mut shift = 0_u32;
  for (index, byte) in raw.iter().copied().enumerate().take(10) {
    if index == 9 {
      // The tenth byte contributes exactly one bit: it must not request a
      // continuation and any higher bit would overflow the 64-bit container.
      if byte > 1 {
        return Err(Error::VarInt);
      }
      value |= u64::from(byte) << shift;
      return Ok((value, 10));
    }
    value |= u64::from(byte & 0x7F) << shift;
    if byte < 0x80 {
      return Ok((value, index + 1));
    }
    shift += 7;
  }
  Err(Error::VarInt)
}

/// Reads a signed varint, returning its value and encoded length.
pub fn decode_var_i64(raw: &[u8]) -> Result<(i64, usize)> {
  let (raw, used) = decode_var_u64(raw)?;
  let value = raw >> 1;
  if raw & 1 == 0 {
    Ok((value as i64, used))
  } else {
    Ok((!value as i64, used))
  }
}

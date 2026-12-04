//! TiKV-compatible index keys, clustered-index values and handle decoding.
//!
//! Keys are `t{phys_id}_i{index_id}{scope?}{key columns}{handle?}`. A Mode A
//! scope is the leading comparable `Datum::U64` `[0x04, u64_be]`, so a shared
//! physical table remains a normal TiKV index whose range is clamped to one
//! scope. Unique common-handle values always carry the versioned
//! `IndexValueForClusteredIndexVersion1` header, even when the handle is short.
//!
//! Hot key construction writes into a reusable `SmallVec<[u8; 96]>`, so the
//! intermediate scope, column and handle bytes never allocate.

use core::iter::repeat_n;
use std::{borrow::Cow, net::IpAddr};

use anydb_base::{Datum, IndexId, KeyRange, PgNumeric, ScopeId};
use anydb_tuple::{
  BYTES_TAG, DURATION_TAG, FLOAT_TAG, INT_HANDLE_LEN, INT_TAG, KeyDatum, MAX_TAG, NIL_TAG,
  NON_UNIQUE_INDEX_VALUE, UINT_TAG, VECTOR_FLOAT32_TAG, VectorFloat32Ref, decode, decode_i64,
  encode_common_handle_index_value, encode_comparable_f64, encode_i64, encode_key,
  encode_scope_datum, encode_value, scope_index_range,
};
use smallvec::SmallVec;

use crate::error::{Error, Result};

/// Local value tag of a non-unique index that carries `INCLUDE` columns.
pub const LOCAL_INCLUDE_TAG: u8 = 0x02;
/// Local value tag of a unique index that carries `INCLUDE` columns.
pub const LOCAL_UNIQUE_INCLUDE_TAG: u8 = 0x03;
/// Width of `tail_len | 125 | 1 | 127 | u16_be(len)`.
pub const CLUSTERED_VALUE_HEAD_LEN: usize = 6;
/// First physical table id available to a user table.
pub const FIRST_USER_PHYS_TABLE_ID: i64 = 1024;

/// Stack buffer for one logical index key.
pub type IndexKeyBuf = SmallVec<[u8; 96]>;

/// Bytes per memcomparable group.
const ENC_GROUP_SIZE: usize = 8;
/// Marker stored after a full memcomparable group.
const ENC_MARKER: u8 = 0xFF;

/// Physical handle of one index entry.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Handle {
  /// Sixty-four-bit integer primary key.
  Int(i64),
  /// Memcomparable common handle, used by every Mode A table.
  Common(Vec<u8>),
}

impl Handle {
  /// Builds a handle from the base-table handle suffix.
  ///
  /// Eight bytes are treated as an `IntHandle`; every other width is a common
  /// handle, which matches TiKV's row-key dispatch.
  pub fn from_pk_tuple(pk_tuple: &[u8]) -> Self {
    if pk_tuple.len() == INT_HANDLE_LEN {
      match decode_i64(pk_tuple) {
        Ok(value) => Self::Int(value),
        Err(_) => Self::Common(pk_tuple.to_vec()),
      }
    } else {
      Self::Common(pk_tuple.to_vec())
    }
  }

  /// Bytes appended to a non-unique index key.
  pub fn encode_handle(&self) -> Vec<u8> {
    match self {
      Self::Int(value) => encode_i64(*value).to_vec(),
      Self::Common(raw) => raw.clone(),
    }
  }

  /// Whether this is a common (clustered) handle.
  #[inline]
  pub fn is_common(&self) -> bool {
    matches!(self, Self::Common(_))
  }
}

/// Encodes the value of a unique clustered index entry.
///
/// An `IntHandle` stays at its native eight bytes; a `CommonHandle` always gets
/// the versioned header so TiKV never mistakes a short handle for the legacy
/// `IntHandle` layout.
pub fn encode_unique_value(handle: &Handle) -> Result<Vec<u8>> {
  match handle {
    Handle::Int(value) => Ok(encode_i64(*value).to_vec()),
    Handle::Common(raw) => Ok(encode_common_handle_index_value(raw)?.into_vec()),
  }
}

/// Decodes a TiKV unique-index value back into its handle.
pub fn decode_unique_value(value: &[u8]) -> Result<Handle> {
  if value.len() >= CLUSTERED_VALUE_HEAD_LEN && value.starts_with(&[0, 125, 1, 127]) {
    let len_raw = value
      .get(4..CLUSTERED_VALUE_HEAD_LEN)
      .ok_or(Error::CorruptEntry("clustered value header"))?;
    let mut len_buf = [0_u8; 2];
    len_buf.copy_from_slice(len_raw);
    let len = usize::from(u16::from_be_bytes(len_buf));
    let raw = value
      .get(CLUSTERED_VALUE_HEAD_LEN..CLUSTERED_VALUE_HEAD_LEN + len)
      .ok_or(Error::CorruptEntry("clustered handle bytes"))?;
    return Ok(Handle::Common(raw.to_vec()));
  }
  if value.len() == INT_HANDLE_LEN {
    return Ok(Handle::Int(decode_i64(value)?));
  }
  Err(Error::CorruptEntry("unknown unique index value"))
}

/// Encodes the local layout of a unique value that also carries `INCLUDE`
/// columns.
pub fn encode_local_unique_with_include(handle: &Handle, include: &[u8]) -> Result<Vec<u8>> {
  let handle_byte = handle.encode_handle();
  let len = u16::try_from(handle_byte.len()).map_err(|_| Error::IdOverflow)?;
  let mut out = Vec::with_capacity(4 + handle_byte.len() + include.len());
  out.push(LOCAL_UNIQUE_INCLUDE_TAG);
  out.push(u8::from(handle.is_common()));
  out.extend_from_slice(&len.to_le_bytes());
  out.extend_from_slice(&handle_byte);
  out.extend_from_slice(include);
  Ok(out)
}

/// Encodes the local layout of a non-unique value carrying `INCLUDE` columns.
pub fn encode_local_include(include: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(1 + include.len());
  out.push(LOCAL_INCLUDE_TAG);
  out.extend_from_slice(include);
  out
}

/// Converts one SQL value into TiKV comparable key form.
pub fn key_datum(value: Datum<'_>) -> Result<KeyDatum<'_>> {
  Ok(match value {
    Datum::Null => KeyDatum::Null,
    Datum::Bool(value) => KeyDatum::Int(i64::from(value)),
    Datum::Int1(value) => KeyDatum::Int(i64::from(value)),
    Datum::Int2(value) => KeyDatum::Int(i64::from(value)),
    Datum::Int4(value) => KeyDatum::Int(i64::from(value)),
    Datum::Int8(value) => KeyDatum::Int(value),
    Datum::Uint1(value) => KeyDatum::Uint(u64::from(value)),
    Datum::Uint2(value) => KeyDatum::Uint(u64::from(value)),
    Datum::Uint4(value) => KeyDatum::Uint(u64::from(value)),
    Datum::Uint8(value) => KeyDatum::Uint(value),
    Datum::Int128(value) => KeyDatum::Bytea(Cow::Owned(
      ((value as u128) ^ (1_u128 << 127)).to_be_bytes().to_vec(),
    )),
    Datum::Uint128(value) => KeyDatum::Bytea(Cow::Owned(value.to_be_bytes().to_vec())),
    Datum::Float4(value) => KeyDatum::Float(f64::from(value)),
    Datum::Float8(value) => KeyDatum::Float(value),
    Datum::Text(value) => KeyDatum::Bytea(Cow::Borrowed(value.as_bytes())),
    Datum::Bytea(value) => KeyDatum::Bytea(Cow::Borrowed(value)),
    Datum::Uuid(value) => KeyDatum::Bytea(Cow::Owned(value.as_bytes().to_vec())),
    Datum::Date(value) => KeyDatum::Int(i64::from(value)),
    Datum::Time(value) => KeyDatum::Int(value),
    Datum::Timestamp(value) => KeyDatum::Int(value.as_microsecond()),
    Datum::Oid(value) => KeyDatum::Uint(u64::from(value)),
    Datum::Vector(value) => {
      KeyDatum::Vector(VectorFloat32Ref::from_f32(value).map_err(|_| Error::InvalidVector)?)
    }
    Datum::Numeric(value) => KeyDatum::Bytea(Cow::Owned(numeric_key(value))),
    Datum::Inet(value) => {
      let mut raw = Vec::with_capacity(40);
      match value.network() {
        IpAddr::V4(addr) => {
          raw.push(0);
          raw.extend_from_slice(&addr.octets());
        }
        IpAddr::V6(addr) => {
          raw.push(1);
          raw.extend_from_slice(&addr.octets());
        }
      }
      raw.push(value.prefix_len());
      match value.addr() {
        IpAddr::V4(addr) => raw.extend_from_slice(&addr.octets()),
        IpAddr::V6(addr) => raw.extend_from_slice(&addr.octets()),
      }
      KeyDatum::Bytea(Cow::Owned(raw))
    }
    // Canonical JSONB text is injective for equal documents, so uniqueness and
    // equality lookups share one byte representation.
    Datum::Jsonb(value) => KeyDatum::Bytea(Cow::Borrowed(value)),
    _ => return Err(Error::InvalidSpec("unsupported index key type")),
  })
}

/// Order-preserving key bytes for PostgreSQL `numeric`.
///
/// The key starts with a rank byte (`-Infinity < negative < zero < positive <
/// Infinity < NaN`), then an adjusted exponent and the normalized significant
/// digits. Negative bodies are bitwise complemented so larger magnitudes sort
/// first while equal values (`1.5` and `1.50`) share one key.
fn numeric_key(value: &PgNumeric) -> Vec<u8> {
  const NEG_INFINITY: u8 = 0x00;
  const NEGATIVE: u8 = 0x01;
  const ZERO: u8 = 0x02;
  const POSITIVE: u8 = 0x03;
  const INFINITY: u8 = 0x04;
  const NOT_A_NUMBER: u8 = 0x05;

  let mut out = Vec::with_capacity(24);
  if value.is_nan() {
    out.push(NOT_A_NUMBER);
    return out;
  }
  if value.is_infinite() {
    out.push(if value.is_negative() {
      NEG_INFINITY
    } else {
      INFINITY
    });
    return out;
  }
  let Some(decimal) = value.to_big_decimal() else {
    out.push(ZERO);
    return out;
  };
  let (coef, exp) = decimal.normalized().as_bigint_and_exponent();
  let coef_text = coef.to_string();
  let (negative, digits) = match coef_text.strip_prefix('-') {
    Some(rest) => (true, rest),
    None => (false, coef_text.as_str()),
  };
  if digits == "0" {
    out.push(ZERO);
    return out;
  }
  // Value = 0.<digits> * 10^exponent, where `exponent` is the decimal point
  // position after the first significant digit.
  let exponent = i128::try_from(digits.len()).unwrap_or(i128::MAX) - i128::from(exp);
  let exponent = i64::try_from(exponent).unwrap_or(if exponent < 0 { i64::MIN } else { i64::MAX });
  let mut body = Vec::with_capacity(9 + digits.len());
  body.extend_from_slice(&(exponent as u64 ^ (1_u64 << 63)).to_be_bytes());
  body.extend_from_slice(digits.as_bytes());
  body.push(0);
  if negative {
    for byte in &mut body {
      *byte = !*byte;
    }
    out.push(NEGATIVE);
  } else {
    out.push(POSITIVE);
  }
  out.extend_from_slice(&body);
  out
}

/// Encodes one comparable key column into a stack buffer.
pub fn encode_key_col_into(value: Datum<'_>, out: &mut IndexKeyBuf) -> Result<()> {
  let datum = key_datum(value)?;
  push_key_datum(&datum, out)
}

/// Writes one comparable datum without an intermediate `Vec`.
fn push_key_datum(datum: &KeyDatum<'_>, out: &mut IndexKeyBuf) -> Result<()> {
  match datum {
    KeyDatum::Null => out.push(NIL_TAG),
    KeyDatum::Min => out.push(BYTES_TAG),
    KeyDatum::Max => out.push(MAX_TAG),
    KeyDatum::Bytea(raw) => {
      out.push(BYTES_TAG);
      push_memcmp(raw, out);
    }
    KeyDatum::Int(value) => {
      out.push(INT_TAG);
      out.extend_from_slice(&encode_i64(*value));
    }
    KeyDatum::Uint(value) => {
      out.push(UINT_TAG);
      out.extend_from_slice(&value.to_be_bytes());
    }
    KeyDatum::Float(value) => {
      out.push(FLOAT_TAG);
      out.extend_from_slice(&encode_comparable_f64(*value).to_be_bytes());
    }
    KeyDatum::Duration(value) => {
      out.push(DURATION_TAG);
      out.extend_from_slice(&encode_i64(*value));
    }
    KeyDatum::Vector(vector) => {
      out.push(VECTOR_FLOAT32_TAG);
      out.extend_from_slice(&(vector.dim() as u32).to_le_bytes());
      out.extend_from_slice(vector.as_raw());
    }
    KeyDatum::Decimal(_) | KeyDatum::Json(_) => {
      let mut buf = Vec::new();
      encode_key(datum, &mut buf)?;
      out.extend_from_slice(&buf);
    }
  }
  Ok(())
}

/// Appends the ascending memcomparable encoding of `raw`.
fn push_memcmp(raw: &[u8], out: &mut IndexKeyBuf) {
  let len = raw.len();
  let mut index = 0;
  while index <= len {
    let remain = len - index;
    let pad;
    if remain > ENC_GROUP_SIZE {
      out.extend_from_slice(&raw[index..index + ENC_GROUP_SIZE]);
      pad = 0;
    } else {
      pad = ENC_GROUP_SIZE - remain;
      out.extend_from_slice(&raw[index..]);
      out.extend(repeat_n(0_u8, pad));
    }
    out.push(ENC_MARKER - pad as u8);
    index += ENC_GROUP_SIZE;
  }
}

/// Encodes one non-comparable value payload (used by `INCLUDE` columns).
pub fn encode_value_datum(value: Datum<'_>, out: &mut Vec<u8>) -> Result<()> {
  encode_value(&key_datum(value)?, out)?;
  Ok(())
}

/// One scalar recovered from an index key or value.
#[derive(Debug, Clone, PartialEq)]
pub enum ScalarValue {
  /// SQL `NULL`.
  Null,
  /// Signed integer.
  Int(i64),
  /// Unsigned integer.
  Uint(u64),
  /// Float.
  Float(f64),
  /// Byte string.
  Raw(Vec<u8>),
  /// Dense `float4` vector.
  Vector(Vec<f32>),
}

/// Converts one decoded datum into its owned scalar form.
pub fn scalar(value: KeyDatum<'_>) -> ScalarValue {
  match value {
    KeyDatum::Null => ScalarValue::Null,
    KeyDatum::Int(value) => ScalarValue::Int(value),
    KeyDatum::Uint(value) => ScalarValue::Uint(value),
    KeyDatum::Float(value) => ScalarValue::Float(value),
    KeyDatum::Bytea(raw) => ScalarValue::Raw(raw.into_owned()),
    KeyDatum::Vector(vector) => ScalarValue::Vector(vector_of(vector.as_raw())),
    _ => ScalarValue::Null,
  }
}

/// Decodes a little-endian `f32` payload.
fn vector_of(raw: &[u8]) -> Vec<f32> {
  raw
    .as_chunks::<4>()
    .0
    .iter()
    .map(|chunk| f32::from_le_bytes(*chunk))
    .collect()
}

/// Decoded key columns followed by the unconsumed handle tail.
pub type DecodedKeyTail = (Vec<ScalarValue>, Vec<u8>);

/// Decodes `count` comparable datums from `raw`, returning them and the tail.
pub fn decode_key_datum_li(raw: &[u8], count: usize) -> Result<DecodedKeyTail> {
  let mut data = raw;
  let mut out = Vec::with_capacity(count);
  for _ in 0..count {
    let value = decode(&mut data)?;
    out.push(scalar(value));
  }
  Ok((out, data.to_vec()))
}

/// Decodes every non-comparable datum in a value payload.
pub fn decode_value_datum_li(raw: &[u8]) -> Result<Vec<ScalarValue>> {
  let mut data = raw;
  let mut out = Vec::new();
  while !data.is_empty() {
    let value = decode(&mut data)?;
    out.push(scalar(value));
  }
  Ok(out)
}

/// Validates the physical identity shared by every index key helper.
pub fn validate_layout(
  phys_table_id: i64,
  index_id: IndexId,
  scope_id: Option<ScopeId>,
) -> Result<()> {
  if phys_table_id < FIRST_USER_PHYS_TABLE_ID {
    return Err(Error::InvalidSpec("physical table id must be >= 1024"));
  }
  if scope_id == Some(ScopeId(0)) {
    return Err(Error::InvalidSpec("Mode A scope id must be non-zero"));
  }
  if index_id.get() > i64::MAX as u64 {
    return Err(Error::IdOverflow);
  }
  Ok(())
}

/// Index identifier as the signed width TiKV stores.
#[inline]
fn index_id_of(index_id: IndexId) -> Result<i64> {
  i64::try_from(index_id.get()).map_err(|_| Error::IdOverflow)
}

/// Writes the shared `t{phys}_i{index}{scope?}` prefix into `out`.
pub fn index_prefix_into(
  phys_table_id: i64,
  index_id: IndexId,
  scope_id: Option<ScopeId>,
  out: &mut IndexKeyBuf,
) -> Result<()> {
  validate_layout(phys_table_id, index_id, scope_id)?;
  out.push(b't');
  out.extend_from_slice(&encode_i64(phys_table_id));
  out.extend_from_slice(b"_i");
  out.extend_from_slice(&encode_i64(index_id_of(index_id)?));
  if let Some(scope) = scope_id {
    out.extend_from_slice(&encode_scope_datum(scope.get()));
  }
  Ok(())
}

/// Builds the shared `t{phys}_i{index}` prefix, including the Mode A scope.
pub fn index_prefix(
  phys_table_id: i64,
  index_id: IndexId,
  scope_id: Option<ScopeId>,
) -> Result<Vec<u8>> {
  let mut out = IndexKeyBuf::new();
  index_prefix_into(phys_table_id, index_id, scope_id, &mut out)?;
  Ok(out.into_vec())
}

/// Writes one full index key into a stack buffer.
pub fn index_key_into(
  phys_table_id: i64,
  index_id: IndexId,
  scope_id: Option<ScopeId>,
  encoded_col: &[u8],
  handle_tail: Option<&[u8]>,
  out: &mut IndexKeyBuf,
) -> Result<()> {
  index_prefix_into(phys_table_id, index_id, scope_id, out)?;
  out.extend_from_slice(encoded_col);
  if let Some(handle) = handle_tail {
    out.extend_from_slice(handle);
  }
  Ok(())
}

/// Builds one full index key.
pub fn index_key(
  phys_table_id: i64,
  index_id: IndexId,
  scope_id: Option<ScopeId>,
  encoded_col: &[u8],
  handle_tail: Option<&[u8]>,
) -> Result<Vec<u8>> {
  let mut out = IndexKeyBuf::new();
  index_key_into(
    phys_table_id,
    index_id,
    scope_id,
    encoded_col,
    handle_tail,
    &mut out,
  )?;
  Ok(out.into_vec())
}

/// Half-open range covering every entry of one index.
pub fn index_range(
  phys_table_id: i64,
  index_id: IndexId,
  scope_id: Option<ScopeId>,
) -> Result<KeyRange> {
  validate_layout(phys_table_id, index_id, scope_id)?;
  Ok(match scope_id {
    Some(scope) => scope_index_range(phys_table_id, index_id_of(index_id)?, scope.get()),
    None => KeyRange::prefix_range(&index_prefix(phys_table_id, index_id, None)?),
  })
}

/// Non-unique marker shared by TiKV and the local writer.
#[inline]
pub fn non_unique_marker() -> Vec<u8> {
  NON_UNIQUE_INDEX_VALUE.to_vec()
}

/// One encoded index mutation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexEntry {
  /// Full logical index key.
  pub key: Vec<u8>,
  /// Index value.
  pub value: Vec<u8>,
}

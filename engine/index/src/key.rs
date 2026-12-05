//! TiKV-compatible index keys, clustered-index values and handle decoding.
//!
//! Keys are `t{phys_id}_i{index_id}{scope?}{key columns}{handle?}`. A Mode A
//! scope is the leading comparable `Datum::U64` `[0x04, u64_be]`, so a shared
//! physical table remains a normal TiKV index whose range is clamped to one
//! scope. Unique common-handle values always carry the versioned
//! `IndexValueForClusteredIndexVersion1` header, even when the handle is short.
//!
//! TiKV 9 `IndexScanExecutor` reads a unique integer handle value as a raw
//! big-endian `i64` and a non-unique integer handle key tail as
//! `[INT_TAG, encode_i64(v)]`; both forms are reproduced exactly here.
//!
//! Hot key construction writes into a reusable `SmallVec<[u8; 96]>`, so the
//! intermediate scope, column and handle bytes never allocate.

use std::{borrow::Cow, net::IpAddr};

use anydb_base::{Datum, IndexId, KeyRange, PgNumeric, ScopeId};
use anydb_catalog::FIRST_USER_PHYS_TABLE_ID;
use anydb_tuple::{
  INT_HANDLE_LEN, INT_TAG, KeyDatum, VectorFloat32Ref, decode, decode_i64,
  encode_common_handle_index_value, encode_i64, encode_key, encode_scope_datum, encode_value,
  scope_index_range,
};
use smallvec::SmallVec;

use crate::error::{Error, Result};

/// Local value tag of a non-unique index that carries `INCLUDE` columns.
pub const LOCAL_INCLUDE_TAG: u8 = 0x02;
/// Local value tag of a unique index that carries `INCLUDE` columns.
pub const LOCAL_UNIQUE_INCLUDE_TAG: u8 = 0x03;
/// Width of `tail_len | 125 | 1 | 127 | u16_be(len)`.
pub const CLUSTERED_VALUE_HEAD_LEN: usize = 6;
/// Longest value TiKV still decodes as the legacy integer/clustered layout.
pub const MAX_OLD_ENCODED_VALUE_LEN: usize = 9;
/// Width of one tagged non-unique integer handle key tail.
pub const INDEX_INT_HANDLE_LEN: usize = 1 + INT_HANDLE_LEN;

/// Stack buffer for one logical index key.
pub type IndexKeyBuf = SmallVec<[u8; 96]>;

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

  /// Bytes appended to a base-table row key.
  ///
  /// TiKV row keys use the bare comparable `i64` for an integer handle, so
  /// this form must not carry the index key tail tag.
  pub fn encode_handle(&self) -> Vec<u8> {
    match self {
      Self::Int(value) => encode_i64(*value).to_vec(),
      Self::Common(raw) => raw.clone(),
    }
  }

  /// Bytes appended to a non-unique or demoted-unique index key.
  ///
  /// TiKV 9 `IndexScanExecutor::decode_int_handle_from_key` requires the
  /// leading `INT_TAG`; a common handle stays in its memcomparable form.
  pub fn encode_index_tail(&self) -> Vec<u8> {
    match self {
      Self::Int(value) => {
        let mut out = Vec::with_capacity(INDEX_INT_HANDLE_LEN);
        out.push(INT_TAG);
        out.extend_from_slice(&encode_i64(*value));
        out
      }
      Self::Common(raw) => raw.clone(),
    }
  }

  /// Writes the non-unique index key tail into a stack buffer.
  pub fn write_index_tail(&self, out: &mut IndexKeyBuf) {
    match self {
      Self::Int(value) => {
        out.push(INT_TAG);
        out.extend_from_slice(&encode_i64(*value));
      }
      Self::Common(raw) => out.extend_from_slice(raw),
    }
  }

  /// Whether this is a common (clustered) handle.
  #[inline]
  pub fn is_common(&self) -> bool {
    matches!(self, Self::Common(_))
  }
}

/// Decodes the handle tail of a non-unique index key.
///
/// A tagged nine-byte tail is an integer handle; every other tail is a common
/// handle in its memcomparable form.
pub fn decode_index_tail(tail: &[u8]) -> Handle {
  if tail.len() == INDEX_INT_HANDLE_LEN
    && tail.first() == Some(&INT_TAG)
    && let Ok(value) = decode_i64(&tail[1..])
  {
    Handle::Int(value)
  } else {
    Handle::Common(tail.to_vec())
  }
}

/// Encodes the value of a unique clustered index entry.
///
/// An `IntHandle` stays at its native eight-byte big-endian width; a
/// `CommonHandle` always gets the versioned header so TiKV never mistakes a
/// short handle for the legacy `IntHandle` layout.
pub fn encode_unique_value(handle: &Handle) -> Result<Vec<u8>> {
  match handle {
    Handle::Int(value) => Ok(value.to_be_bytes().to_vec()),
    Handle::Common(raw) => Ok(encode_common_handle_index_value(raw)?.into_vec()),
  }
}

/// Decodes a TiKV unique-index value back into its handle.
pub fn decode_unique_value(value: &[u8]) -> Result<Handle> {
  // TiKV only inspects the clustered v1 header above
  // `MAX_OLD_ENCODED_VALUE_LEN`, so an eight-byte payload is always an
  // `IntHandle` even when its bytes happen to start with the header prefix.
  if value.len() > MAX_OLD_ENCODED_VALUE_LEN && value.starts_with(&[0, 125, 1, 127]) {
    let len_raw = value
      .get(4..CLUSTERED_VALUE_HEAD_LEN)
      .ok_or(Error::CorruptEntry("clustered value header"))?;
    let mut len_buf = [0_u8; 2];
    len_buf.copy_from_slice(len_raw);
    let len = usize::from(u16::from_be_bytes(len_buf));
    let raw = value
      .get(CLUSTERED_VALUE_HEAD_LEN..CLUSTERED_VALUE_HEAD_LEN + len)
      .ok_or(Error::CorruptEntry("clustered handle bytes"))?;
    if value.len() != CLUSTERED_VALUE_HEAD_LEN + len {
      return Err(Error::CorruptEntry("clustered value trailing bytes"));
    }
    return Ok(Handle::Common(raw.to_vec()));
  }
  if value.len() == INT_HANDLE_LEN {
    let mut raw = [0_u8; INT_HANDLE_LEN];
    raw.copy_from_slice(value);
    return Ok(Handle::Int(i64::from_be_bytes(raw)));
  }
  Err(Error::CorruptEntry("unknown unique index value"))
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
    Datum::Array(_) | Datum::Interval(_) | Datum::TimeTz(..) => {
      return Err(Error::InvalidSpec("unsupported index key type"));
    }
  })
}

/// Converts one SQL value into the lossless payload used by `INCLUDE`
/// columns.
///
/// Unlike [`key_datum`] this form never normalizes or drops precision: values
/// whose comparable encoding is deliberately lossy (numeric scale, wide
/// integers, temporal and container types) become raw bytes and decode back as
/// [`ScalarValue::Raw`].
pub fn include_datum(value: Datum<'_>) -> Result<KeyDatum<'_>> {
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
    Datum::Int128(value) => KeyDatum::Bytea(Cow::Owned(value.to_be_bytes().to_vec())),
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
    Datum::Numeric(value) => {
      let mut out = Vec::with_capacity(24);
      value.write_text_bytes(&mut out);
      KeyDatum::Bytea(Cow::Owned(out))
    }
    Datum::Inet(value) => KeyDatum::Bytea(Cow::Owned(value.to_string().into_bytes())),
    Datum::Jsonb(value) => KeyDatum::Bytea(Cow::Borrowed(value)),
    Datum::TimeTz(micro, offset) => {
      let mut out = Vec::with_capacity(12);
      out.extend_from_slice(&micro.to_be_bytes());
      out.extend_from_slice(&offset.to_be_bytes());
      KeyDatum::Bytea(Cow::Owned(out))
    }
    Datum::Interval(value) => {
      let mut out = Vec::with_capacity(16);
      out.extend_from_slice(&value.month.to_be_bytes());
      out.extend_from_slice(&value.day.to_be_bytes());
      out.extend_from_slice(&value.micro.to_be_bytes());
      KeyDatum::Bytea(Cow::Owned(out))
    }
    Datum::Array(value) => KeyDatum::Bytea(Cow::Borrowed(value.as_bytes())),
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
  let (negative, digit_str) = match coef_text.strip_prefix('-') {
    Some(rest) => (true, rest),
    None => (false, coef_text.as_str()),
  };
  if digit_str == "0" {
    out.push(ZERO);
    return out;
  }
  // Value = 0.<digits> * 10^exponent, where `exponent` is the decimal point
  // position after the first significant digit.
  let exponent = i128::try_from(digit_str.len()).unwrap_or(i128::MAX) - i128::from(exp);
  let exponent = i64::try_from(exponent).unwrap_or(if exponent < 0 { i64::MIN } else { i64::MAX });
  let mut body = Vec::with_capacity(9 + digit_str.len());
  body.extend_from_slice(&(exponent as u64 ^ (1_u64 << 63)).to_be_bytes());
  body.extend_from_slice(digit_str.as_bytes());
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
  encode_key(&key_datum(value)?, out)?;
  Ok(())
}

/// Encodes one lossless `INCLUDE` value payload.
pub fn encode_value_datum(value: Datum<'_>, out: &mut Vec<u8>) -> Result<()> {
  encode_value(&include_datum(value)?, out)?;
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
pub fn scalar(value: KeyDatum<'_>) -> Result<ScalarValue> {
  Ok(match value {
    KeyDatum::Null => ScalarValue::Null,
    KeyDatum::Int(value) => ScalarValue::Int(value),
    KeyDatum::Uint(value) => ScalarValue::Uint(value),
    KeyDatum::Float(value) => ScalarValue::Float(value),
    KeyDatum::Duration(value) => ScalarValue::Int(value),
    KeyDatum::Bytea(raw) => ScalarValue::Raw(raw.into_owned()),
    KeyDatum::Decimal(raw) | KeyDatum::Json(raw) => ScalarValue::Raw(raw.to_vec()),
    KeyDatum::Vector(vector) => ScalarValue::Vector(vector_of(vector.as_raw())),
    KeyDatum::Min | KeyDatum::Max => {
      return Err(Error::CorruptEntry("sentinel datum in an index entry"));
    }
  })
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
    out.push(scalar(value)?);
  }
  Ok((out, data.to_vec()))
}

/// Decodes every non-comparable datum in a value payload.
pub fn decode_value_datum_li(raw: &[u8]) -> Result<Vec<ScalarValue>> {
  let mut data = raw;
  let mut out = Vec::new();
  while !data.is_empty() {
    let value = decode(&mut data)?;
    out.push(scalar(value)?);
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
pub(crate) fn index_id_of(index_id: IndexId) -> Result<i64> {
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

/// One encoded index mutation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexEntry {
  /// Full logical index key.
  pub key: Vec<u8>,
  /// Index value.
  pub value: Vec<u8>,
}

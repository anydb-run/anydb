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

use anydb_base::{Datum, HandleKind, IndexId, KeyRange, ScopeId, SqlType};
use anydb_catalog::FIRST_USER_PHYS_TABLE_ID;
use anydb_int::{ExtInt, Int128, Uint128};
use anydb_tuple::{
  BYTEA_TAG, INT_HANDLE_LEN, INT_TAG, KeyDatum, MAX_TAG, NON_UNIQUE_INDEX_VALUE, TupleBuf,
  VectorFloat32Ref, datum_len, decode, decode_i64, encode_common_handle_index_value, encode_i64,
  encode_key, encode_numeric_key_into, encode_scope_datum, encode_value, push_index_prefix,
  scope_index_range,
};
use smallvec::SmallVec;

use crate::error::{Error, Result};

/// Whether the comparable index key encoding preserves PostgreSQL ordering.
///
/// JSONB keys use canonical text, which is exact for equality but not for
/// PostgreSQL's structural ordering, so range bounds and ordered scans must
/// not rely on the index for it. Vector keys use the order-preserving
/// comparable encoding, so they keep element order and canonical equality.
#[inline]
pub const fn index_key_order_preserving(ty: SqlType) -> bool {
  !matches!(ty, SqlType::Jsonb)
}

/// Local value tag of a non-unique index that carries `INCLUDE` columns.
pub const LOCAL_INCLUDE_TAG: u8 = 0x02;
/// Local value tag of a unique index that carries `INCLUDE` columns.
pub const LOCAL_UNIQUE_INCLUDE_TAG: u8 = 0x03;
/// Width of `tail_len | 125 | 1 | 127 | u16_be(len)`.
pub const CLUSTERED_VALUE_HEAD_LEN: usize = 6;
/// Width of the local unique `INCLUDE` value header `tag | common | u16_le(len)`.
pub(crate) const LOCAL_UNIQUE_INCLUDE_HEAD_LEN: usize = 4;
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
  /// The table's persisted [`HandleKind`] decides the layout, so an eight-byte
  /// common handle is never decoded as an integer handle.
  pub fn from_pk_suffix(pk_tuple: &[u8], kind: HandleKind) -> Result<Self> {
    match kind {
      HandleKind::IntHandle => {
        if pk_tuple.len() != INT_HANDLE_LEN {
          return Err(Error::CorruptEntry("integer handle suffix width"));
        }
        Ok(Self::Int(decode_i64(pk_tuple)?))
      }
      HandleKind::CommonHandle => Ok(Self::Common(pk_tuple.to_vec())),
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

  /// Number of bytes [`Self::write_index_tail`] appends.
  #[inline]
  pub fn index_tail_len(&self) -> usize {
    match self {
      Self::Int(_) => INDEX_INT_HANDLE_LEN,
      Self::Common(raw) => raw.len(),
    }
  }

  /// Writes the non-unique index key tail into a key or value buffer.
  ///
  /// TiKV 9 `IndexScanExecutor::decode_int_handle_from_key` requires the
  /// leading `INT_TAG`; a common handle stays in its memcomparable form.
  pub fn write_index_tail<B: TupleBuf>(&self, out: &mut B) {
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

/// Hash hint of the HNSW graph node of one row handle.
///
/// An integer handle uses its two's-complement bit pattern, so a negative
/// primary key has exactly one encoding across backfill, update and delete.
///
/// A common handle is an arbitrary byte string, so this function can only hash
/// its base-row bytes; two handles may share one hint. Callers that own a graph
/// must address it through [`crate::KvHnswIndex::bind_node`], which keeps the
/// persisted handle mapping authoritative and re-hashes a colliding hint instead
/// of overwriting another row's node.
pub fn hnsw_node_id(handle: &Handle) -> u64 {
  match handle {
    Handle::Int(value) => *value as u64,
    Handle::Common(_) => ihash::hash64(&handle.encode_handle()),
  }
}

/// Validates the handle tail of a non-unique index key without allocating.
pub(crate) fn validate_index_tail(tail: &[u8], kind: HandleKind) -> Result<()> {
  match kind {
    HandleKind::IntHandle => {
      if tail.len() != INDEX_INT_HANDLE_LEN || tail.first() != Some(&INT_TAG) {
        return Err(Error::CorruptEntry("integer handle tail width"));
      }
      let _ = decode_i64(&tail[1..])?;
      Ok(())
    }
    HandleKind::CommonHandle => {
      if tail.is_empty() {
        return Err(Error::CorruptEntry("empty common handle tail"));
      }
      Ok(())
    }
  }
}

/// Decodes the handle tail of a non-unique index key.
///
/// The persisted [`HandleKind`] selects the layout: an integer handle must be
/// the tagged nine-byte tail, while a common handle keeps its memcomparable
/// bytes verbatim. The width alone never decides the kind.
pub fn decode_index_tail(tail: &[u8], kind: HandleKind) -> Result<Handle> {
  validate_index_tail(tail, kind)?;
  match kind {
    HandleKind::IntHandle => Ok(Handle::Int(decode_i64(&tail[1..])?)),
    HandleKind::CommonHandle => Ok(Handle::Common(tail.to_vec())),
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

/// Validates and returns the common-handle slice inside a unique value.
fn unique_common_slice(value: &[u8]) -> Result<&[u8]> {
  if !value.starts_with(&[0, 125, 1, 127]) {
    return Err(Error::CorruptEntry("common unique value header"));
  }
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
  Ok(raw)
}

/// Validates a TiKV unique-index value without allocating a [`Handle`].
pub(crate) fn validate_unique_value(value: &[u8], kind: HandleKind) -> Result<()> {
  match kind {
    HandleKind::IntHandle => {
      if value.len() != INT_HANDLE_LEN {
        return Err(Error::CorruptEntry("integer unique value width"));
      }
      Ok(())
    }
    HandleKind::CommonHandle => {
      let _ = unique_common_slice(value)?;
      Ok(())
    }
  }
}

/// Decodes a TiKV unique-index value back into its handle.
///
/// [`HandleKind::IntHandle`] expects the bare eight-byte big-endian value and
/// [`HandleKind::CommonHandle`] expects the versioned clustered header.
pub fn decode_unique_value(value: &[u8], kind: HandleKind) -> Result<Handle> {
  match kind {
    HandleKind::IntHandle => {
      if value.len() != INT_HANDLE_LEN {
        return Err(Error::CorruptEntry("integer unique value width"));
      }
      let mut raw = [0_u8; INT_HANDLE_LEN];
      raw.copy_from_slice(value);
      Ok(Handle::Int(i64::from_be_bytes(raw)))
    }
    HandleKind::CommonHandle => Ok(Handle::Common(unique_common_slice(value)?.to_vec())),
  }
}

/// Maps a `date` day count onto the signed key space.
///
/// `i32::MAX`/`i32::MIN` are the PostgreSQL infinity sentinels; promoting them
/// to the `i64` extremes keeps `-infinity < every finite day < infinity` in the
/// index order while remaining unambiguous against finite day counts.
#[inline]
const fn date_key(days: i32) -> i64 {
  if days == i32::MAX {
    i64::MAX
  } else if days == i32::MIN {
    i64::MIN
  } else {
    days as i64
  }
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
    Datum::Int128(value) => {
      let mut raw = [0_u8; 16];
      Int128::new(value.get())
        .encode_memcmp(&mut raw)
        .map_err(|_| Error::InvalidSpec("i128 key encoding"))?;
      KeyDatum::Bytea(Cow::Owned(raw.to_vec()))
    }
    Datum::Uint128(value) => {
      let mut raw = [0_u8; 16];
      Uint128::new(value.get())
        .encode_memcmp(&mut raw)
        .map_err(|_| Error::InvalidSpec("u128 key encoding"))?;
      KeyDatum::Bytea(Cow::Owned(raw.to_vec()))
    }
    Datum::Float4(value) => KeyDatum::Float(f64::from(value)),
    Datum::Float8(value) => KeyDatum::Float(value),
    Datum::Text(value) => KeyDatum::Bytea(Cow::Borrowed(value.as_bytes())),
    Datum::Bytea(value) => KeyDatum::Bytea(Cow::Borrowed(value)),
    Datum::Uuid(value) => KeyDatum::Bytea(Cow::Owned(value.as_bytes().to_vec())),
    Datum::Date(value) => KeyDatum::Int(date_key(value)),
    Datum::Time(value) => KeyDatum::Int(value),
    Datum::Timestamp(value) => KeyDatum::Int(value.as_microsecond()),
    Datum::Oid(value) => KeyDatum::Uint(u64::from(value)),
    Datum::Vector(value) => {
      KeyDatum::Vector(VectorFloat32Ref::from_f32(value).map_err(|_| Error::InvalidVector)?)
    }
    Datum::Numeric(value) => {
      let mut out = Vec::with_capacity(24);
      encode_numeric_key_into(value, &mut out)?;
      KeyDatum::Bytea(Cow::Owned(out))
    }
    Datum::Inet(value) => {
      // The byte order mirrors `anydb_base::inet_cmp`: family, masked network
      // prefix, mask length, then the whole unmasked address.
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
    // Canonical equality bytes make numerically equal documents share one key,
    // so uniqueness, equality probes and deletes agree on the same entry.
    Datum::Jsonb(value) => {
      let mut out = Vec::with_capacity(value.as_bytes().len());
      value.write_canonical_key(&mut out);
      KeyDatum::Bytea(Cow::Owned(out))
    }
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
    Datum::Int128(value) => KeyDatum::Bytea(Cow::Owned(value.get().to_be_bytes().to_vec())),
    Datum::Uint128(value) => KeyDatum::Bytea(Cow::Owned(value.get().to_be_bytes().to_vec())),
    Datum::Float4(value) => KeyDatum::Float(f64::from(value)),
    Datum::Float8(value) => KeyDatum::Float(value),
    Datum::Text(value) => KeyDatum::Bytea(Cow::Borrowed(value.as_bytes())),
    Datum::Bytea(value) => KeyDatum::Bytea(Cow::Borrowed(value)),
    Datum::Uuid(value) => KeyDatum::Bytea(Cow::Owned(value.as_bytes().to_vec())),
    Datum::Date(value) => KeyDatum::Int(date_key(value)),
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
    Datum::Jsonb(value) => KeyDatum::Bytea(Cow::Borrowed(value.as_bytes())),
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

impl ScalarValue {
  /// Whether a key column of `ty` can be losslessly reconstructed from an index key.
  ///
  /// Normalized keys (`float`, `numeric`, `jsonb`, `inet`) and collation-sensitive
  /// text keys stay on the base-table lookup path; integer keys keep their exact
  /// value in both local index keys and TiKV coprocessor responses.
  #[inline]
  pub const fn is_covering_key_type(ty: SqlType) -> bool {
    matches!(
      ty,
      SqlType::Bool
        | SqlType::Int1
        | SqlType::Int2
        | SqlType::Year
        | SqlType::Int4
        | SqlType::Int8
        | SqlType::Uint1
        | SqlType::Uint2
        | SqlType::Uint4
        | SqlType::Xid
        | SqlType::Cid
        | SqlType::Uint8
        | SqlType::Set64
        | SqlType::Oid
    )
  }

  /// Whether an `INCLUDE` column of `ty` can be losslessly reconstructed from an index value.
  #[inline]
  pub const fn is_covering_include_type(ty: SqlType) -> bool {
    Self::is_covering_key_type(ty)
      || matches!(
        ty,
        SqlType::Int128
          | SqlType::Uint128
          | SqlType::Float4
          | SqlType::BinaryFloat
          | SqlType::Float8
          | SqlType::BinaryDouble
          | SqlType::Text
          | SqlType::Varchar
          | SqlType::Char
          | SqlType::Bpchar
          | SqlType::Name
          | SqlType::Clob
          | SqlType::Json
          | SqlType::Bytea
          | SqlType::Raw
          | SqlType::Blob
          | SqlType::Uuid
          | SqlType::Date
          | SqlType::Time
          | SqlType::Timestamp
          | SqlType::TimestampTz
          | SqlType::TimeTz
          | SqlType::Interval
          | SqlType::Numeric
          | SqlType::Money
          | SqlType::Inet
          | SqlType::Cidr
          | SqlType::Jsonb
          | SqlType::Vector
      )
      || ty.is_array()
  }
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

/// Validates the declared number of `INCLUDE` datums without allocating.
pub(crate) fn validate_include_value(raw: &[u8], expected_len: usize) -> Result<()> {
  let mut data = raw;
  let mut count = 0usize;
  while !data.is_empty() {
    let _ = decode(&mut data)?;
    count += 1;
  }
  if count != expected_len {
    return Err(Error::CorruptEntry("include column count mismatch"));
  }
  Ok(())
}

/// Skips one encoded datum without allocating after rejecting sentinel tags.
fn skip_entry_datum(data: &[u8]) -> Result<&[u8]> {
  if data.first() == Some(&MAX_TAG) || (data.len() == 1 && data[0] == BYTEA_TAG) {
    return Err(Error::CorruptEntry("sentinel datum in an index entry"));
  }
  let len = datum_len(data)?;
  data
    .get(len..)
    .ok_or(Error::CorruptEntry("truncated datum in an index entry"))
}

/// Decodes only the sorted `need_pos_li` key columns from `raw` into `out`.
///
/// Unrequested columns are skipped without allocating and the unconsumed handle
/// tail is returned along with whether any key column was `NULL`.
pub(crate) fn decode_covering_key_into<'a>(
  raw: &'a [u8],
  count: usize,
  need_pos_li: &[usize],
  out: &mut Vec<ScalarValue>,
) -> Result<(bool, &'a [u8])> {
  out.clear();
  let mut data = raw;
  let mut any_null = false;
  let mut next_idx = 0usize;
  for pos in 0..count {
    any_null |= data.first() == Some(&0x00);
    if need_pos_li.get(next_idx) == Some(&pos) {
      let value = decode(&mut data)?;
      out.push(scalar(value)?);
      next_idx += 1;
    } else {
      data = skip_entry_datum(data)?;
    }
  }
  if next_idx != need_pos_li.len() {
    return Err(Error::InvalidSpec("covering key position out of range"));
  }
  Ok((any_null, data))
}

/// `(is_common, handle_bytes, include_raw)` split from a unique `INCLUDE` value.
pub(crate) type LocalUniqueInclude<'a> = (bool, &'a [u8], &'a [u8]);

/// Validates and splits `(is_common, handle_bytes, include_raw)` of a unique `INCLUDE` value.
pub(crate) fn split_local_unique_include(value: &[u8]) -> Result<LocalUniqueInclude<'_>> {
  let common = match value.get(1) {
    Some(0) => false,
    Some(1) => true,
    Some(_) => return Err(Error::CorruptEntry("local unique include flag")),
    None => return Err(Error::CorruptEntry("local unique include header")),
  };
  let len_raw = value
    .get(2..LOCAL_UNIQUE_INCLUDE_HEAD_LEN)
    .ok_or(Error::CorruptEntry("local unique include header"))?;
  let len = usize::from(u16::from_le_bytes([len_raw[0], len_raw[1]]));
  let handle_byte = value
    .get(LOCAL_UNIQUE_INCLUDE_HEAD_LEN..LOCAL_UNIQUE_INCLUDE_HEAD_LEN + len)
    .ok_or(Error::CorruptEntry("local unique include handle"))?;
  let include_raw = value
    .get(LOCAL_UNIQUE_INCLUDE_HEAD_LEN + len..)
    .ok_or(Error::CorruptEntry("local unique include payload"))?;
  if common && handle_byte.is_empty() {
    return Err(Error::CorruptEntry("empty common handle"));
  }
  if !common && (handle_byte.len() != INDEX_INT_HANDLE_LEN || handle_byte.first() != Some(&INT_TAG))
  {
    return Err(Error::CorruptEntry("local unique integer handle width"));
  }
  Ok((common, handle_byte, include_raw))
}

/// Validates a non-partitioned value layout and returns its `INCLUDE` slice when present.
pub(crate) fn covering_include_raw(
  unique: bool,
  has_include: bool,
  handle_kind: HandleKind,
  payload: &[u8],
  has_tail: bool,
) -> Result<Option<&[u8]>> {
  let first = payload.first().copied();
  match (unique, has_tail, has_include) {
    (true, true, true) => {
      if first != Some(LOCAL_INCLUDE_TAG) {
        return Err(Error::CorruptEntry(
          "demoted unique entry has no include tag",
        ));
      }
      Ok(Some(&payload[1..]))
    }
    (true, false, true) => {
      if first != Some(LOCAL_UNIQUE_INCLUDE_TAG) {
        return Err(Error::CorruptEntry("unique include entry has no tag"));
      }
      Ok(Some(split_local_unique_include(payload)?.2))
    }
    (true, false, false) => {
      validate_unique_value(payload, handle_kind)?;
      Ok(None)
    }
    (false, false, _) => Err(Error::CorruptEntry("non-unique entry has no handle tail")),
    (false, true, true) => {
      if first != Some(LOCAL_INCLUDE_TAG) {
        return Err(Error::CorruptEntry("covered entry has no include tag"));
      }
      Ok(Some(&payload[1..]))
    }
    (_, true, false) => {
      if payload == NON_UNIQUE_INDEX_VALUE.as_slice() {
        Ok(None)
      } else {
        Err(Error::CorruptEntry("unexpected non-unique index value"))
      }
    }
  }
}

/// Decodes only the sorted `need_pos_li` `INCLUDE` columns from `raw` into `out`.
///
/// When `need_pos_li` is empty this returns immediately without decoding the
/// payload so key-only covering scans avoid per-row value allocation.
pub(crate) fn decode_covering_value_into(
  raw: &[u8],
  expected_len: usize,
  need_pos_li: &[usize],
  out: &mut Vec<ScalarValue>,
) -> Result<()> {
  out.clear();
  if need_pos_li.is_empty() {
    return Ok(());
  }
  let mut data = raw;
  let mut next_idx = 0usize;
  for pos in 0..expected_len {
    if data.is_empty() {
      return Err(Error::CorruptEntry("include column count mismatch"));
    }
    if need_pos_li.get(next_idx) == Some(&pos) {
      let value = decode(&mut data)?;
      out.push(scalar(value)?);
      next_idx += 1;
    } else {
      data = skip_entry_datum(data)?;
    }
  }
  if next_idx != need_pos_li.len() {
    return Err(Error::InvalidSpec("covering include position out of range"));
  }
  if !data.is_empty() {
    return Err(Error::CorruptEntry("include column count mismatch"));
  }
  Ok(())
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
  push_index_prefix(out, phys_table_id, index_id_of(index_id)?);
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

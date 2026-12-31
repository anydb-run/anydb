//! Index keys, clustered-index values and handle decoding.
//!
//! Keys are `b't' || u64_be(phys_id) || b'i' || u64_be(index_id) || {key columns}{handle?}`. Unique
//! common-handle values always carry the versioned
//! `IndexValueForClusteredIndexVersion1` header, even when the handle is short.
//!
//! A unique integer handle value is written as a raw big-endian `i64` and a
//! non-unique integer handle key tail as `[INT_TAG, encode_i64(v)]`.
//!
//! Hot key construction writes into a reusable `SmallVec<[u8; 96]>`, so the
//! intermediate column and handle bytes never allocate.

use anydb_base::{HandleKind, IndexId, KeyRange};
use anydb_catalog::FIRST_USER_PHYS_TABLE_ID;
use anydb_spi_type::SqlType;
use anydb_tuple::{
  INT_HANDLE_LEN, INT_TAG, TupleBuf, decode_common_handle_index_value,
  encode_common_handle_index_value, push_index_prefix,
};
use ordkey::{decode_i64_arr, encode_i64_arr};
use smallvec::SmallVec;

use crate::error::{Error, Result};

mod codec;

pub(crate) use codec::{
  decode_covering_key_into, decode_covering_value_into, decode_key_datum_li, parse_entry_value,
  skip_key_cols, validate_include_value,
};
pub use codec::{
  decode_value_datum_li, encode_key_col_into, encode_value_datum, include_datum, key_datum,
};

/// Whether the comparable index key encoding preserves PostgreSQL ordering.
///
/// JSONB keys use canonical text, which is exact for equality but not for
/// PostgreSQL's structural ordering, so range bounds and ordered scans must
/// not rely on the index for it. Vector keys use the order-preserving
/// comparable encoding, so they keep element order and canonical equality.
#[inline]
pub const fn index_key_order_preserving(ty: SqlType) -> bool {
  !matches!(
    ty,
    SqlType::Jsonb
      | SqlType::Citext
      | SqlType::Hstore
      | SqlType::TsVector
      | SqlType::TsQuery
      | SqlType::Int4Range
      | SqlType::Int8Range
      | SqlType::NumRange
      | SqlType::TsRange
      | SqlType::TsTzRange
      | SqlType::DateRange
      | SqlType::Int4MultiRange
      | SqlType::Int8MultiRange
      | SqlType::NumMultiRange
      | SqlType::TsMultiRange
      | SqlType::TsTzMultiRange
      | SqlType::DateMultiRange
  )
}

/// Local value tag of a non-unique index that carries `INCLUDE` columns.
pub const LOCAL_INCLUDE_TAG: u8 = 0x02;
/// Local value tag of a unique index that carries `INCLUDE` columns.
pub const LOCAL_UNIQUE_INCLUDE_TAG: u8 = 0x04;
/// Width of a local unique `INCLUDE` integer header `tag | i64_be`.
pub(crate) const LOCAL_UNIQUE_INCLUDE_INT_HEAD_LEN: usize = 1 + INT_HANDLE_LEN;
/// Width of a local unique `INCLUDE` common header `tag | u16_le(len)`.
pub(crate) const LOCAL_UNIQUE_INCLUDE_COMMON_HEAD_LEN: usize = 3;
/// Width of one tagged non-unique integer handle key tail.
pub const INDEX_INT_HANDLE_LEN: usize = 1 + INT_HANDLE_LEN;

/// Stack buffer for one logical index key.
pub type IndexKeyBuf = SmallVec<[u8; 96]>;

/// Physical handle of one index entry.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Handle {
  /// Sixty-four-bit integer primary key.
  Int(i64),
  /// Memcomparable common handle for clustered primary keys.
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
        let raw: [u8; INT_HANDLE_LEN] = pk_tuple
          .try_into()
          .map_err(|_| Error::CorruptEntry("integer handle suffix width"))?;
        Ok(Self::Int(decode_i64_arr(raw)))
      }
      HandleKind::CommonHandle => Ok(Self::Common(pk_tuple.to_vec())),
    }
  }

  /// Bytes appended to a base-table row key.
  ///
  /// Base-table row keys use the bare comparable `i64` for an integer handle,
  /// so this form must not carry the index key tail tag.
  pub fn encode_handle(&self) -> Vec<u8> {
    match self {
      Self::Int(value) => encode_i64_arr(*value).to_vec(),
      Self::Common(raw) => raw.clone(),
    }
  }

  /// Byte length [`Self::write_handle`] writes.
  #[inline]
  pub fn encoded_len(&self) -> usize {
    match self {
      Self::Int(_) => INT_HANDLE_LEN,
      Self::Common(raw) => raw.len(),
    }
  }

  /// Writes the base-table row-key handle suffix into `out` without allocating.
  #[inline]
  pub fn write_handle(&self, out: &mut Vec<u8>) {
    match self {
      Self::Int(value) => out.extend_from_slice(&encode_i64_arr(*value)),
      Self::Common(raw) => out.extend_from_slice(raw),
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
  /// Decoding an integer handle key tail requires the leading `INT_TAG`; a
  /// common handle stays in its memcomparable form.
  pub fn write_index_tail<B: TupleBuf>(&self, out: &mut B) {
    match self {
      Self::Int(value) => {
        out.push(INT_TAG);
        out.extend_from_slice(&encode_i64_arr(*value));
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
/// An integer handle uses its two's-complement bit pattern; a common handle
/// hashes its base-row bytes, so two handles may share one hint. Callers that
/// own a graph address it through [`crate::KvHnswIndex::bind_node`], which keeps
/// the persisted mapping authoritative and re-hashes collisions.
pub fn hnsw_node_id(handle: &Handle) -> u64 {
  match handle {
    Handle::Int(value) => *value as u64,
    Handle::Common(raw) => ihash::hash64(raw),
  }
}

/// Borrowed handle extracted from a persisted index entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum HandleRef<'a> {
  /// Sixty-four-bit signed integer handle.
  Int(i64),
  /// Memcomparable common handle bytes.
  Common(&'a [u8]),
}

impl HandleRef<'_> {
  /// Materializes this borrowed handle into an owned [`Handle`].
  #[inline]
  pub fn to_owned_handle(self) -> Handle {
    match self {
      Self::Int(value) => Handle::Int(value),
      Self::Common(raw) => Handle::Common(raw.to_vec()),
    }
  }
}

/// Validates the handle tail of a non-unique index key without allocating.
pub(crate) fn validate_index_tail(tail: &[u8], kind: HandleKind) -> Result<()> {
  match kind {
    HandleKind::IntHandle => {
      if tail.len() != INDEX_INT_HANDLE_LEN || tail.first() != Some(&INT_TAG) {
        return Err(Error::CorruptEntry("integer handle tail width"));
      }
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

/// Decodes the handle tail of a non-unique index key without allocating.
///
/// The persisted [`HandleKind`] selects the layout: an integer handle must be
/// the tagged nine-byte tail, while a common handle keeps its memcomparable
/// bytes verbatim. The width alone never decides the kind.
pub fn decode_index_tail_ref(tail: &[u8], kind: HandleKind) -> Result<HandleRef<'_>> {
  validate_index_tail(tail, kind)?;
  match kind {
    HandleKind::IntHandle => {
      let raw: [u8; INT_HANDLE_LEN] = tail[1..]
        .try_into()
        .map_err(|_| Error::CorruptEntry("integer index handle suffix width"))?;
      Ok(HandleRef::Int(decode_i64_arr(raw)))
    }
    HandleKind::CommonHandle => Ok(HandleRef::Common(tail)),
  }
}

/// Decodes the handle tail of a non-unique index key.
///
/// The persisted [`HandleKind`] selects the layout: an integer handle must be
/// the tagged nine-byte tail, while a common handle keeps its memcomparable
/// bytes verbatim. The width alone never decides the kind.
pub fn decode_index_tail(tail: &[u8], kind: HandleKind) -> Result<Handle> {
  decode_index_tail_ref(tail, kind).map(HandleRef::to_owned_handle)
}

/// Encodes the value of a unique clustered index entry.
///
/// An `IntHandle` stays at its native eight-byte big-endian width; a
/// `CommonHandle` always gets the versioned header so a short handle is never
/// mistaken for the legacy `IntHandle` layout.
pub fn encode_unique_value(handle: &Handle) -> Result<Vec<u8>> {
  match handle {
    Handle::Int(value) => Ok(value.to_be_bytes().to_vec()),
    Handle::Common(raw) => Ok(encode_common_handle_index_value(raw)?.into_vec()),
  }
}

/// Decodes a unique-index value without allocating.
pub(crate) fn decode_unique_value_ref(value: &[u8], kind: HandleKind) -> Result<HandleRef<'_>> {
  match kind {
    HandleKind::IntHandle => {
      let (&raw, rest) = value
        .split_first_chunk::<INT_HANDLE_LEN>()
        .ok_or(Error::CorruptEntry("integer unique value width"))?;
      if !rest.is_empty() {
        return Err(Error::CorruptEntry("integer unique value width"));
      }
      Ok(HandleRef::Int(i64::from_be_bytes(raw)))
    }
    HandleKind::CommonHandle => Ok(HandleRef::Common(
      decode_common_handle_index_value(value)
        .map_err(|_| Error::CorruptEntry("clustered value"))?,
    )),
  }
}

/// Decodes a unique-index value back into its handle.
///
/// [`HandleKind::IntHandle`] expects the bare eight-byte big-endian value and
/// [`HandleKind::CommonHandle`] expects the versioned clustered header.
pub fn decode_unique_value(value: &[u8], kind: HandleKind) -> Result<Handle> {
  decode_unique_value_ref(value, kind).map(HandleRef::to_owned_handle)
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
  /// value in both local index keys and covered index decode results.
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
          | SqlType::Citext
          | SqlType::Hstore
          | SqlType::Json
          | SqlType::Bytea
          | SqlType::Raw
          | SqlType::Blob
          | SqlType::Uuid
          | SqlType::Hash16
          | SqlType::Hash32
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
          | SqlType::MacAddr
          | SqlType::MacAddr8
          | SqlType::Bit
          | SqlType::VarBit
          | SqlType::TsVector
          | SqlType::TsQuery
          | SqlType::Jsonb
          | SqlType::Vector
      )
      || ty.is_array()
  }
}

/// Validates the physical identity shared by every index key helper.
pub fn validate_layout(phys_table_id: i64, index_id: IndexId) -> Result<()> {
  if phys_table_id < FIRST_USER_PHYS_TABLE_ID {
    return Err(Error::InvalidSpec("physical table id must be >= 4096"));
  }
  if index_id.get() > i64::MAX as u64 {
    return Err(Error::IdOverflow);
  }
  Ok(())
}

/// Index identifier as the signed width used in the key layout.
#[inline]
pub(crate) fn index_id_of(index_id: IndexId) -> Result<i64> {
  i64::try_from(index_id.get()).map_err(|_| Error::IdOverflow)
}

/// Writes the shared `t{phys}_i{index}` prefix into `out`.
pub fn index_prefix_into(
  phys_table_id: i64,
  index_id: IndexId,
  out: &mut IndexKeyBuf,
) -> Result<()> {
  validate_layout(phys_table_id, index_id)?;
  push_index_prefix(out, phys_table_id, index_id_of(index_id)?);
  Ok(())
}

/// Builds the shared `t{phys}_i{index}` prefix.
pub fn index_prefix(phys_table_id: i64, index_id: IndexId) -> Result<Vec<u8>> {
  let mut out = IndexKeyBuf::new();
  index_prefix_into(phys_table_id, index_id, &mut out)?;
  Ok(out.into_vec())
}

/// Half-open range covering every entry of one index.
pub fn index_range(phys_table_id: i64, index_id: IndexId) -> Result<KeyRange> {
  Ok(KeyRange::prefix_range(&index_prefix(
    phys_table_id,
    index_id,
  )?))
}

/// One encoded index mutation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexEntry {
  /// Full logical index key.
  pub key: Vec<u8>,
  /// Index value.
  pub value: Vec<u8>,
}

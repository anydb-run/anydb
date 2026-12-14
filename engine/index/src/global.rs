//! Global partition index value frame.
//!
//! A global index lives under the root physical table of a partition scheme, so
//! one probe must name both the index entry and the leaf that owns the row.
//! Every value therefore starts with the TiKV `EncodePartitionID` frame
//! `[version | PARTITION_ID_FLAG | memcomparable i64]` followed by the regular
//! local payload (`NON_UNIQUE_INDEX_VALUE`, `INCLUDE` columns, or the unique
//! handle). The frame is fixed width, so rebinding a moved row rewrites only
//! its first ten bytes and keeps every trailing column untouched.
//!
//! The layout mirrors `anydb_partition::scheme::global` byte for byte: that
//! crate writes the frame when it routes a global index value to one leaf, and
//! this crate must decode the very same bytes, so both sides share the version
//! byte, the flag and the memcomparable integer form.

use crate::error::{Error, Result};

/// TiKV `PartitionIDFlag` that introduces a target partition id.
pub const PARTITION_ID_FLAG: u8 = 126;

/// Version byte of the global index value frame.
pub const GLOBAL_INDEX_VALUE_VERSION: u8 = 1;

/// Encoded width of one global index value frame.
pub const GLOBAL_INDEX_VALUE_FRAME_LEN: usize = 10;

/// One decoded global index value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GlobalIndexValue<'a> {
  /// Physical table id of the leaf that owns the row.
  pub part_phys_table_id: i64,
  /// Local index payload that follows the frame.
  pub payload: &'a [u8],
}

/// Whether `value` carries the global index frame.
///
/// The length check keeps a bare eight-byte unique integer value from ever
/// being mistaken for a frame, because a frame is always at least ten bytes.
#[inline]
pub fn is_global_index_value(value: &[u8]) -> bool {
  value.len() >= GLOBAL_INDEX_VALUE_FRAME_LEN
    && value.first() == Some(&GLOBAL_INDEX_VALUE_VERSION)
    && value.get(1) == Some(&PARTITION_ID_FLAG)
}

/// Encodes one global index value frame in front of `payload`.
pub fn encode_global_index_value(part_phys_table_id: i64, payload: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(GLOBAL_INDEX_VALUE_FRAME_LEN + payload.len());
  out.push(GLOBAL_INDEX_VALUE_VERSION);
  out.push(PARTITION_ID_FLAG);
  out.extend_from_slice(&encode_int(part_phys_table_id));
  out.extend_from_slice(payload);
  out
}

/// Decodes the partition frame of one global index value.
pub fn decode_global_index_value(value: &[u8]) -> Result<GlobalIndexValue<'_>> {
  let mut rest = value;
  if rest.first() != Some(&GLOBAL_INDEX_VALUE_VERSION) {
    return Err(Error::CorruptEntry("global index value version"));
  }
  rest = &rest[1..];
  if rest.first() != Some(&PARTITION_ID_FLAG) {
    return Err(Error::CorruptEntry("global index value partition flag"));
  }
  rest = &rest[1..];
  let id_raw: [u8; 8] = rest
    .get(..8)
    .and_then(|chunk| chunk.try_into().ok())
    .ok_or(Error::CorruptEntry("global index value partition id"))?;
  Ok(GlobalIndexValue {
    part_phys_table_id: decode_int(&id_raw),
    payload: &rest[8..],
  })
}

/// Rewrites only the target leaf of one global index value.
///
/// The frame is validated before its id is replaced, so a moved row keeps its
/// `INCLUDE` columns while the entry points at the destination leaf.
pub fn rebind_global_index_value(value: &[u8], part_phys_table_id: i64) -> Result<Vec<u8>> {
  let frame = decode_global_index_value(value)?;
  Ok(encode_global_index_value(part_phys_table_id, frame.payload))
}

/// TiDB memcomparable `int64`: big-endian with the sign bit flipped, so byte
/// order matches signed integer order.
#[inline]
fn encode_int(value: i64) -> [u8; 8] {
  let mut out = value.to_be_bytes();
  out[0] ^= 0x80;
  out
}

/// Inverse of [`encode_int`].
#[inline]
fn decode_int(raw: &[u8; 8]) -> i64 {
  let mut out = *raw;
  out[0] ^= 0x80;
  i64::from_be_bytes(out)
}

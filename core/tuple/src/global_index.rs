//! Global partition index value frame.
//!
//! A global index lives under the root physical table of a partition scheme, so
//! one probe must name both the index entry and the leaf that owns the row.
//! Every value therefore starts with the TiKV `EncodePartitionID` frame
//! `[version | PARTITION_ID_FLAG | encode_i64(part_phys_table_id)]` followed by
//! the regular local payload (`NON_UNIQUE_INDEX_VALUE`, `INCLUDE` columns, or
//! the unique handle). The frame is fixed width, so rebinding a moved row
//! rewrites only its first ten bytes and keeps every trailing column untouched.

use core::{error::Error as CoreError, fmt, result};

use crate::key_codec::{ID_LEN, decode_i64, encode_i64};

/// TiKV `PartitionIDFlag` that introduces a target partition id.
pub const PARTITION_ID_FLAG: u8 = 126;

/// Version byte of the global index value frame.
pub const GLOBAL_INDEX_VALUE_VERSION: u8 = 1;

/// Encoded width of one global index value frame.
pub const GLOBAL_INDEX_VALUE_FRAME_LEN: usize = 2 + ID_LEN;

/// Why a global index value does not start with a valid partition frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GlobalIndexValueError {
  /// The value is empty.
  Empty,
  /// The first byte is not [`GLOBAL_INDEX_VALUE_VERSION`].
  Version,
  /// The second byte is not [`PARTITION_ID_FLAG`].
  Flag,
  /// The value ends before the eight-byte partition id.
  TruncatedId,
}

impl GlobalIndexValueError {
  /// Static reason carried by higher-layer error variants.
  pub const fn reason(self) -> &'static str {
    match self {
      Self::Empty => "empty value",
      Self::Version => "unsupported value version",
      Self::Flag => "missing partition id flag",
      Self::TruncatedId => "truncated partition id",
    }
  }
}

impl fmt::Display for GlobalIndexValueError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(self.reason())
  }
}

impl CoreError for GlobalIndexValueError {}

/// Result alias carrying [`GlobalIndexValueError`].
pub type GlobalIndexValueResult<T> = result::Result<T, GlobalIndexValueError>;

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

/// Encodes the global index value frame naming `part_phys_table_id`.
#[inline]
pub fn encode_partition_id(part_phys_table_id: i64) -> [u8; GLOBAL_INDEX_VALUE_FRAME_LEN] {
  let mut out = [0_u8; GLOBAL_INDEX_VALUE_FRAME_LEN];
  out[0] = GLOBAL_INDEX_VALUE_VERSION;
  out[1] = PARTITION_ID_FLAG;
  out[2..].copy_from_slice(&encode_i64(part_phys_table_id));
  out
}

/// Encodes one global index value frame in front of `payload`.
pub fn encode_global_index_value(part_phys_table_id: i64, payload: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(GLOBAL_INDEX_VALUE_FRAME_LEN + payload.len());
  out.extend_from_slice(&encode_partition_id(part_phys_table_id));
  out.extend_from_slice(payload);
  out
}

/// Decodes the partition frame of one global index value.
pub fn decode_global_index_value(value: &[u8]) -> GlobalIndexValueResult<GlobalIndexValue<'_>> {
  let (&version, rest) = value.split_first().ok_or(GlobalIndexValueError::Empty)?;
  if version != GLOBAL_INDEX_VALUE_VERSION {
    return Err(GlobalIndexValueError::Version);
  }
  let Some((&flag, rest)) = rest.split_first() else {
    return Err(GlobalIndexValueError::Flag);
  };
  if flag != PARTITION_ID_FLAG {
    return Err(GlobalIndexValueError::Flag);
  }
  let Some((id_raw, payload)) = rest.split_at_checked(ID_LEN) else {
    return Err(GlobalIndexValueError::TruncatedId);
  };
  let part_phys_table_id = decode_i64(id_raw).map_err(|_| GlobalIndexValueError::TruncatedId)?;
  Ok(GlobalIndexValue {
    part_phys_table_id,
    payload,
  })
}

/// Rewrites only the target leaf of one global index value.
///
/// The frame is validated before its id is replaced, so a moved row keeps its
/// `INCLUDE` columns while the entry points at the destination leaf.
pub fn rebind_global_index_value(
  value: &[u8],
  part_phys_table_id: i64,
) -> GlobalIndexValueResult<Vec<u8>> {
  let frame = decode_global_index_value(value)?;
  Ok(encode_global_index_value(part_phys_table_id, frame.payload))
}

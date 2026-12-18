//! Global partition index value frame.
//!
//! The frame codec lives in [`anydb_tuple`] so the index layer and the
//! partition directory decode the very same bytes from one implementation.
//! This module keeps the public index API and maps codec failures onto the
//! index error type.

pub use anydb_tuple::{
  GLOBAL_INDEX_VALUE_FRAME_LEN, GLOBAL_INDEX_VALUE_VERSION, GlobalIndexValue, PARTITION_ID_FLAG,
  encode_global_index_value, is_global_index_value,
};
use anydb_tuple::{
  GlobalIndexValueError as FrameError, decode_global_index_value as decode_frame,
  rebind_global_index_value as rebind_frame,
};

use crate::error::{Error, Result};

/// Decodes the partition frame of one global index value.
pub fn decode_global_index_value(value: &[u8]) -> Result<GlobalIndexValue<'_>> {
  decode_frame(value).map_err(map_error)
}

/// Rewrites only the target leaf of one global index value.
///
/// The frame is validated before its id is replaced, so a moved row keeps its
/// `INCLUDE` columns while the entry points at the destination leaf.
pub fn rebind_global_index_value(value: &[u8], part_phys_table_id: i64) -> Result<Vec<u8>> {
  rebind_frame(value, part_phys_table_id).map_err(map_error)
}

/// Maps a shared tuple codec failure onto the index error type.
fn map_error(error: FrameError) -> Error {
  Error::CorruptEntry(error.reason())
}

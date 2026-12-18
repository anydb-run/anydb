//! Global secondary-index routing for partitioned tables.
//!
//! A global index lives in the root physical table of its partition scheme, so
//! one index probe returns the target leaf instead of one probe per partition.
//! Every value starts with the shared `anydb_tuple` frame
//! `version | PartitionIDFlag(126) | encode_i64(part_phys_table_id)`, mirroring
//! TiDB's `EncodePartitionID`. The trailing payload (for example `INCLUDE`
//! columns) is left untouched, so rebinding a moved row rewrites only the
//! frame.
//!
//! `DROP PARTITION` scans the root index range and deletes every entry whose
//! decoded partition id belongs to the retired sub-tree, which keeps the global
//! index free of rows living in destroyed physical tables.

pub use anydb_tuple::{
  GLOBAL_INDEX_VALUE_FRAME_LEN as GLOBAL_INDEX_VALUE_LEN, GLOBAL_INDEX_VALUE_VERSION,
  PARTITION_ID_FLAG, encode_partition_id,
};
use anydb_tuple::{
  GlobalIndexValueError as FrameError, decode_global_index_value, rebind_global_index_value,
};

use crate::error::{Error, Result};

/// Decodes the target partition id of one global index value.
///
/// Bytes after the frame are the index value payload and are ignored.
pub fn decode_partition_id(value: &[u8]) -> Result<i64> {
  decode_global_index_value(value)
    .map(|frame| frame.part_phys_table_id)
    .map_err(map_error)
}

/// Rewrites the partition-id frame of one global index value.
///
/// The trailing payload is preserved, so a moved row keeps its `INCLUDE`
/// columns while the entry points at the destination leaf.
pub fn rebind_partition_id(value: &[u8], part_phys_table_id: i64) -> Result<Vec<u8>> {
  rebind_global_index_value(value, part_phys_table_id).map_err(map_error)
}

/// Entries of one global index that a `DROP PARTITION` must delete.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GlobalIndexCleanup {
  /// Root physical table that owns every global index entry.
  pub index_phys_table_id: i64,
  /// Leaf physical tables retired by the drop, sorted and deduplicated.
  pub drop_phys_li: Vec<i64>,
}

impl GlobalIndexCleanup {
  /// Builds a cleanup plan from the retired leaf tables.
  pub fn new(index_phys_table_id: i64, mut drop_phys_li: Vec<i64>) -> Self {
    drop_phys_li.sort_unstable();
    drop_phys_li.dedup();
    Self {
      index_phys_table_id,
      drop_phys_li,
    }
  }

  /// Whether one scanned global index value belongs to a dropped leaf.
  pub fn targets_dropped(&self, value: &[u8]) -> Result<bool> {
    let target = decode_partition_id(value)?;
    Ok(self.drop_phys_li.binary_search(&target).is_ok())
  }
}

/// Maps a shared tuple codec failure onto the partition error type.
fn map_error(error: FrameError) -> Error {
  Error::MalformedGlobalIndexValue(error.reason())
}

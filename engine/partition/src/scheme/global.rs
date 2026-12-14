//! Global secondary-index routing for partitioned tables.
//!
//! A global index lives in the root physical table of its partition scheme, so
//! one index probe returns the target leaf instead of one probe per partition.
//! Every value written by this crate starts with a versioned frame:
//! `version | PartitionIDFlag(126) | memcomparable i64`, mirroring TiDB's
//! `EncodePartitionID`. The trailing payload (for example `INCLUDE` columns) is
//! left untouched, so rebinding a moved row rewrites only the frame.
//!
//! `DROP PARTITION` scans the root index range and deletes every entry whose
//! decoded partition id belongs to the retired sub-tree, which keeps the global
//! index free of rows living in destroyed physical tables.

use crate::error::{Error, Result};

/// TiKV `PartitionIDFlag` that introduces a target partition id in an index
/// value.
pub const PARTITION_ID_FLAG: u8 = 126;

/// Version byte of the global index value frame written by this crate.
pub const GLOBAL_INDEX_VALUE_VERSION: u8 = 1;

/// Encoded width of one global index value frame.
pub const GLOBAL_INDEX_VALUE_LEN: usize = 10;

/// Encodes the global index value frame naming `part_phys_table_id`.
pub fn encode_partition_id(part_phys_table_id: i64) -> [u8; GLOBAL_INDEX_VALUE_LEN] {
  let mut out = [0_u8; GLOBAL_INDEX_VALUE_LEN];
  out[0] = GLOBAL_INDEX_VALUE_VERSION;
  out[1] = PARTITION_ID_FLAG;
  out[2..].copy_from_slice(&encode_int(part_phys_table_id));
  out
}

/// Decodes the target partition id of one global index value.
///
/// Bytes after the frame are the index value payload and are ignored.
pub fn decode_partition_id(value: &[u8]) -> Result<i64> {
  let (&version, rest) = value
    .split_first()
    .ok_or(Error::MalformedGlobalIndexValue("empty value"))?;
  if version != GLOBAL_INDEX_VALUE_VERSION {
    return Err(Error::MalformedGlobalIndexValue(
      "unsupported value version",
    ));
  }
  let (&flag, id_raw) = rest.split_first().ok_or(Error::MalformedGlobalIndexValue(
    "missing partition id flag",
  ))?;
  if flag != PARTITION_ID_FLAG {
    return Err(Error::MalformedGlobalIndexValue(
      "missing partition id flag",
    ));
  }
  let id_raw = id_raw
    .get(..8)
    .ok_or(Error::MalformedGlobalIndexValue("truncated partition id"))?;
  let mut id_bytes = [0_u8; 8];
  id_bytes.copy_from_slice(id_raw);
  Ok(decode_int(&id_bytes))
}

/// Rewrites the partition-id frame of one global index value.
///
/// The trailing payload is preserved, so a moved row keeps its `INCLUDE`
/// columns while the entry points at the destination leaf.
pub fn rebind_partition_id(value: &[u8], part_phys_table_id: i64) -> Result<Vec<u8>> {
  if value.len() < GLOBAL_INDEX_VALUE_LEN {
    return Err(Error::MalformedGlobalIndexValue(
      "value shorter than the partition id frame",
    ));
  }
  decode_partition_id(value)?;
  let mut out = value.to_vec();
  out[..GLOBAL_INDEX_VALUE_LEN].copy_from_slice(&encode_partition_id(part_phys_table_id));
  Ok(out)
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

/// TiDB memcomparable `int64`: big-endian with the sign bit flipped, so byte
/// order matches signed integer order.
fn encode_int(value: i64) -> [u8; 8] {
  let mut out = value.to_be_bytes();
  out[0] ^= 0x80;
  out
}

/// Inverse of [`encode_int`].
fn decode_int(raw: &[u8; 8]) -> i64 {
  let mut out = *raw;
  out[0] ^= 0x80;
  i64::from_be_bytes(out)
}

//! Durable partition scheme attached to one table.

use anydb_base::ColId;

/// Partition scheme of one table persisted in the optional TLV trailer.
///
/// The tree payload is produced by `anydb_partition`; the catalog only stores
/// and returns it so every stateless node reloads the same routing directory.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PartitionMeta {
  /// Strategy discriminant: `0` range, `1` list, `2` hash.
  pub strategy: u8,
  /// Hash bucket count for the hash strategy, zero otherwise.
  pub hash_modulus: u32,
  /// Partition key columns in declaration order.
  pub key_col_li: Vec<ColId>,
  /// Opaque encoding of the partition tree produced by `anydb_partition`.
  pub tree_raw: Vec<u8>,
  /// Durable schema epoch last published for this scheme.
  pub schema_epoch: u64,
}

impl PartitionMeta {
  /// Builds one persisted partition descriptor.
  #[inline]
  pub fn new(
    strategy: u8,
    hash_modulus: u32,
    key_col_li: Vec<ColId>,
    tree_raw: Vec<u8>,
    schema_epoch: u64,
  ) -> Self {
    Self {
      strategy,
      hash_modulus,
      key_col_li,
      tree_raw,
      schema_epoch,
    }
  }
}

//! Durable partition scheme attached to one table.

use anydb_base::ColId;

use crate::{Error, Result};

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
  /// Durable hash algorithm version bound to this scheme.
  pub hash_algo_version: u16,
  /// Durable hash input layout identifier bound to this scheme.
  pub hash_layout_id: u16,
}

impl PartitionMeta {
  /// Strategy discriminant for declarative `RANGE` partitioning.
  pub const STRATEGY_RANGE: u8 = 0;
  /// Strategy discriminant for declarative `LIST` partitioning.
  pub const STRATEGY_LIST: u8 = 1;
  /// Strategy discriminant for declarative `HASH` partitioning.
  pub const STRATEGY_HASH: u8 = 2;

  /// Sentinel indicating no durable hash algorithm is bound (range/list).
  pub const HASH_ALGO_NONE: u16 = 0;
  /// Durable PostgreSQL-aligned hash algorithm v1 (`partbounds.c` NULL-skipping,
  /// `HASH_PARTITION_SEED`, `hash_combine64`, and SipHash-2-4 over layout v1).
  pub const HASH_ALGO_PG_V1: u16 = 1;

  /// Sentinel indicating no hash input layout is bound (range/list).
  pub const HASH_LAYOUT_NONE: u16 = 0;
  /// Canonical hash input encoding layout v1 (`tag(u8) || big-endian payload`).
  pub const HASH_LAYOUT_PG_V1: u16 = 1;

  /// PostgreSQL `HASH_PARTITION_SEED` (`src/include/catalog/partition.h`).
  pub const HASH_PARTITION_SEED: u64 = 0x7A5B_2236_7996_DCFD;
  /// PostgreSQL `hash_combine64` mixing constant (`src/include/common/hashfn.h`).
  pub const HASH_COMBINE_MAGIC: u64 = 0x49A0_F4DD_15E5_A8E3;

  /// Builds one persisted partition descriptor.
  #[inline]
  pub fn new(
    strategy: u8,
    hash_modulus: u32,
    key_col_li: Vec<ColId>,
    tree_raw: Vec<u8>,
    schema_epoch: u64,
  ) -> Self {
    let (hash_algo_version, hash_layout_id) = if strategy == Self::STRATEGY_HASH {
      (Self::HASH_ALGO_PG_V1, Self::HASH_LAYOUT_PG_V1)
    } else {
      (Self::HASH_ALGO_NONE, Self::HASH_LAYOUT_NONE)
    };
    Self {
      strategy,
      hash_modulus,
      key_col_li,
      tree_raw,
      schema_epoch,
      hash_algo_version,
      hash_layout_id,
    }
  }

  /// Builds a durable hash partition descriptor bound to an explicit algorithm
  /// version and input layout identifier, rejecting unknown versions.
  #[inline]
  pub fn new_hash(
    hash_modulus: u32,
    key_col_li: Vec<ColId>,
    tree_raw: Vec<u8>,
    schema_epoch: u64,
    algo_version: u16,
    layout_id: u16,
  ) -> Result<Self> {
    Self::validate_hash_spec(algo_version, layout_id)?;
    if hash_modulus == 0 {
      return Err(Error::InvalidTable {
        reason: "hash partition modulus must be positive",
      });
    }
    if key_col_li.is_empty() {
      return Err(Error::InvalidTable {
        reason: "hash partition key must have at least one column",
      });
    }
    Ok(Self {
      strategy: Self::STRATEGY_HASH,
      hash_modulus,
      key_col_li,
      tree_raw,
      schema_epoch,
      hash_algo_version: algo_version,
      hash_layout_id: layout_id,
    })
  }

  /// Whether `(algo_version, layout_id)` is a supported durable hash binding.
  #[inline]
  pub const fn is_supported_hash_spec(algo_version: u16, layout_id: u16) -> bool {
    algo_version == Self::HASH_ALGO_PG_V1 && layout_id == Self::HASH_LAYOUT_PG_V1
  }

  /// Validates a durable hash `(algo_version, layout_id)` binding.
  #[inline]
  pub fn validate_hash_spec(algo_version: u16, layout_id: u16) -> Result<(u16, u16)> {
    if Self::is_supported_hash_spec(algo_version, layout_id) {
      Ok((algo_version, layout_id))
    } else {
      Err(Error::InvalidTable {
        reason: "unsupported durable hash partition algorithm version or layout",
      })
    }
  }

  /// Resolves the bound `(algo_version, layout_id)` for this descriptor.
  #[inline]
  pub fn hash_spec(&self) -> Result<Option<(u16, u16)>> {
    match self.strategy {
      Self::STRATEGY_RANGE | Self::STRATEGY_LIST => {
        if self.hash_algo_version != Self::HASH_ALGO_NONE
          || self.hash_layout_id != Self::HASH_LAYOUT_NONE
        {
          return Err(Error::InvalidTable {
            reason: "non-hash partition strategy must not bind a hash algorithm version",
          });
        }
        Ok(None)
      }
      Self::STRATEGY_HASH => {
        if self.hash_modulus == 0 {
          return Err(Error::InvalidTable {
            reason: "hash partition modulus must be positive",
          });
        }
        Ok(Some(Self::validate_hash_spec(
          self.hash_algo_version,
          self.hash_layout_id,
        )?))
      }
      _ => Err(Error::InvalidTable {
        reason: "unknown partition strategy or durable hash version",
      }),
    }
  }

  /// Validates that this descriptor is safe for writes under the local engine's
  /// supported partition strategies and durable hash layout.
  #[inline]
  pub fn validate_write(&self) -> Result<()> {
    if self.key_col_li.is_empty() {
      return Err(Error::InvalidTable {
        reason: "partition key must have at least one column",
      });
    }
    let _ = self.hash_spec()?;
    Ok(())
  }
}

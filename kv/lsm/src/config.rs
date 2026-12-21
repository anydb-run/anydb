//! Configuration and durability semantics for [`crate::LsmEngine`].

use anydb_kv_format::{DEFAULT_BLOCK_SIZE, MAX_BLOCK_SIZE, MIN_BLOCK_SIZE};
use anydb_obj_api::Epoch;

use crate::error::{LsmErr, LsmResult};

/// Durability policy controlling when WAL frames are persisted to object storage.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DurabilityMode {
  /// Redis-style default: apply to memory immediately and flush WAL batches in the background.
  #[default]
  AsyncBatch,
  /// PostgreSQL `synchronous_commit` mode: persist the fenced WAL frame before returning.
  SyncWal,
}

/// Configuration for one shard-scoped [`crate::LsmEngine`].
#[derive(Debug, Clone)]
pub struct LsmCfg {
  /// Virtual shard identifier owning the key namespace.
  pub shard_id: u64,
  /// Atomic fencing scope registered with `ObjStore`.
  pub scope: Box<str>,
  /// Monotonic ownership epoch presented on every fenced write.
  pub epoch: Epoch,
  /// Active MemTable byte threshold triggering immutable freeze.
  pub memtable_max_byte: usize,
  /// Target SST data block size (`4 KiB..=64 KiB`).
  pub block_size_byte: usize,
  /// Default commit durability mode.
  pub durability: DurabilityMode,
}

impl LsmCfg {
  /// Creates a default shard configuration with Redis-style async durability.
  pub fn new(shard_id: u64, epoch: Epoch) -> Self {
    Self {
      shard_id,
      scope: Box::from(format!("shard:{shard_id}")),
      epoch,
      memtable_max_byte: 256 * 1024,
      block_size_byte: DEFAULT_BLOCK_SIZE,
      durability: DurabilityMode::AsyncBatch,
    }
  }

  /// Validates configuration bounds before opening storage.
  pub fn validate(&self) -> LsmResult<()> {
    if self.scope.is_empty() {
      return Err(LsmErr::InvalidCfg(Box::from("scope cannot be empty")));
    }
    if self.memtable_max_byte == 0 {
      return Err(LsmErr::InvalidCfg(Box::from(
        "memtable_max_byte must be > 0",
      )));
    }
    if !(MIN_BLOCK_SIZE..=MAX_BLOCK_SIZE).contains(&self.block_size_byte) {
      return Err(LsmErr::InvalidCfg(
        format!("block_size_byte must be in {MIN_BLOCK_SIZE}..={MAX_BLOCK_SIZE}").into(),
      ));
    }
    Ok(())
  }
}

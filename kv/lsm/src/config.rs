//! Configuration, durability semantics, and async loss window for [`crate::LsmEngine`].

use anydb_kv_format::{DEFAULT_BLOCK_SIZE, MAX_BLOCK_SIZE, MIN_BLOCK_SIZE};
use anydb_spi_type::Epoch;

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

/// Observable snapshot of the engine's unpersisted async window and queue pressure.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct AsyncLossWindow {
  /// Number of acknowledged async WAL records not yet confirmed durable in object storage.
  pub unpersisted_records: usize,
  /// Estimated bytes of unpersisted async WAL records.
  pub unpersisted_bytes: usize,
  /// Highest sequence number acknowledged to callers (durable or async-buffered).
  pub acked_seq: u64,
  /// Highest sequence number confirmed durable in object storage.
  pub durable_seq: u64,
  /// Current count of frozen immutable MemTable layers waiting for flush.
  pub frozen_layers: usize,
  /// Aggregate WAL queue bytes (async pending + queued sync + in-flight WAL I/O).
  pub queued_wal_bytes: usize,
  /// Whether the engine has been closed.
  pub closed: bool,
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
  /// Soft byte cap per group-commit WAL batch.
  pub wal_group_max_bytes: usize,
  /// Maximum number of sync records coalesced into one WAL group commit.
  pub wal_group_max_records: usize,
  /// Optional coalesce wait window in milliseconds (`0` uses same-turn yield only).
  pub wal_group_flush_interval_ms: u64,
  /// Total queued WAL byte budget before applying write backpressure.
  pub wal_pending_max_bytes: usize,
  /// Maximum frozen immutable MemTable layers before applying write backpressure.
  pub max_imm_layers: usize,
}

impl LsmCfg {
  /// Creates a default shard configuration with Redis-style async durability.
  pub fn new(shard_id: u64, epoch: Epoch) -> Self {
    Self {
      shard_id,
      scope: Box::from(format!("shard:{shard_id}")),
      epoch,
      memtable_max_byte: 16 * 1024 * 1024,
      block_size_byte: DEFAULT_BLOCK_SIZE,
      durability: DurabilityMode::AsyncBatch,
      wal_group_max_bytes: 64 * 1024,
      wal_group_max_records: 256,
      wal_group_flush_interval_ms: 0,
      wal_pending_max_bytes: 32 * 1024 * 1024,
      max_imm_layers: 4,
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
    if self.wal_group_max_bytes == 0 {
      return Err(LsmErr::InvalidCfg(Box::from(
        "wal_group_max_bytes must be > 0",
      )));
    }
    if self.wal_group_max_records == 0 {
      return Err(LsmErr::InvalidCfg(Box::from(
        "wal_group_max_records must be > 0",
      )));
    }
    if self.wal_pending_max_bytes == 0 {
      return Err(LsmErr::InvalidCfg(Box::from(
        "wal_pending_max_bytes must be > 0",
      )));
    }
    if self.max_imm_layers == 0 {
      return Err(LsmErr::InvalidCfg(Box::from(
        "max_imm_layers must be > 0",
      )));
    }
    Ok(())
  }
}

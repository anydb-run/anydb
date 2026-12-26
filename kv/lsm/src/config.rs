//! Configuration, durability semantics, and async loss window for [`crate::LsmEngine`].

use anydb_kv_format::{
  CompressionKind, DEFAULT_BLOCK_SIZE, FilterKeyDomain, MAX_BLOCK_SIZE, MIN_BLOCK_SIZE,
  ManifestLimits,
};
use anydb_spi_type::Epoch;

use crate::{
  error::{LsmErr, LsmResult},
  wal_read::SharedWalSegCache,
};

/// Default MemTable flush threshold (16 MiB) aligned with object-store SST sizing.
pub const DEFAULT_MEMTABLE_MAX_BYTE: usize = 16 * 1024 * 1024;

/// Per-tier I/O counters recording operation count, byte volume, and accumulated latency.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct TierIoStats {
  /// Completed tier operations.
  pub ops: u64,
  /// Total encoded bytes read or written for this tier.
  pub bytes: u64,
  /// Cumulative monotonic elapsed nanoseconds observed across tier operations.
  pub elapsed_ns: u64,
}

impl TierIoStats {
  pub(crate) fn record(&mut self, bytes: u64, elapsed_ns: u64) {
    self.ops = self.ops.saturating_add(1);
    self.bytes = self.bytes.saturating_add(bytes);
    self.elapsed_ns = self.elapsed_ns.saturating_add(elapsed_ns);
  }
}

/// Snapshot of read/write byte volume and latency broken down by compression tier (`off`/`hot`/`cold`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct TierStatSnapshot {
  /// Uncompressed (`CompressionKind::Raw`) SST writes.
  pub off_write: TierIoStats,
  /// Hot-tier (`Lz4Frame`, level `< 2`) SST writes.
  pub hot_write: TierIoStats,
  /// Cold-tier (`Mzstd`, level `>= 2`) SST writes.
  pub cold_write: TierIoStats,
  /// Uncompressed (`CompressionKind::Raw`) data block reads.
  pub off_read: TierIoStats,
  /// Hot-tier (`level < 2`, compressed) data block reads.
  pub hot_read: TierIoStats,
  /// Cold-tier (`level >= 2`, compressed) data block reads.
  pub cold_read: TierIoStats,
}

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
  /// Optional L0 SST block compression override (`None` selects default `Lz4Frame`, `Some(Raw)` disables).
  pub l0_compression: Option<CompressionKind>,
  /// Point-filter key hash domain written into SST `AFLT` headers (`FullKey` by default).
  pub filter_key_domain: FilterKeyDomain,
  /// Number of incremental `VersionEdit` commits before compacting into a full Manifest checkpoint.
  pub manifest_checkpoint_interval: u64,
  /// Structural bounds enforced on Manifest checkpoints and `VersionEdit` mutations.
  pub manifest_limits: ManifestLimits,
  /// Optional per-core shared decoded WAL segment cache (`None` allocates a standalone instance).
  pub wal_seg_cache: Option<SharedWalSegCache>,
}

impl LsmCfg {
  /// Creates a default shard configuration with Redis-style async durability.
  pub fn new(shard_id: u64, epoch: Epoch) -> Self {
    Self {
      shard_id,
      scope: Box::from(format!("shard:{shard_id}")),
      epoch,
      memtable_max_byte: DEFAULT_MEMTABLE_MAX_BYTE,
      block_size_byte: DEFAULT_BLOCK_SIZE,
      durability: DurabilityMode::AsyncBatch,
      wal_group_max_bytes: 64 * 1024,
      wal_group_max_records: 256,
      wal_group_flush_interval_ms: 0,
      wal_pending_max_bytes: 32 * 1024 * 1024,
      max_imm_layers: 4,
      l0_compression: None,
      filter_key_domain: FilterKeyDomain::FullKey,
      manifest_checkpoint_interval: 64,
      manifest_limits: ManifestLimits::default(),
      wal_seg_cache: None,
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
      return Err(LsmErr::InvalidCfg(Box::from("max_imm_layers must be > 0")));
    }
    if self.manifest_checkpoint_interval == 0 {
      return Err(LsmErr::InvalidCfg(Box::from(
        "manifest_checkpoint_interval must be > 0",
      )));
    }
    if self.manifest_limits.max_sst_cnt == 0
      || self.manifest_limits.max_total_bytes == 0
      || self.manifest_limits.max_key_bytes == 0
    {
      return Err(LsmErr::InvalidCfg(Box::from(
        "manifest_limits fields must be > 0",
      )));
    }
    Ok(())
  }
}

//! Configuration, durability semantics, and async loss window for [`crate::LsmEngine`].

use anydb_kv_format::{
  CodecKind, DEFAULT_BLOCK_SIZE, FilterKeyDomain, MAX_BLOCK_SIZE, MIN_BLOCK_SIZE, ManifestLimits,
};
use anydb_spi_type::Epoch;

use crate::{
  error::{LsmErr, LsmResult},
  wal_read::SharedWalSegCache,
};

/// Default MemTable flush threshold (16 MiB) aligned with object-store SST sizing.
pub const DEFAULT_MEMTABLE_MAX_BYTE: usize = 16 * 1024 * 1024;

/// Default maximum encoded byte size per flushed L0 SST (`256 MiB` unless bounded by backend).
pub const DEFAULT_SST_MAX_BYTES: u64 = 256 * 1024 * 1024;

/// Upper bound on MemTable flush threshold (512 MiB), leaving headroom below the `u32` arena cap.
const MAX_MEMTABLE_MAX_BYTE: usize = 512 * 1024 * 1024;

const TIER_LATENCY_BUCKETS: usize = 32;

/// Per-tier I/O counters recording operation count, byte volume, and latency distribution.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct TierIoStats {
  /// Completed tier operations.
  pub ops: u64,
  /// Total encoded bytes read or written for this tier.
  pub bytes: u64,
  /// Cumulative monotonic elapsed nanoseconds observed across tier operations.
  pub elapsed_ns: u64,
  max_ns: u64,
  latency_buckets: [u32; TIER_LATENCY_BUCKETS],
}

impl TierIoStats {
  pub(crate) fn record(&mut self, bytes: u64, elapsed_ns: u64) {
    self.ops = self.ops.saturating_add(1);
    self.bytes = self.bytes.saturating_add(bytes);
    self.elapsed_ns = self.elapsed_ns.saturating_add(elapsed_ns);
    if elapsed_ns > self.max_ns {
      self.max_ns = elapsed_ns;
    }
    let bucket = latency_bucket_idx(elapsed_ns);
    self.latency_buckets[bucket] = self.latency_buckets[bucket].saturating_add(1);
  }

  /// Maximum single-operation latency observed in nanoseconds.
  #[inline]
  #[must_use]
  pub const fn max_ns(&self) -> u64 {
    self.max_ns
  }

  /// Nearest-rank latency quantile (`num / den`, e.g. `50, 100` for p50) in nanoseconds.
  #[must_use]
  pub fn quantile_ns(&self, num: u64, den: u64) -> u64 {
    if self.ops == 0 || den == 0 {
      return 0;
    }
    let total: u64 = self.latency_buckets.iter().map(|&c| u64::from(c)).sum();
    if total == 0 {
      return 0;
    }
    let num = num.min(den);
    let target_rank = if num == 0 {
      1
    } else {
      ((u128::from(total) * u128::from(num)).div_ceil(u128::from(den)) as u64).max(1)
    };
    let mut seen = 0_u64;
    for (idx, &cnt) in self.latency_buckets.iter().enumerate() {
      if cnt == 0 {
        continue;
      }
      seen = seen.saturating_add(u64::from(cnt));
      if seen >= target_rank {
        return bucket_upper_ns(idx, self.max_ns);
      }
    }
    self.max_ns
  }

  /// 50th percentile (median) operation latency in nanoseconds.
  #[inline]
  #[must_use]
  pub fn p50_ns(&self) -> u64 {
    self.quantile_ns(50, 100)
  }

  /// 95th percentile operation latency in nanoseconds.
  #[inline]
  #[must_use]
  pub fn p95_ns(&self) -> u64 {
    self.quantile_ns(95, 100)
  }

  /// 99th percentile operation latency in nanoseconds.
  #[inline]
  #[must_use]
  pub fn p99_ns(&self) -> u64 {
    self.quantile_ns(99, 100)
  }
}

#[inline]
const fn latency_bucket_idx(elapsed_ns: u64) -> usize {
  if elapsed_ns == 0 {
    return 0;
  }
  let bits = 64_u32 - elapsed_ns.leading_zeros();
  let idx = bits as usize;
  if idx >= TIER_LATENCY_BUCKETS {
    TIER_LATENCY_BUCKETS - 1
  } else {
    idx
  }
}

#[inline]
const fn bucket_upper_ns(idx: usize, max_ns: u64) -> u64 {
  if idx == 0 {
    return 0;
  }
  if idx + 1 >= TIER_LATENCY_BUCKETS {
    return max_ns;
  }
  let upper = (1_u64 << idx) - 1;
  if upper < max_ns { upper } else { max_ns }
}

/// Snapshot of read/write byte volume and latency broken down by compression tier (`off`/`hot`/`cold`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct TierStatSnapshot {
  /// Uncompressed (`CodecKind::Raw`) SST writes.
  pub off_write: TierIoStats,
  /// Hot-tier (`Lz4Fast`, level `< 2`) SST writes.
  pub hot_write: TierIoStats,
  /// Cold-tier (`MzstdFrame`, level `>= 2`) SST writes.
  pub cold_write: TierIoStats,
  /// Uncompressed (`CodecKind::Raw`) data block reads.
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
  /// Maximum encoded byte size per flushed L0 SST (clamped by `ObjStore::max_stream_obj_bytes`).
  pub sst_max_bytes: u64,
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
  /// Optional L0 SST block compression override (`None` selects default `Lz4Fast`, `Some(Raw)` disables).
  pub l0_compression: Option<CodecKind>,
  /// Key ordering for memory, replay, SSTs and scans, also recorded in `AFLT` headers.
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
      sst_max_bytes: DEFAULT_SST_MAX_BYTES,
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

  /// Orders MVCC internal keys by user key, then by their 13-byte trailer.
  pub fn mvcc(shard_id: u64, epoch: Epoch) -> Self {
    Self {
      filter_key_domain: FilterKeyDomain::UserKeyPrefix,
      ..Self::new(shard_id, epoch)
    }
  }

  /// Validates configuration bounds before opening storage.
  pub fn validate(&self) -> LsmResult<()> {
    if self.scope.is_empty() {
      return Err(LsmErr::InvalidCfg(Box::from("scope cannot be empty")));
    }
    if !(1..=MAX_MEMTABLE_MAX_BYTE).contains(&self.memtable_max_byte) {
      return Err(LsmErr::InvalidCfg(
        format!("memtable_max_byte must be in 1..={MAX_MEMTABLE_MAX_BYTE}").into(),
      ));
    }
    if self.sst_max_bytes == 0 {
      return Err(LsmErr::InvalidCfg(Box::from("sst_max_bytes must be > 0")));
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

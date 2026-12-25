//! Extended job metadata for tiered SST policies, bounded subcompactions, and checkpoints.

use anydb_spi_compact::{CompactErr, CompactResult, SstId};
use anydb_spi_type::JobId;

/// Half-open user key interval `[start_key, end_key)` assigned to one compaction or subcompaction.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct CompactionRange {
  /// Inclusive lower key bound (`None` = unbounded start).
  pub start_key: Option<Vec<u8>>,
  /// Exclusive upper key bound (`None` = unbounded end).
  pub end_key: Option<Vec<u8>>,
}

impl CompactionRange {
  /// Returns an unbounded range covering all keys.
  #[must_use]
  pub const fn full() -> Self {
    Self {
      start_key: None,
      end_key: None,
    }
  }

  /// Validates that `start_key < end_key` when both bounds are present.
  pub fn validate(&self) -> CompactResult<()> {
    if let (Some(start), Some(end)) = (&self.start_key, &self.end_key)
      && start >= end
    {
      return Err(CompactErr::InvalidInput(
        "compaction range start_key must be strictly smaller than end_key".into(),
      ));
    }
    Ok(())
  }

  /// Returns `true` when `key` lies inside `[start_key, end_key)`.
  #[inline]
  #[must_use]
  pub fn contains_key(&self, key: &[u8]) -> bool {
    let ge_start = self.start_key.as_deref().is_none_or(|s| key >= s);
    let lt_end = self.end_key.as_deref().is_none_or(|e| key < e);
    ge_start && lt_end
  }

  /// Returns `true` when an SST spanning inclusive `[min_key, max_key]` overlaps this range.
  #[inline]
  #[must_use]
  pub fn overlaps_sst(&self, min_key: &[u8], max_key: &[u8]) -> bool {
    if min_key > max_key {
      return false;
    }
    let below_end = self.end_key.as_deref().is_none_or(|e| min_key < e);
    let above_start = self.start_key.as_deref().is_none_or(|s| max_key >= s);
    below_end && above_start
  }
}

/// Wire tag selecting the SST data-block compression codec for a job.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum JobCompressionKind {
  /// Disable block compression (`CompressionKind::Raw`).
  Raw = 0,
  /// Fast light compression for hot levels (`CompressionKind::Lz4Frame`).
  Lz4Frame = 1,
  /// Higher-ratio compression for cold bottom levels (`CompressionKind::Mzstd`).
  Mzstd = 2,
}

impl JobCompressionKind {
  /// Decodes a wire tag byte into [`JobCompressionKind`].
  #[inline]
  pub const fn from_tag(tag: u8) -> CompactResult<Self> {
    match tag {
      0 => Ok(Self::Raw),
      1 => Ok(Self::Lz4Frame),
      2 => Ok(Self::Mzstd),
      _ => Err(CompactErr::CorruptFormat),
    }
  }
}

/// Wire tag selecting the static SST filter strategy for a job.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum JobFilterKind {
  /// Disable static filter construction (`FilterPolicy::Omit`).
  Omit = 0,
  /// Single-pass cache-line Bloom filter (`FilterPolicy::FastLocalBloom`, L0).
  FastLocalBloom = 1,
  /// 8-bit Binary Fuse filter (`FilterPolicy::Bf8`, L1).
  Bf8 = 2,
  /// Compact Ribbon filter (`FilterPolicy::Ribbon`, cold L2+).
  Ribbon = 3,
}

impl JobFilterKind {
  /// Decodes a wire tag byte into [`JobFilterKind`].
  #[inline]
  pub const fn from_tag(tag: u8) -> CompactResult<Self> {
    match tag {
      0 => Ok(Self::Omit),
      1 => Ok(Self::FastLocalBloom),
      2 => Ok(Self::Bf8),
      3 => Ok(Self::Ribbon),
      _ => Err(CompactErr::CorruptFormat),
    }
  }
}

/// Wire tag selecting the point-filter hash key domain (`FullKey` or `MvccUserKey`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[repr(u8)]
pub enum JobKeyDomain {
  /// Point filter hashes the full internal key unchanged.
  #[default]
  FullKey = 0,
  /// Point filter hashes the MVCC user key stripping the 12-byte HLC trailer.
  MvccUserKey = 1,
}

impl JobKeyDomain {
  /// Decodes a wire tag byte into [`JobKeyDomain`].
  #[inline]
  pub const fn from_tag(tag: u8) -> CompactResult<Self> {
    match tag {
      0 => Ok(Self::FullKey),
      1 => Ok(Self::MvccUserKey),
      _ => Err(CompactErr::CorruptFormat),
    }
  }
}

/// Deterministic per-job SST encoding, block-size, and static-filter strategy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct JobTierSpec {
  /// Target uncompressed data block size in bytes (clamped by builder into `4 KiB..=64 KiB`).
  pub block_size_byte: u32,
  /// Selected block compression codec.
  pub compression: JobCompressionKind,
  /// Selected static filter policy.
  pub filter: JobFilterKind,
  /// `bits_per_key` (Bloom/Bf8 fallback) or `result_bits` (Ribbon).
  pub filter_param: u8,
  /// `RangeDigest` prefix cap in bytes (`0` disables range digests).
  pub range_digest_max_len: u8,
  /// Omit filter blocks on tiny SSTs (`< 128` keys).
  pub small_sst_omit_filter: bool,
  /// Point-filter key hash domain written into the `AFLT` header.
  pub key_domain: JobKeyDomain,
}

impl Default for JobTierSpec {
  fn default() -> Self {
    Self::for_level(0)
  }
}

impl JobTierSpec {
  /// Default deterministic strategy matching `kv/format` hot (L0/L1) and cold (L2+) tiers.
  #[must_use]
  pub const fn for_level(level: u8) -> Self {
    match level {
      0 => Self {
        block_size_byte: 16 * 1024,
        compression: JobCompressionKind::Lz4Frame,
        filter: JobFilterKind::FastLocalBloom,
        filter_param: 10,
        range_digest_max_len: 16,
        small_sst_omit_filter: false,
        key_domain: JobKeyDomain::FullKey,
      },
      1 => Self {
        block_size_byte: 16 * 1024,
        compression: JobCompressionKind::Lz4Frame,
        filter: JobFilterKind::Bf8,
        filter_param: 10,
        range_digest_max_len: 16,
        small_sst_omit_filter: false,
        key_domain: JobKeyDomain::FullKey,
      },
      _ => Self {
        block_size_byte: 32 * 1024,
        compression: JobCompressionKind::Mzstd,
        filter: JobFilterKind::Ribbon,
        filter_param: 8,
        range_digest_max_len: 16,
        small_sst_omit_filter: false,
        key_domain: JobKeyDomain::FullKey,
      },
    }
  }

  /// Tier spec explicitly disabling both compression (`Raw`) and static filters (`Omit`).
  #[must_use]
  pub const fn disabled(block_size_byte: u32) -> Self {
    Self {
      block_size_byte,
      compression: JobCompressionKind::Raw,
      filter: JobFilterKind::Omit,
      filter_param: 0,
      range_digest_max_len: 0,
      small_sst_omit_filter: true,
      key_domain: JobKeyDomain::FullKey,
    }
  }

  /// Sets the point-filter hash key domain propagated to the SST builder.
  #[must_use]
  pub const fn with_key_domain(mut self, domain: JobKeyDomain) -> Self {
    self.key_domain = domain;
    self
  }
}

/// Persisted incremental checkpoint enabling crash-safe subcompaction resume.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SubcompactionCheckpoint {
  /// Largest user key durably written into `flushed_output_sst_li`.
  pub resume_after_key: Option<Vec<u8>>,
  /// Completed output SST IDs already flushed prior to interruption.
  pub flushed_output_sst_li: Vec<SstId>,
  /// Total deduplicated entries committed into `flushed_output_sst_li`.
  pub processed_entry_cnt: u64,
  /// Cumulative encoded bytes written across `flushed_output_sst_li`.
  pub flushed_byte: u64,
}

/// Extended per-job coordination metadata persisted alongside `head.acmp`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobExtMeta {
  /// Job identifier matching [`anydb_spi_compact::CompactionJob::id`].
  pub job_id: JobId,
  /// Shared group ID linking parallel siblings from one split compaction plan.
  pub group_id: Option<u64>,
  /// Zero-based partition index within `group_id`.
  pub part_idx: u32,
  /// Total partitions in `group_id` (`1` when standalone).
  pub part_cnt: u32,
  /// Half-open user key interval owned by this job.
  pub key_range: CompactionRange,
  /// Tiered block size, codec, and filter strategy fixed at scheduling time.
  pub tier_spec: Option<JobTierSpec>,
  /// Per-output SST byte quota triggering incremental checkpoint splits (`0` = single SST).
  pub max_output_bytes: u64,
  /// Whether tombstones may be dropped (proven free of deeper overlapping SSTs at plan time).
  pub can_drop_tombstones: bool,
  /// Authoritative `(level, sst_id)` pairs enabling `(level DESC, sst_id ASC)` precedence ordering.
  pub input_level_li: Vec<(u8, SstId)>,
  /// Latest incremental checkpoint saved before lease interruption or completion.
  pub checkpoint: Option<SubcompactionCheckpoint>,
}

/// Input specification for scheduling one partition of a split subcompaction group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubcompactionPlanSpec {
  /// Input SST identifiers overlapping `key_range`.
  pub input_sst_li: Vec<SstId>,
  /// Target LSM level receiving output SSTs.
  pub target_level: u8,
  /// Zero-based partition index (`0..part_cnt`).
  pub part_idx: u32,
  /// Total sibling partition count (`>= 1`).
  pub part_cnt: u32,
  /// Half-open user key interval `[start_key, end_key)` owned by this subjob.
  pub key_range: CompactionRange,
  /// Optional deterministic tier policy metadata.
  pub tier_spec: Option<JobTierSpec>,
  /// Optional per-SST byte quota (`0` = single SST).
  pub max_output_bytes: u64,
  /// Whether tombstones may be dropped (proven free of deeper overlapping SSTs at plan time).
  pub can_drop_tombstones: bool,
  /// Authoritative `(level, sst_id)` metadata for inputs.
  pub input_level_li: Vec<(u8, SstId)>,
}

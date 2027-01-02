//! Extended job metadata for tiered SST policies, bounded subcompactions, and checkpoints.

use anydb_kv_format::{CodecKind, FilterKeyDomain, FilterPolicy};
use anydb_spi_compact::{CompactErr, CompactResult, SstId};
use anydb_spi_obj::ObjStore;
use anydb_spi_type::{Epoch, JobId};
use hio_ctrl::{ExpBackoff, retry_cas_with};

use crate::{
  codec::{HeadRead, OutputSstStatsMeta},
  store::{ALLOC_CAS_RETRY_LIMIT, CompactionsStore},
};

const MVCC_KEY_TRAILER_LEN: usize = 13;

/// Returns whether `key` sits on a canonical MVCC user-key boundary.
///
/// Only the all-zero 13-byte trailer denotes the start of a user key group; other
/// valid physical MVCC keys (including maximum-timestamp data keys) are rejected.
#[inline]
fn is_user_key_boundary(key: &[u8]) -> bool {
  let Some(split) = key.len().checked_sub(MVCC_KEY_TRAILER_LEN) else {
    return false;
  };
  key[split..].iter().all(|&b| b == 0)
}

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
    self.validate_with_domain(FilterKeyDomain::FullKey)
  }

  /// Validates both bounds using the physical order of the job.
  pub fn validate_with_domain(&self, domain: FilterKeyDomain) -> CompactResult<()> {
    if let (Some(start), Some(end)) = (&self.start_key, &self.end_key)
      && !domain.cmp_keys(start, end).is_lt()
    {
      return Err(CompactErr::InvalidInput(
        "compaction range start_key must be strictly smaller than end_key".into(),
      ));
    }
    if domain == FilterKeyDomain::UserKeyPrefix
      && let (Some(start), Some(end)) = (&self.start_key, &self.end_key)
      && domain.split_key(start) == domain.split_key(end)
    {
      return Err(CompactErr::InvalidInput(
        "compaction range must not split a user key version chain".into(),
      ));
    }
    Ok(())
  }

  /// Validates a subcompaction range bound, rejecting cuts inside one user key.
  pub fn validate_subcompaction_boundary(&self, domain: FilterKeyDomain) -> CompactResult<()> {
    self.validate_with_domain(domain)?;
    if domain == FilterKeyDomain::UserKeyPrefix {
      for bound in [self.start_key.as_deref(), self.end_key.as_deref()]
        .into_iter()
        .flatten()
      {
        if !is_user_key_boundary(bound) {
          return Err(CompactErr::InvalidInput(
            "subcompaction bound must align to a user key boundary".into(),
          ));
        }
      }
    }
    Ok(())
  }

  /// Returns `true` when `key` lies inside `[start_key, end_key)` under full-key byte order.
  #[inline]
  #[must_use]
  pub fn contains_key(&self, key: &[u8]) -> bool {
    self.contains_key_with_domain(key, FilterKeyDomain::FullKey)
  }

  /// Returns `true` when `key` lies inside `[start_key, end_key)` under `domain`.
  #[inline]
  #[must_use]
  pub fn contains_key_with_domain(&self, key: &[u8], domain: FilterKeyDomain) -> bool {
    let ge_start = self
      .start_key
      .as_deref()
      .is_none_or(|s| !domain.cmp_keys(key, s).is_lt());
    let lt_end = self
      .end_key
      .as_deref()
      .is_none_or(|e| domain.cmp_keys(key, e).is_lt());
    ge_start && lt_end
  }

  /// Checks inclusive SST bounds against the half-open job range in the given order.
  pub fn overlaps_sst_with_domain(
    &self,
    min_key: &[u8],
    max_key: &[u8],
    domain: FilterKeyDomain,
  ) -> bool {
    if domain.cmp_keys(min_key, max_key).is_gt() {
      return false;
    }
    let below_end = self
      .end_key
      .as_deref()
      .is_none_or(|e| domain.cmp_keys(min_key, e).is_lt());
    let above_start = self
      .start_key
      .as_deref()
      .is_none_or(|s| !domain.cmp_keys(max_key, s).is_lt());
    below_end && above_start
  }
}

/// Deterministic per-job SST encoding, block-size, and static-filter strategy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct JobTierSpec {
  /// Target uncompressed data block size in bytes (clamped by builder into `4 KiB..=64 KiB`).
  pub block_size_byte: u32,
  /// Selected block compression codec.
  pub compression: CodecKind,
  /// Selected static filter policy.
  pub filter: FilterPolicy,
  /// `RangeDigest` prefix cap in bytes (`0` disables range digests).
  pub range_digest_max_len: u8,
  /// Omit filter blocks on tiny SSTs (`< 128` keys).
  pub small_sst_omit_filter: bool,
  /// Point-filter key hash domain written into the `AFLT` header.
  pub key_domain: FilterKeyDomain,
}

impl Default for JobTierSpec {
  fn default() -> Self {
    Self::for_level(0)
  }
}

impl JobTierSpec {
  /// Jobs without tier metadata use the original full-key order.
  pub fn domain(spec: Option<Self>) -> FilterKeyDomain {
    spec.map_or(FilterKeyDomain::FullKey, |tier| tier.key_domain)
  }

  /// Default deterministic strategy matching `kv/format` hot (L0/L1) and cold (L2+) tiers.
  #[must_use]
  pub const fn for_level(level: u8) -> Self {
    let block_size_byte = if level <= 1 { 16 * 1024 } else { 32 * 1024 };
    let compression = if level <= 1 {
      CodecKind::Lz4Fast
    } else {
      CodecKind::MzstdFrame
    };
    Self {
      block_size_byte,
      compression,
      filter: FilterPolicy::for_level(level),
      range_digest_max_len: 16,
      small_sst_omit_filter: false,
      key_domain: FilterKeyDomain::FullKey,
    }
  }

  /// Tier spec explicitly disabling both compression (`Raw`) and static filters (`Omit`).
  #[must_use]
  pub const fn disabled(block_size_byte: u32) -> Self {
    Self {
      block_size_byte,
      compression: CodecKind::Raw,
      filter: FilterPolicy::Omit,
      range_digest_max_len: 0,
      small_sst_omit_filter: true,
      key_domain: FilterKeyDomain::FullKey,
    }
  }

  /// Sets the point-filter hash key domain propagated to the SST builder.
  #[must_use]
  pub const fn with_key_domain(mut self, domain: FilterKeyDomain) -> Self {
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
  /// Compactor epoch and TSO approved for this job only. The worker lease epoch is independent.
  pub mvcc_gc: Option<(Epoch, u64)>,
}

impl JobExtMeta {
  /// Returns only the bound approved for this plan and the active compactor epoch.
  pub fn mvcc_safe_point(&self, epoch: Epoch) -> Option<u64> {
    let (approved_epoch, ts) = self.mvcc_gc?;
    (self.can_drop_tombstones && approved_epoch == epoch && epoch.0 != 0 && ts != 0).then_some(ts)
  }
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

impl<B: ObjStore> CompactionsStore<B> {
  /// Persists entry and tombstone counts for compacted output `sst_id` inside `head.acmp`
  /// under compactor fencing and CAS.
  pub async fn save_output_sst_stats(
    &self,
    sst_id: SstId,
    entry_cnt: u64,
    tombstone_cnt: u64,
    mvcc_tombstone_cnt: u64,
  ) -> CompactResult<()> {
    if sst_id.0 == 0 {
      return Err(CompactErr::InvalidInput(
        "output SST id must be non-zero".into(),
      ));
    }
    if tombstone_cnt > entry_cnt || mvcc_tombstone_cnt > tombstone_cnt {
      return Err(CompactErr::InvalidInput(
        "output SST tombstone counts exceed entry count".into(),
      ));
    }
    let entry = OutputSstStatsMeta {
      sst_id,
      entry_cnt,
      tombstone_cnt,
      mvcc_tombstone_cnt,
    };
    let this = self;
    let out = retry_cas_with(
      ALLOC_CAS_RETRY_LIMIT,
      ExpBackoff::cas(),
      |err: &CompactErr| matches!(err, CompactErr::CasConflict),
      move |_| async move {
        let (obj_ver, mut rec) = this.load_record_with_obj_ver().await?;
        let ver = rec.state.version;
        if let Some(slot) = rec.output_stats_li.iter_mut().find(|s| s.sst_id == sst_id) {
          *slot = entry;
        } else {
          rec.output_stats_li.push(entry);
        }
        this.commit_record_cas(ver, obj_ver, rec).await?;
        Ok(())
      },
    )
    .await?;
    out.ok_or(CompactErr::CasConflict)
  }

  /// Loads persisted `(entry_cnt, tombstone_cnt, mvcc_tombstone_cnt)` for output `sst_id`,
  /// if present in `head.acmp`.
  pub async fn load_output_sst_stats(
    &self,
    sst_id: SstId,
  ) -> CompactResult<Option<(u64, u64, u64)>> {
    let (_, rec, _) = self.load_head(HeadRead::Inspect).await?;
    Ok(
      rec
        .output_stats_li
        .iter()
        .find(|s| s.sst_id == sst_id)
        .map(|s| (s.entry_cnt, s.tombstone_cnt, s.mvcc_tombstone_cnt)),
    )
  }

  /// Removes persisted output tombstone stats for `sst_id` from `head.acmp` under fencing.
  pub async fn delete_output_sst_stats(&self, sst_id: SstId) -> CompactResult<bool> {
    let this = self;
    let out = retry_cas_with(
      ALLOC_CAS_RETRY_LIMIT,
      ExpBackoff::cas(),
      |err: &CompactErr| matches!(err, CompactErr::CasConflict),
      move |_| async move {
        let (obj_ver, mut rec) = this.load_record_with_obj_ver().await?;
        let prev_len = rec.output_stats_li.len();
        rec.output_stats_li.retain(|s| s.sst_id != sst_id);
        if rec.output_stats_li.len() == prev_len {
          return Ok(false);
        }
        let ver = rec.state.version;
        this.commit_record_cas(ver, obj_ver, rec).await?;
        Ok(true)
      },
    )
    .await?;
    out.ok_or(CompactErr::CasConflict)
  }

  /// Sweeps stale output SST stats entries from `head.acmp` whose `SstId` is not in
  /// `retain_sst_li`.
  pub async fn sweep_output_sst_stats(&self, retain_sst_li: &[SstId]) -> CompactResult<usize> {
    let mut retain_ids: Vec<u64> = retain_sst_li.iter().map(|id| id.0).collect();
    retain_ids.sort_unstable();
    retain_ids.dedup();
    let retain_ref = &retain_ids;
    let this = self;
    let out = retry_cas_with(
      ALLOC_CAS_RETRY_LIMIT,
      ExpBackoff::cas(),
      |err: &CompactErr| matches!(err, CompactErr::CasConflict),
      move |_| async move {
        let (obj_ver, mut rec) = this.load_record_with_obj_ver().await?;
        let prev_len = rec.output_stats_li.len();
        rec
          .output_stats_li
          .retain(|s| retain_ref.binary_search(&s.sst_id.0).is_ok());
        let removed = prev_len.saturating_sub(rec.output_stats_li.len());
        if removed == 0 {
          return Ok(0);
        }
        let ver = rec.state.version;
        this.commit_record_cas(ver, obj_ver, rec).await?;
        Ok(removed)
      },
    )
    .await?;
    out.ok_or(CompactErr::CasConflict)
  }
}

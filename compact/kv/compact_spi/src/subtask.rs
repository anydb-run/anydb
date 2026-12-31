//! Extended job metadata for tiered SST policies, bounded subcompactions, and checkpoints.

use core::mem::size_of;

use anydb_kv_format::{CodecKind, FilterKeyDomain, FilterPolicy};
use anydb_spi_compact::{CompactErr, CompactResult, SstId};
use anydb_spi_obj::{
  CodecKind as ObjCodecKind, DeleteCond, ListPageReq, ObjErr, ObjKey, ObjStore, PutCond, PutMatch,
};
use anydb_spi_type::{Epoch, JobId};
use crc32c_simd::Crc32cHasher;
use icode::{Decode, Encode};
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned,
  byteorder::little_endian::{U16, U32, U64},
};

use crate::store::{CompactionsStore, map_obj_err};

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

const OUT_META_LIST_LIMIT: usize = 256;
const OUTPUT_SST_STATS_MAGIC: [u8; 4] = *b"AOST";
const OUTPUT_SST_STATS_VER: u16 = 1;
const AOST_HEADER_LEN: usize = 18;
const AOST_HEADER_CRC_COVER: usize = 14;

#[derive(
  Debug, Clone, Copy, PartialEq, Eq, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned,
)]
#[repr(C)]
struct AostHeader {
  magic: [u8; 4],
  ver: U16,
  sst_id: U64,
  crc32c: U32,
}

const _: () = assert!(size_of::<AostHeader>() == AOST_HEADER_LEN);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Encode, Decode)]
struct OutputSstStatsWire {
  entry_cnt: u64,
  tombstone_cnt: u64,
  #[icode(default)]
  mvcc_tombstone_cnt: u64,
}

/// Entry and tombstone counts persisted for one compacted output SST.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
struct OutputSstStats {
  sst_id: SstId,
  entry_cnt: u64,
  tombstone_cnt: u64,
  mvcc_tombstone_cnt: u64,
}

fn encode_output_sst_stats(stats: OutputSstStats) -> Vec<u8> {
  let body = icode::encode(&OutputSstStatsWire {
    entry_cnt: stats.entry_cnt,
    tombstone_cnt: stats.tombstone_cnt,
    mvcc_tombstone_cnt: stats.mvcc_tombstone_cnt,
  });
  let mut hdr = AostHeader {
    magic: OUTPUT_SST_STATS_MAGIC,
    ver: U16::new(OUTPUT_SST_STATS_VER),
    sst_id: U64::new(stats.sst_id.0),
    crc32c: U32::ZERO,
  };
  let mut hasher = Crc32cHasher::new();
  hasher.update(&hdr.as_bytes()[..AOST_HEADER_CRC_COVER]);
  hasher.update(&body);
  hdr.crc32c = U32::new(hasher.finalize());
  let mut out = Vec::with_capacity(AOST_HEADER_LEN + body.len());
  out.extend_from_slice(hdr.as_bytes());
  out.extend_from_slice(&body);
  out
}

fn decode_output_sst_stats(raw: &[u8]) -> CompactResult<OutputSstStats> {
  let Ok((hdr, body)) = AostHeader::ref_from_prefix(raw) else {
    return Err(CompactErr::CorruptFormat);
  };
  if hdr.magic != OUTPUT_SST_STATS_MAGIC {
    return Err(CompactErr::CorruptFormat);
  }
  let mut hasher = Crc32cHasher::new();
  hasher.update(&hdr.as_bytes()[..AOST_HEADER_CRC_COVER]);
  hasher.update(body);
  if hasher.finalize() != hdr.crc32c.get() || hdr.ver.get() != OUTPUT_SST_STATS_VER {
    return Err(CompactErr::CorruptFormat);
  }
  let wire = icode::decode::<OutputSstStatsWire>(body).map_err(|_| CompactErr::CorruptFormat)?;
  if wire.tombstone_cnt > wire.entry_cnt || wire.mvcc_tombstone_cnt > wire.tombstone_cnt {
    return Err(CompactErr::CorruptFormat);
  }
  Ok(OutputSstStats {
    sst_id: SstId(hdr.sst_id.get()),
    entry_cnt: wire.entry_cnt,
    tombstone_cnt: wire.tombstone_cnt,
    mvcc_tombstone_cnt: wire.mvcc_tombstone_cnt,
  })
}

fn parse_out_meta_sst_id(prefix: &str, key: &str) -> Option<SstId> {
  let stem = key.strip_prefix(prefix)?.strip_suffix(".aost")?;
  if stem.len() != 20 || !stem.bytes().all(|b| b.is_ascii_digit()) {
    return None;
  }
  stem.parse::<u64>().ok().map(SstId)
}

impl<B: ObjStore> CompactionsStore<B> {
  /// Returns the dedicated object key storing entry and tombstone counts for output `sst_id`.
  pub fn output_sst_stats_key(&self, sst_id: SstId) -> CompactResult<ObjKey> {
    ObjKey::parse(&format!(
      "compactions/{}/out_meta/{:020}.aost",
      self.scope(),
      sst_id.0
    ))
    .map_err(map_obj_err)
  }

  /// Persists entry and tombstone counts for compacted output `sst_id` under compactor fencing.
  pub async fn save_output_sst_stats(
    &self,
    sst_id: SstId,
    entry_cnt: u64,
    tombstone_cnt: u64,
    mvcc_tombstone_cnt: u64,
  ) -> CompactResult<()> {
    if tombstone_cnt > entry_cnt || mvcc_tombstone_cnt > tombstone_cnt {
      return Err(CompactErr::InvalidInput(
        "output SST tombstone counts exceed entry count".into(),
      ));
    }
    let key = self.output_sst_stats_key(sst_id)?;
    let payload = encode_output_sst_stats(OutputSstStats {
      sst_id,
      entry_cnt,
      tombstone_cnt,
      mvcc_tombstone_cnt,
    });
    let cond = PutCond::fence(self.fence_scope(), self.epoch())
      .with_match(PutMatch::Overwrite)
      .with_codec(ObjCodecKind::Raw);
    self
      .inner()
      .put(&key, &payload, cond)
      .await
      .map_err(map_obj_err)?;
    Ok(())
  }

  /// Loads persisted `(entry_cnt, tombstone_cnt, mvcc_tombstone_cnt)` for output `sst_id`, if present.
  pub async fn load_output_sst_stats(
    &self,
    sst_id: SstId,
  ) -> CompactResult<Option<(u64, u64, u64)>> {
    let key = self.output_sst_stats_key(sst_id)?;
    match self.inner().get(&key).await {
      Ok(raw) => {
        let stats = decode_output_sst_stats(&raw.data)?;
        if stats.sst_id != sst_id {
          return Err(CompactErr::CorruptFormat);
        }
        Ok(Some((
          stats.entry_cnt,
          stats.tombstone_cnt,
          stats.mvcc_tombstone_cnt,
        )))
      }
      Err(ObjErr::NotFound) => Ok(None),
      Err(err) => Err(map_obj_err(err)),
    }
  }

  /// Deletes persisted output tombstone stats for `sst_id` under compactor fencing.
  pub async fn delete_output_sst_stats(&self, sst_id: SstId) -> CompactResult<bool> {
    let key = self.output_sst_stats_key(sst_id)?;
    let cond = DeleteCond::fence(self.fence_scope(), self.epoch());
    self.inner().delete(&key, cond).await.map_err(map_obj_err)
  }

  /// Sweeps stale `out_meta/*.aost` objects whose `SstId` is not in `retain_sst_li`.
  pub async fn sweep_output_sst_stats(&self, retain_sst_li: &[SstId]) -> CompactResult<usize> {
    let mut retain_ids: Vec<u64> = retain_sst_li.iter().map(|id| id.0).collect();
    retain_ids.sort_unstable();
    retain_ids.dedup();
    let prefix = format!("compactions/{}/out_meta/", self.scope());
    let mut req = ListPageReq::prefix(&prefix, OUT_META_LIST_LIMIT);
    let mut deleted = 0_usize;
    loop {
      let page = self.inner().list_page(&req).await.map_err(map_obj_err)?;
      if page.truncated && page.next_cursor.is_none() {
        return Err(CompactErr::Unavailable(
          "truncated out_meta list_page missing next_cursor".into(),
        ));
      }
      if !page.valid_for(&req) {
        return Err(CompactErr::CorruptFormat);
      }
      for item in page.item_li {
        let Some(sst_id) = parse_out_meta_sst_id(&prefix, item.key.as_str()) else {
          continue;
        };
        if retain_ids.binary_search(&sst_id.0).is_ok() {
          continue;
        }
        let cond =
          DeleteCond::if_version(item.version).with_fence(self.fence_scope(), self.epoch());
        if self
          .inner()
          .delete(&item.key, cond)
          .await
          .map_err(map_obj_err)?
        {
          deleted = deleted.saturating_add(1);
        }
      }
      if !page.truncated {
        break;
      }
      req.start_after = page.next_cursor;
    }
    Ok(deleted)
  }
}

//! Non-overlapping key-boundary splitting for parallel subcompactions.

use anydb_kv_compact_spi::{CompactionRange, JobTierSpec, SubcompactionPlanSpec};
use anydb_spi_compact::SstId;

use crate::planner::SstMeta;

/// SST summary augmented with `[min_key, max_key]` key boundaries for subcompaction splitting.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyRangeSstMeta {
  /// SST object identifier.
  pub id: SstId,
  /// Current LSM level.
  pub level: u8,
  /// Payload size in bytes.
  pub size_byte: u64,
  /// Total entries recorded in the SST.
  pub entry_cnt: u64,
  /// Tombstone entries recorded in the SST.
  pub tombstone_cnt: u64,
  /// Smallest key present in this SST.
  pub min_key: Vec<u8>,
  /// Largest key present in this SST.
  pub max_key: Vec<u8>,
}

impl KeyRangeSstMeta {
  /// Converts to lightweight planner metadata without heap key clones.
  #[must_use]
  pub fn to_sst_meta(&self) -> SstMeta {
    SstMeta {
      id: self.id,
      level: self.level,
      size_byte: self.size_byte,
      entry_cnt: self.entry_cnt,
      tombstone_cnt: self.tombstone_cnt,
    }
  }
}

/// Configuration controlling parallel key-range partitioning and incremental SST checkpoints.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SubcompactCfg {
  /// Maximum parallel subcompaction partitions created for one large compaction plan.
  pub target_subjob_cnt: usize,
  /// Minimum total input bytes required before splitting into multiple subcompactions.
  pub min_subcompaction_bytes: u64,
  /// Per-output SST byte quota triggering incremental checkpoint persistence (`0` = single SST).
  pub max_output_sst_bytes: u64,
}

impl Default for SubcompactCfg {
  fn default() -> Self {
    Self {
      target_subjob_cnt: 4,
      min_subcompaction_bytes: 64 * 1024,
      max_output_sst_bytes: 0,
    }
  }
}

/// Splits `sst_li` along SST key boundaries into strictly disjoint, contiguous
/// [`SubcompactionPlanSpec`] partitions covering `(-inf, +inf)` without gaps or overlaps.
pub fn split_subcompactions(
  sst_li: &[KeyRangeSstMeta],
  target_level: u8,
  cfg: SubcompactCfg,
  tier_spec: Option<JobTierSpec>,
) -> Vec<SubcompactionPlanSpec> {
  if sst_li.is_empty() {
    return Vec::new();
  }
  let total_bytes: u64 = sst_li.iter().map(|s| s.size_byte).sum();
  if cfg.target_subjob_cnt <= 1 || total_bytes < cfg.min_subcompaction_bytes {
    return vec![single_full_spec(sst_li, target_level, cfg, tier_spec)];
  }

  let mut boundaries: Vec<Vec<u8>> = Vec::with_capacity(sst_li.len().saturating_mul(2));
  for sst in sst_li {
    if !sst.min_key.is_empty() {
      boundaries.push(sst.min_key.clone());
    }
    if !sst.max_key.is_empty() && sst.max_key > sst.min_key {
      boundaries.push(sst.max_key.clone());
    }
  }
  boundaries.sort();
  boundaries.dedup();
  if boundaries.len() < 2 {
    return vec![single_full_spec(sst_li, target_level, cfg, tier_spec)];
  }

  // Drop global smallest boundary so the first cut splits strictly inside the keyspace.
  let interior = &boundaries[1..];
  let desired_parts = cfg.target_subjob_cnt.min(interior.len() + 1);
  if desired_parts <= 1 {
    return vec![single_full_spec(sst_li, target_level, cfg, tier_spec)];
  }

  let cut_cnt = desired_parts - 1;
  let mut cuts = Vec::with_capacity(cut_cnt);
  for i in 0..cut_cnt {
    let idx = (i * interior.len() + interior.len() / 2) / cut_cnt;
    let clamped = idx.min(interior.len() - 1);
    if cuts.last() != Some(&interior[clamped]) {
      cuts.push(interior[clamped].clone());
    }
  }
  if cuts.is_empty() {
    return vec![single_full_spec(sst_li, target_level, cfg, tier_spec)];
  }

  let mut raw_ranges: Vec<CompactionRange> = Vec::with_capacity(cuts.len() + 1);
  for idx in 0..=cuts.len() {
    let start_key = if idx == 0 {
      None
    } else {
      Some(cuts[idx - 1].clone())
    };
    let end_key = if idx == cuts.len() {
      None
    } else {
      Some(cuts[idx].clone())
    };
    raw_ranges.push(CompactionRange { start_key, end_key });
  }

  // Merge any range with zero overlapping input SSTs into an adjacent range so every
  // subjob has non-empty input SSTs while keeping complete contiguous coverage.
  let mut merged: Vec<(CompactionRange, Vec<SstId>)> = Vec::with_capacity(raw_ranges.len());
  let mut pending_start: Option<Option<Vec<u8>>> = None;
  for mut range in raw_ranges {
    if let Some(s) = pending_start.take() {
      range.start_key = s;
    }
    let overlapping: Vec<SstId> = sst_li
      .iter()
      .filter(|sst| range.overlaps_sst(&sst.min_key, &sst.max_key))
      .map(|sst| sst.id)
      .collect();
    if overlapping.is_empty() {
      if let Some((prev_range, _)) = merged.last_mut() {
        prev_range.end_key = range.end_key;
      } else {
        pending_start = Some(range.start_key);
      }
    } else {
      merged.push((range, overlapping));
    }
  }

  if merged.is_empty() {
    return vec![single_full_spec(sst_li, target_level, cfg, tier_spec)];
  }

  let part_cnt = u32::try_from(merged.len()).unwrap_or(u32::MAX);
  merged
    .into_iter()
    .enumerate()
    .map(|(idx, (key_range, input_sst_li))| SubcompactionPlanSpec {
      input_sst_li,
      target_level,
      part_idx: u32::try_from(idx).unwrap_or(u32::MAX),
      part_cnt,
      key_range,
      tier_spec,
      max_output_bytes: cfg.max_output_sst_bytes,
    })
    .collect()
}

fn single_full_spec(
  sst_li: &[KeyRangeSstMeta],
  target_level: u8,
  cfg: SubcompactCfg,
  tier_spec: Option<JobTierSpec>,
) -> SubcompactionPlanSpec {
  SubcompactionPlanSpec {
    input_sst_li: sst_li.iter().map(|s| s.id).collect(),
    target_level,
    part_idx: 0,
    part_cnt: 1,
    key_range: CompactionRange::full(),
    tier_spec,
    max_output_bytes: cfg.max_output_sst_bytes,
  }
}

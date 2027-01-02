//! Non-overlapping key-boundary splitting for parallel subcompactions.

use std::cmp::Reverse;

use anydb_kv_compact_spi::{CompactionRange, JobTierSpec, SubcompactionPlanSpec};
use anydb_kv_format::FilterKeyDomain;
use anydb_spi_compact::SstId;

use crate::planner::SstMeta;

const MVCC_TRAILER_LEN: usize = 13;

/// Safe non-zero default per-output SST byte quota (`8 MiB`), fitting within default 16 MiB
/// object segments while avoiding small-SST fragmentation.
pub(crate) const DEFAULT_MAX_OUTPUT_SST_BYTES: u64 = 8 * 1024 * 1024;

/// Configuration controlling parallel key-range partitioning and incremental SST checkpoints.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SubcompactCfg {
  /// Maximum parallel subcompaction partitions created for one large compaction plan.
  pub target_subjob_cnt: usize,
  /// Minimum total input bytes required before splitting into multiple subcompactions.
  pub min_subcompaction_bytes: u64,
  /// Per-output SST byte quota triggering incremental checkpoint persistence (`0` resolves to
  /// the 8 MiB default).
  pub max_output_sst_bytes: u64,
}

impl Default for SubcompactCfg {
  fn default() -> Self {
    Self {
      target_subjob_cnt: 4,
      min_subcompaction_bytes: 64 * 1024,
      max_output_sst_bytes: DEFAULT_MAX_OUTPUT_SST_BYTES,
    }
  }
}

impl SubcompactCfg {
  /// Resolves `max_output_sst_bytes`, substituting the 8 MiB default when `0`
  /// and clamping to `stream_cap` when bounded.
  #[must_use]
  pub const fn resolved_max_output_bytes(&self, stream_cap: Option<u64>) -> u64 {
    clamp_output_bytes(self.max_output_sst_bytes, stream_cap)
  }
}

#[inline]
pub(crate) const fn clamp_output_bytes(requested: u64, stream_cap: Option<u64>) -> u64 {
  let base = if requested == 0 {
    DEFAULT_MAX_OUTPUT_SST_BYTES
  } else {
    requested
  };
  match stream_cap {
    Some(cap) if base > cap => cap,
    _ => base,
  }
}

/// Splits `sst_li` along SST key boundaries into strictly disjoint, contiguous
/// [`SubcompactionPlanSpec`] partitions covering `(-inf, +inf)` without gaps or overlaps.
pub fn split_subcompactions(
  sst_li: &[SstMeta],
  target_level: u8,
  cfg: SubcompactCfg,
  tier_spec: Option<JobTierSpec>,
) -> Vec<SubcompactionPlanSpec> {
  let domain = JobTierSpec::domain(tier_spec);
  if sst_li.is_empty() || !sst_li.iter().all(|s| s.valid_in(domain)) {
    return Vec::new();
  }
  let mut ordered: Vec<&SstMeta> = sst_li.iter().collect();
  ordered.sort_by(|a, b| {
    Reverse(a.level)
      .cmp(&Reverse(b.level))
      .then_with(|| a.id.cmp(&b.id))
  });

  let total_bytes: u64 = ordered.iter().map(|s| s.size_byte).sum();
  if cfg.target_subjob_cnt <= 1 || total_bytes < cfg.min_subcompaction_bytes {
    return vec![single_full_spec(&ordered, target_level, cfg, tier_spec)];
  }

  let mut boundaries: Vec<Vec<u8>> = Vec::with_capacity(ordered.len().saturating_mul(2));
  for sst in &ordered {
    if !sst.min_key.is_empty() {
      boundaries.push(user_key_boundary(domain, &sst.min_key));
    }
    if !sst.max_key.is_empty() && domain.cmp_keys(&sst.max_key, &sst.min_key).is_gt() {
      boundaries.push(user_key_boundary(domain, &sst.max_key));
    }
  }
  boundaries.sort_by(|a, b| domain.cmp_keys(a, b));
  boundaries.dedup();
  if boundaries.len() < 2 {
    return vec![single_full_spec(&ordered, target_level, cfg, tier_spec)];
  }

  let desired_parts = cfg.target_subjob_cnt.min(boundaries.len());
  if desired_parts <= 1 {
    return vec![single_full_spec(&ordered, target_level, cfg, tier_spec)];
  }

  let cut_cnt = desired_parts - 1;
  let cuts = select_byte_weighted_cuts(&ordered, &boundaries, domain, cut_cnt, desired_parts);
  if cuts.is_empty() {
    return vec![single_full_spec(&ordered, target_level, cfg, tier_spec)];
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
  type PartitionInputs = (CompactionRange, Vec<(u8, SstId)>);
  let mut merged: Vec<PartitionInputs> = Vec::with_capacity(raw_ranges.len());
  let mut pending_start: Option<Option<Vec<u8>>> = None;
  for mut range in raw_ranges {
    if let Some(s) = pending_start.take() {
      range.start_key = s;
    }
    let overlapping: Vec<(u8, SstId)> = ordered
      .iter()
      .filter(|sst| range.overlaps_sst_with_domain(&sst.min_key, &sst.max_key, domain))
      .map(|sst| (sst.level, sst.id))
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
    return vec![single_full_spec(&ordered, target_level, cfg, tier_spec)];
  }

  let max_output_bytes = cfg.resolved_max_output_bytes(None);
  let part_cnt = u32::try_from(merged.len()).unwrap_or(u32::MAX);
  merged
    .into_iter()
    .enumerate()
    .map(|(idx, (key_range, input_level_li))| {
      let input_sst_li = input_level_li.iter().map(|&(_, id)| id).collect();
      SubcompactionPlanSpec {
        input_sst_li,
        target_level,
        part_idx: u32::try_from(idx).unwrap_or(u32::MAX),
        part_cnt,
        key_range,
        tier_spec,
        max_output_bytes,
        can_drop_tombstones: false,
        input_level_li,
      }
    })
    .collect()
}

/// Selects interior cut boundaries aligned with cumulative `size_byte` prefix sums.
fn select_byte_weighted_cuts(
  ordered: &[&SstMeta],
  boundaries: &[Vec<u8>],
  domain: FilterKeyDomain,
  cut_cnt: usize,
  desired_parts: usize,
) -> Vec<Vec<u8>> {
  let bound_len = boundaries.len();
  let mut add_diff = vec![0_u128; bound_len + 1];
  let mut sub_diff = vec![0_u128; bound_len + 1];
  for sst in ordered {
    let min_b = user_key_boundary(domain, &sst.min_key);
    let max_b = user_key_boundary(domain, &sst.max_key);
    let lo = match boundaries.binary_search_by(|b| domain.cmp_keys(b, &min_b)) {
      Ok(i) | Err(i) => i,
    }
    .min(bound_len - 1);
    let hi = match boundaries.binary_search_by(|b| domain.cmp_keys(b, &max_b)) {
      Ok(i) | Err(i) => i,
    }
    .min(bound_len - 1)
    .max(lo);
    let Ok(span) = u128::try_from(hi - lo + 1) else {
      continue;
    };
    let weight = u128::from(sst.size_byte.max(1));
    let per = weight / span;
    let rem = weight % span;
    add_diff[lo] = add_diff[lo].saturating_add(per);
    sub_diff[hi + 1] = sub_diff[hi + 1].saturating_add(per);
    if rem > 0 {
      add_diff[lo] = add_diff[lo].saturating_add(rem);
      sub_diff[lo + 1] = sub_diff[lo + 1].saturating_add(rem);
    }
  }

  let mut prefix = Vec::with_capacity(bound_len + 1);
  prefix.push(0_u128);
  let mut active_weight = 0_u128;
  for idx in 0..bound_len {
    active_weight = active_weight
      .saturating_add(add_diff[idx])
      .saturating_sub(sub_diff[idx]);
    prefix.push(prefix[idx].saturating_add(active_weight));
  }
  let total_weight = prefix[bound_len];

  let mut cuts = Vec::with_capacity(cut_cnt);
  let mut last_cut = 0_usize;
  let Ok(denom) = u128::try_from(desired_parts) else {
    return cuts;
  };
  for i in 0..cut_cnt {
    let min_k = last_cut + 1;
    let max_k = bound_len - (cut_cnt - i);
    if min_k > max_k {
      break;
    }
    let Ok(numer) = u128::try_from(i + 1) else {
      break;
    };
    let target = (numer.saturating_mul(total_weight)) / denom;
    let mut best_k = min_k;
    let mut best_diff = prefix[min_k].abs_diff(target);
    for (offset, &pref) in prefix[min_k + 1..=max_k].iter().enumerate() {
      let k = min_k + 1 + offset;
      let diff = pref.abs_diff(target);
      if diff < best_diff || (diff == best_diff && pref >= target) {
        best_diff = diff;
        best_k = k;
      }
    }
    cuts.push(boundaries[best_k].clone());
    last_cut = best_k;
  }
  cuts
}

/// Normalizes a candidate split point to the canonical start of its user key group.
fn user_key_boundary(domain: FilterKeyDomain, key: &[u8]) -> Vec<u8> {
  if domain != FilterKeyDomain::UserKeyPrefix {
    return key.to_vec();
  }
  let prefix = domain.split_key(key);
  let mut out = Vec::with_capacity(prefix.len() + MVCC_TRAILER_LEN);
  out.extend_from_slice(prefix);
  out.resize(prefix.len() + MVCC_TRAILER_LEN, 0);
  out
}

fn single_full_spec(
  ordered: &[&SstMeta],
  target_level: u8,
  cfg: SubcompactCfg,
  tier_spec: Option<JobTierSpec>,
) -> SubcompactionPlanSpec {
  SubcompactionPlanSpec {
    input_sst_li: ordered.iter().map(|s| s.id).collect(),
    target_level,
    part_idx: 0,
    part_cnt: 1,
    key_range: CompactionRange::full(),
    tier_spec,
    max_output_bytes: cfg.resolved_max_output_bytes(None),
    can_drop_tombstones: false,
    input_level_li: ordered.iter().map(|s| (s.level, s.id)).collect(),
  }
}

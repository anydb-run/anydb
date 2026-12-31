//! Deterministic Sans-IO compaction volume planner based on live-byte ratio.

use alloc::vec::Vec;

/// Accounting summary for one sealed immutable pack volume.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PackStat {
  /// Immutable volume identifier.
  pub pack_id: u64,
  /// Total sealed pack size in bytes.
  pub total_bytes: u64,
  /// Bytes currently referenced by live object versions or multipart parts.
  pub live_bytes: u64,
}

impl PackStat {
  /// Computes reclaimable garbage bytes (`total_bytes.saturating_sub(live_bytes)`).
  #[inline]
  pub const fn reclaim_bytes(&self) -> u64 {
    self.total_bytes.saturating_sub(self.live_bytes)
  }

  /// Computes live ratio in basis points (`0..=10_000`).
  #[inline]
  pub fn live_ratio_bps(&self) -> u16 {
    if self.total_bytes == 0 {
      return 10_000;
    }
    let ratio = ((self.live_bytes as u128) * 10_000) / (self.total_bytes as u128);
    ratio.min(10_000) as u16
  }
}

/// Thresholds and IO budget governing deterministic pack compaction selection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CompactionPolicy {
  /// Packs with live ratio strictly below this basis-point threshold qualify (`0..=10_000`).
  pub min_live_ratio_bps: u16,
  /// Minimum reclaimable garbage bytes required before a pack is eligible.
  pub min_reclaim_bytes: u64,
  /// Maximum combined `total_bytes` selected in a single compaction batch.
  pub max_batch_bytes: u64,
}

impl Default for CompactionPolicy {
  fn default() -> Self {
    Self {
      min_live_ratio_bps: 7_000,
      min_reclaim_bytes: 16 * 1024 * 1024,
      max_batch_bytes: 256 * 1024 * 1024,
    }
  }
}

/// Pure stateless planner selecting the lowest-liveness volumes within a byte budget.
pub struct CompactionPicker;

impl CompactionPicker {
  /// Returns eligible `pack_id` values ordered by `(live_ratio_asc, reclaim_desc, pack_id_asc)`.
  pub fn pick(stat_li: &[PackStat], policy: CompactionPolicy) -> Vec<u64> {
    let mut candidate_li: Vec<(u16, u64, u64, u64)> = stat_li
      .iter()
      .filter_map(|stat| {
        let ratio = stat.live_ratio_bps();
        let reclaim = stat.reclaim_bytes();
        if ratio < policy.min_live_ratio_bps && reclaim >= policy.min_reclaim_bytes {
          Some((ratio, reclaim, stat.total_bytes, stat.pack_id))
        } else {
          None
        }
      })
      .collect();

    candidate_li.sort_unstable_by(|a, b| {
      a.0
        .cmp(&b.0)
        .then_with(|| b.1.cmp(&a.1))
        .then_with(|| a.3.cmp(&b.3))
    });

    let mut chosen = Vec::new();
    let mut used = 0u64;
    for (_, _, total_bytes, pack_id) in candidate_li {
      if used.saturating_add(total_bytes) > policy.max_batch_bytes {
        continue;
      }
      used += total_bytes;
      chosen.push(pack_id);
    }
    chosen
  }
}

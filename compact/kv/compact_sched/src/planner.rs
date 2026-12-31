//! Compaction plan generation with key-range overlap closure and canonical version ordering.

use std::{cmp::Reverse, collections::BTreeSet};

use anydb_kv_compact_spi::JobTierSpec;
use anydb_kv_format::FilterKeyDomain;
use anydb_spi_compact::SstId;

use crate::tier::TierPolicy;

/// Threshold configuration controlling when compaction plans trigger.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SchedPolicy {
  /// Minimum number of L0 SST files before triggering an L0->L1 compaction.
  pub l0_trigger_cnt: usize,
  /// Maximum byte budget allowed for a non-zero level before compacting to the next level.
  pub level_base_byte: u64,
  /// Multiplier applied per level above L1.
  pub level_ratio: u64,
  /// Tombstone ratio percentage (0..=100) triggering cleanup compaction.
  pub tombstone_pct: u8,
  /// Maximum LSM level index.
  pub max_level: u8,
}

impl Default for SchedPolicy {
  fn default() -> Self {
    Self {
      l0_trigger_cnt: 4,
      level_base_byte: 64 * 1024 * 1024,
      level_ratio: 10,
      tombstone_pct: 30,
      max_level: 6,
    }
  }
}

/// Summary metadata of one SST consumed by compaction planning and subcompaction splitting.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SstMeta {
  /// SST object identifier.
  pub id: SstId,
  /// Current LSM level (`0` for flush output).
  pub level: u8,
  /// Payload size in bytes.
  pub size_byte: u64,
  /// Total KV entries recorded in the SST.
  pub entry_cnt: u64,
  /// Tombstone entries recorded in the SST.
  pub tombstone_cnt: u64,
  /// Smallest key present in this SST.
  pub min_key: Vec<u8>,
  /// Largest key present in this SST.
  pub max_key: Vec<u8>,
}

impl SstMeta {
  /// Integer percentage of tombstones in this SST (`0..=100`).
  #[must_use]
  pub fn tombstone_ratio_pct(&self) -> u8 {
    if self.entry_cnt == 0 {
      return 0;
    }
    ((self.tombstone_cnt.saturating_mul(100)) / self.entry_cnt).min(100) as u8
  }

  pub(crate) fn valid_in(&self, domain: FilterKeyDomain) -> bool {
    !domain.cmp_keys(&self.min_key, &self.max_key).is_gt()
  }

  fn overlaps_range(&self, domain: FilterKeyDomain, min_key: &[u8], max_key: &[u8]) -> bool {
    !domain.cmp_keys(&self.min_key, max_key).is_gt()
      && !domain.cmp_keys(min_key, &self.max_key).is_gt()
  }
}

/// Snapshot of SSTs across all active levels.
#[derive(Debug, Clone, Default)]
pub struct LevelSnapshot {
  /// SST metadata grouped as one flat slice across levels.
  pub sst_li: Vec<SstMeta>,
}

/// Concrete compaction plan ready to be submitted into `.compactions`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactionPlan {
  /// Input SST IDs ordered canonically as `(level DESC, sst_id ASC)`.
  pub input_sst_li: Vec<SstId>,
  /// Target LSM level receiving the merged output.
  pub target_level: u8,
  /// Whether tombstones may be dropped (proven free of deeper overlapping SSTs).
  pub can_drop_tombstones: bool,
  /// Persisted MVCC safe-point timestamp eligible for version folding (`None` when deeper levels overlap or unset).
  pub gc_safe_point_ts: Option<u64>,
  /// Authoritative `(level, sst_id)` entries matching `input_sst_li`.
  pub input_level_li: Vec<(u8, SstId)>,
}

/// Deterministic compaction planner prioritizing L0 pressure, level size, then tombstones.
#[derive(Debug, Clone, Copy)]
pub struct CompactionPlanner {
  policy: SchedPolicy,
  domain: FilterKeyDomain,
  gc_safe_point_ts: Option<u64>,
}

impl CompactionPlanner {
  /// Creates a planner configured with `policy` and the shard's verified key `domain`.
  pub const fn new(policy: SchedPolicy, domain: FilterKeyDomain) -> Self {
    Self {
      policy,
      domain,
      gc_safe_point_ts: None,
    }
  }

  /// Uses the shard's ordering for boundaries, overlap closure and tombstone checks.
  #[must_use]
  pub const fn with_key_domain(mut self, domain: FilterKeyDomain) -> Self {
    self.domain = domain;
    self
  }

  pub(crate) const fn domain(&self) -> FilterKeyDomain {
    self.domain
  }

  pub(crate) fn job_tier(&self, target: u8, tier: Option<JobTierSpec>) -> Option<JobTierSpec> {
    let domain = self.domain;
    match tier {
      Some(spec) => Some(spec.with_key_domain(domain)),
      None if domain == FilterKeyDomain::UserKeyPrefix => {
        Some(JobTierSpec::for_level(target).with_key_domain(domain))
      }
      None => None,
    }
  }

  /// Attaches an authoritative MVCC `gc_safe_point` TSO watermark for bottommost folding.
  #[must_use]
  pub const fn with_gc_safe_point(mut self, gc_safe_point_ts: u64) -> Self {
    self.set_gc_safe_point(Some(gc_safe_point_ts));
    self
  }

  /// Updates the configured MVCC `gc_safe_point` TSO watermark (`None` or `0` clears it).
  pub const fn set_gc_safe_point(&mut self, gc_safe_point_ts: Option<u64>) {
    self.gc_safe_point_ts = match gc_safe_point_ts {
      Some(ts) if ts != 0 => Some(ts),
      _ => None,
    };
  }

  /// Returns the currently configured MVCC `gc_safe_point` TSO watermark.
  #[must_use]
  pub const fn gc_safe_point(&self) -> Option<u64> {
    self.gc_safe_point_ts
  }

  /// Selects the next compaction plan without external in-flight exclusions.
  pub fn plan(&self, snap: &LevelSnapshot) -> Option<CompactionPlan> {
    self.plan_with_in_flight(snap, &BTreeSet::new())
  }

  /// Selects the next compaction plan while skipping any trigger whose overlap closure touches
  /// `in_flight`.
  pub fn plan_with_in_flight(
    &self,
    snap: &LevelSnapshot,
    in_flight: &BTreeSet<SstId>,
  ) -> Option<CompactionPlan> {
    self.plan_with_gc_safe_point(snap, in_flight, self.gc_safe_point_ts)
  }

  /// Selects the next compaction plan carrying an explicit MVCC `gc_safe_point_ts` watermark.
  pub fn plan_with_gc_safe_point(
    &self,
    snap: &LevelSnapshot,
    in_flight: &BTreeSet<SstId>,
    gc_safe_point_ts: Option<u64>,
  ) -> Option<CompactionPlan> {
    let safe_point = gc_safe_point_ts.filter(|&ts| ts != 0);
    if !snap.sst_li.iter().all(|s| s.valid_in(self.domain)) {
      return None;
    }

    let l0_seeds: Vec<usize> = snap
      .sst_li
      .iter()
      .enumerate()
      .filter(|(_, s)| s.level == 0 && !in_flight.contains(&s.id))
      .map(|(idx, _)| idx)
      .collect();
    if l0_seeds.len() >= self.policy.l0_trigger_cnt {
      let target = 1.min(self.policy.max_level);
      if let Some(plan) =
        self.build_overlap_plan(snap, l0_seeds, (0, target), in_flight, safe_point)
      {
        return Some(plan);
      }
    }

    for level in 1..self.policy.max_level {
      let budget = self.level_budget(level);
      let mut level_candidates = Vec::new();
      let mut level_bytes = 0_u64;
      for (idx, s) in snap.sst_li.iter().enumerate() {
        if s.level == level && !in_flight.contains(&s.id) {
          level_bytes = level_bytes.saturating_add(s.size_byte);
          let next_overlap_bytes: u64 = snap
            .sst_li
            .iter()
            .filter(|next| {
              next.level == level + 1
                && next.overlaps_range(self.domain, s.min_key.as_slice(), s.max_key.as_slice())
            })
            .map(|next| next.size_byte)
            .fold(0_u64, u64::saturating_add);
          level_candidates.push((idx, next_overlap_bytes, s.size_byte, s.id));
        }
      }
      if level_bytes > budget {
        // Pick one bounded seed at a time (lowest next-level overlap ratio, then
        // largest size, then lowest id) instead of freezing the entire level.
        level_candidates.sort_by(|a, b| {
          let lhs = u128::from(a.1) * u128::from(b.2.max(1));
          let rhs = u128::from(b.1) * u128::from(a.2.max(1));
          lhs
            .cmp(&rhs)
            .then_with(|| Reverse(a.2).cmp(&Reverse(b.2)))
            .then_with(|| a.3.cmp(&b.3))
        });
        for (seed_idx, ..) in level_candidates {
          if let Some(plan) = self.build_overlap_plan(
            snap,
            vec![seed_idx],
            (level, level + 1),
            in_flight,
            safe_point,
          ) {
            return Some(plan);
          }
        }
      }
    }

    for (idx, sst) in snap.sst_li.iter().enumerate() {
      let level_eligible = if safe_point.is_some() {
        sst.level <= self.policy.max_level
      } else {
        sst.level < self.policy.max_level
      };
      if sst.tombstone_ratio_pct() >= self.policy.tombstone_pct
        && level_eligible
        && !in_flight.contains(&sst.id)
        && let Some(plan) = self.build_overlap_plan(
          snap,
          vec![idx],
          (sst.level, (sst.level + 1).min(self.policy.max_level)),
          in_flight,
          safe_point,
        )
      {
        return Some(plan);
      }
    }

    None
  }

  /// Selects the next compaction plan alongside its deterministic [`JobTierSpec`].
  pub fn plan_tiered(
    &self,
    snap: &LevelSnapshot,
    tier: &TierPolicy,
  ) -> Option<(CompactionPlan, JobTierSpec)> {
    self.plan_tiered_with_in_flight(snap, tier, &BTreeSet::new())
  }

  /// Selects the next compaction plan with its deterministic [`JobTierSpec`], respecting
  /// `in_flight` overlap exclusions.
  pub fn plan_tiered_with_in_flight(
    &self,
    snap: &LevelSnapshot,
    tier: &TierPolicy,
    in_flight: &BTreeSet<SstId>,
  ) -> Option<(CompactionPlan, JobTierSpec)> {
    let plan = self.plan_with_in_flight(snap, in_flight)?;
    let spec = tier.resolve(plan.target_level).with_key_domain(self.domain);
    Some((plan, spec))
  }

  fn build_overlap_plan(
    &self,
    snap: &LevelSnapshot,
    seed_indices: Vec<usize>,
    (src_level, target_level): (u8, u8),
    in_flight: &BTreeSet<SstId>,
    gc_safe_point_ts: Option<u64>,
  ) -> Option<CompactionPlan> {
    if seed_indices.is_empty() {
      return None;
    }
    let mut selected = BTreeSet::new();
    let first = &snap.sst_li[seed_indices[0]];
    let mut range_min = first.min_key.as_slice();
    let mut range_max = first.max_key.as_slice();
    for idx in seed_indices {
      let sst = &snap.sst_li[idx];
      selected.insert(idx);
      if self.domain.cmp_keys(&sst.min_key, range_min).is_lt() {
        range_min = sst.min_key.as_slice();
      }
      if self.domain.cmp_keys(&sst.max_key, range_max).is_gt() {
        range_max = sst.max_key.as_slice();
      }
    }

    loop {
      let mut added = false;
      for (idx, sst) in snap.sst_li.iter().enumerate() {
        if selected.contains(&idx) {
          continue;
        }
        if (sst.level == src_level || sst.level == target_level)
          && sst.overlaps_range(self.domain, range_min, range_max)
        {
          selected.insert(idx);
          if self.domain.cmp_keys(&sst.min_key, range_min).is_lt() {
            range_min = sst.min_key.as_slice();
          }
          if self.domain.cmp_keys(&sst.max_key, range_max).is_gt() {
            range_max = sst.max_key.as_slice();
          }
          added = true;
        }
      }
      if !added {
        break;
      }
    }

    if selected
      .iter()
      .any(|&idx| in_flight.contains(&snap.sst_li[idx].id))
    {
      return None;
    }

    let mut chosen: Vec<&SstMeta> = selected.into_iter().map(|idx| &snap.sst_li[idx]).collect();
    chosen.sort_by(|a, b| {
      Reverse(a.level)
        .cmp(&Reverse(b.level))
        .then_with(|| a.id.cmp(&b.id))
    });

    let can_drop_tombstones = !snap
      .sst_li
      .iter()
      .any(|s| s.level > target_level && s.overlaps_range(self.domain, range_min, range_max));

    let input_sst_li = chosen.iter().map(|s| s.id).collect();
    let input_level_li = chosen.iter().map(|s| (s.level, s.id)).collect();

    Some(CompactionPlan {
      input_sst_li,
      target_level,
      can_drop_tombstones,
      gc_safe_point_ts: if can_drop_tombstones {
        gc_safe_point_ts
      } else {
        None
      },
      input_level_li,
    })
  }

  fn level_budget(&self, level: u8) -> u64 {
    let mut budget = self.policy.level_base_byte;
    for _ in 1..level {
      budget = budget.saturating_mul(self.policy.level_ratio);
    }
    budget
  }
}

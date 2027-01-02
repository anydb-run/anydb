//! Compaction plan generation with key-range overlap closure and canonical version ordering.

use core::mem::take;
use std::{
  cmp::Reverse,
  collections::{BTreeMap, BTreeSet},
};

use anydb_kv_compact_spi::JobTierSpec;
use anydb_kv_format::FilterKeyDomain;
use anydb_spi_compact::SstId;

use crate::tier::TierPolicy;

/// Upper bound on L0 source files admitted into a single L0->L1 compaction batch.
const MAX_L0_COMPACTION_SOURCES: usize = 32;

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
}

/// Snapshot of SSTs across all active levels.
#[derive(Debug, Clone, Default)]
pub struct LevelSnapshot {
  /// SST metadata grouped as one flat slice across levels.
  pub sst_li: Vec<SstMeta>,
}

struct LevelEntry {
  idx: usize,
  prefix_max_idx: usize,
}

struct LevelIndex<'a> {
  snap: &'a LevelSnapshot,
  domain: FilterKeyDomain,
  levels: Vec<Vec<LevelEntry>>,
}

impl<'a> LevelIndex<'a> {
  fn new(snap: &'a LevelSnapshot, domain: FilterKeyDomain) -> Self {
    let max_lvl = snap.sst_li.iter().map(|s| s.level).max().unwrap_or(0);
    let mut levels: Vec<Vec<LevelEntry>> = (0..=usize::from(max_lvl)).map(|_| Vec::new()).collect();
    for (idx, sst) in snap.sst_li.iter().enumerate() {
      levels[usize::from(sst.level)].push(LevelEntry {
        idx,
        prefix_max_idx: idx,
      });
    }
    for entries in &mut levels {
      entries.sort_by(|a, b| {
        let sa = &snap.sst_li[a.idx];
        let sb = &snap.sst_li[b.idx];
        domain
          .cmp_keys(&sa.min_key, &sb.min_key)
          .then_with(|| domain.cmp_keys(&sa.max_key, &sb.max_key))
          .then_with(|| sa.id.cmp(&sb.id))
      });
      if let Some(first) = entries.first() {
        let mut best_max_idx = first.idx;
        for entry in entries.iter_mut() {
          if domain
            .cmp_keys(
              &snap.sst_li[entry.idx].max_key,
              &snap.sst_li[best_max_idx].max_key,
            )
            .is_gt()
          {
            best_max_idx = entry.idx;
          }
          entry.prefix_max_idx = best_max_idx;
        }
      }
    }
    Self {
      snap,
      domain,
      levels,
    }
  }

  #[inline]
  fn level_slice(&self, level: u8) -> &[LevelEntry] {
    self
      .levels
      .get(usize::from(level))
      .map_or(&[], Vec::as_slice)
  }

  fn overlap_candidate_range(&self, level: u8, min_key: &[u8], max_key: &[u8]) -> &[LevelEntry] {
    let entries = self.level_slice(level);
    let upper = entries.partition_point(|e| {
      !self
        .domain
        .cmp_keys(&self.snap.sst_li[e.idx].min_key, max_key)
        .is_gt()
    });
    if upper == 0 {
      return &[];
    }
    let first_possible = entries[..upper].partition_point(|e| {
      self
        .domain
        .cmp_keys(&self.snap.sst_li[e.prefix_max_idx].max_key, min_key)
        .is_lt()
    });
    &entries[first_possible..upper]
  }

  fn for_each_overlap(&self, level: u8, min_key: &[u8], max_key: &[u8], mut f: impl FnMut(usize)) {
    for entry in self.overlap_candidate_range(level, min_key, max_key) {
      let sst = &self.snap.sst_li[entry.idx];
      if !self.domain.cmp_keys(&sst.max_key, min_key).is_lt() {
        f(entry.idx);
      }
    }
  }

  fn has_overlap_in_level(&self, level: u8, min_key: &[u8], max_key: &[u8]) -> bool {
    self
      .overlap_candidate_range(level, min_key, max_key)
      .iter()
      .any(|entry| {
        !self
          .domain
          .cmp_keys(&self.snap.sst_li[entry.idx].max_key, min_key)
          .is_lt()
      })
  }

  fn has_deeper_overlap(&self, target_level: u8, min_key: &[u8], max_key: &[u8]) -> bool {
    let start = usize::from(target_level).saturating_add(1);
    for lvl in start..self.levels.len() {
      if self.has_overlap_in_level(lvl as u8, min_key, max_key) {
        return true;
      }
    }
    false
  }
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

  pub(crate) const fn max_level(&self) -> u8 {
    self.policy.max_level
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
    self.plan_with_watermarks(snap, in_flight, gc_safe_point_ts, &BTreeMap::new())
  }

  /// Selects the next compaction plan carrying an explicit MVCC `gc_safe_point_ts` watermark and
  /// skipping bottommost SSTs already compacted at `>= gc_safe_point_ts`.
  pub fn plan_with_watermarks(
    &self,
    snap: &LevelSnapshot,
    in_flight: &BTreeSet<SstId>,
    gc_safe_point_ts: Option<u64>,
    settled_watermarks: &BTreeMap<SstId, u64>,
  ) -> Option<CompactionPlan> {
    let safe_point = gc_safe_point_ts.filter(|&ts| ts != 0);
    if !snap.sst_li.iter().all(|s| s.valid_in(self.domain)) {
      return None;
    }
    let index = LevelIndex::new(snap, self.domain);

    let l0_free: Vec<usize> = index
      .level_slice(0)
      .iter()
      .map(|e| e.idx)
      .filter(|&idx| !in_flight.contains(&snap.sst_li[idx].id))
      .collect();
    if l0_free.len() >= self.policy.l0_trigger_cnt {
      let target = 1.min(self.policy.max_level);
      let min_sources = self.policy.l0_trigger_cnt.max(1);
      let max_sources = min_sources
        .saturating_mul(4)
        .clamp(min_sources, MAX_L0_COMPACTION_SOURCES);
      let batch_end = l0_free.len().min(max_sources);
      if let Some(plan) = self.build_overlap_plan(
        &index,
        l0_free[..batch_end].to_vec(),
        (0, target),
        in_flight,
        safe_point,
      ) {
        return Some(plan);
      }
      // Only relax the conflict-free run below `l0_trigger_cnt` under severe L0 backlog
      // to avoid 1-file write-amplification churn under normal concurrent L1 compactions.
      let severe_l0_backlog = l0_free.len() >= min_sources.saturating_mul(2).max(8);
      let fallback_min = if severe_l0_backlog {
        2.min(min_sources)
      } else {
        min_sources
      };
      if let Some(mut subset) = self.find_l0_conflict_free_run(&index, target, in_flight)
        && subset.len() >= fallback_min
      {
        subset.truncate(max_sources);
        if let Some(plan) =
          self.build_overlap_plan(&index, subset, (0, target), in_flight, safe_point)
        {
          return Some(plan);
        }
      }
    }

    for level in 1..self.policy.max_level {
      let budget = self.level_budget(level);
      let mut level_candidates = Vec::new();
      let mut level_bytes = 0_u64;
      for entry in index.level_slice(level) {
        let s = &snap.sst_li[entry.idx];
        if !in_flight.contains(&s.id) {
          level_bytes = level_bytes.saturating_add(s.size_byte);
          let mut next_overlap_bytes = 0_u64;
          index.for_each_overlap(level + 1, &s.min_key, &s.max_key, |next_idx| {
            next_overlap_bytes = next_overlap_bytes.saturating_add(snap.sst_li[next_idx].size_byte);
          });
          level_candidates.push((entry.idx, next_overlap_bytes, s.size_byte, s.id));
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
            &index,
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
      let is_bottommost_src = sst.level >= self.policy.max_level;
      let level_eligible = if is_bottommost_src {
        safe_point.is_some()
          && settled_watermarks
            .get(&sst.id)
            .is_none_or(|&done_sp| safe_point.is_some_and(|sp| sp > done_sp))
      } else {
        true
      };
      if sst.tombstone_ratio_pct() >= self.policy.tombstone_pct
        && level_eligible
        && !in_flight.contains(&sst.id)
        && let Some(plan) = self.build_overlap_plan(
          &index,
          vec![idx],
          (sst.level, (sst.level + 1).min(self.policy.max_level)),
          in_flight,
          safe_point,
        )
      {
        if !plan.can_drop_tombstones && (is_bottommost_src || plan.input_sst_li.len() <= 1) {
          continue;
        }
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
    self.plan_tiered_with_watermarks(
      snap,
      tier,
      in_flight,
      self.gc_safe_point_ts,
      &BTreeMap::new(),
    )
  }

  /// Selects the next tiered compaction plan carrying explicit safe-point and settled watermarks.
  pub fn plan_tiered_with_watermarks(
    &self,
    snap: &LevelSnapshot,
    tier: &TierPolicy,
    in_flight: &BTreeSet<SstId>,
    gc_safe_point_ts: Option<u64>,
    settled_watermarks: &BTreeMap<SstId, u64>,
  ) -> Option<(CompactionPlan, JobTierSpec)> {
    let plan = self.plan_with_watermarks(snap, in_flight, gc_safe_point_ts, settled_watermarks)?;
    let spec = tier.resolve(plan.target_level).with_key_domain(self.domain);
    Some((plan, spec))
  }

  fn find_l0_conflict_free_run(
    &self,
    index: &LevelIndex<'_>,
    target: u8,
    in_flight: &BTreeSet<SstId>,
  ) -> Option<Vec<usize>> {
    let l0 = index.level_slice(0);
    let l1 = if target == 0 {
      &[]
    } else {
      index.level_slice(target)
    };
    let (mut i, mut j) = (0_usize, 0_usize);
    let mut cur_max: Option<&[u8]> = None;
    let mut comp_l0 = Vec::new();
    let mut comp_blocked = false;
    let mut run_l0 = Vec::new();
    let mut best_run = Vec::new();

    while i < l0.len() || j < l1.len() {
      let take_l0 = match (l0.get(i), l1.get(j)) {
        (Some(a), Some(b)) => !self
          .domain
          .cmp_keys(
            &index.snap.sst_li[a.idx].min_key,
            &index.snap.sst_li[b.idx].min_key,
          )
          .is_gt(),
        (Some(_), None) => true,
        (None, Some(_)) => false,
        (None, None) => break,
      };
      let (idx, is_l0) = if take_l0 {
        let idx = l0[i].idx;
        i += 1;
        (idx, true)
      } else {
        let idx = l1[j].idx;
        j += 1;
        (idx, false)
      };
      let sst = &index.snap.sst_li[idx];
      if cur_max.is_some_and(|m| self.domain.cmp_keys(&sst.min_key, m).is_gt()) {
        if !comp_blocked {
          run_l0.append(&mut comp_l0);
        } else {
          comp_l0.clear();
          if run_l0.len() > best_run.len() {
            best_run = take(&mut run_l0);
          } else {
            run_l0.clear();
          }
        }
        cur_max = None;
        comp_blocked = false;
      }
      if cur_max.is_none_or(|m| self.domain.cmp_keys(&sst.max_key, m).is_gt()) {
        cur_max = Some(sst.max_key.as_slice());
      }
      if in_flight.contains(&sst.id) {
        comp_blocked = true;
      } else if is_l0 {
        comp_l0.push(idx);
      }
    }
    if !comp_blocked {
      run_l0.append(&mut comp_l0);
    } else if run_l0.len() > best_run.len() {
      best_run = take(&mut run_l0);
    }
    if run_l0.len() > best_run.len() {
      best_run = run_l0;
    }
    (!best_run.is_empty()).then_some(best_run)
  }

  fn build_overlap_plan(
    &self,
    index: &LevelIndex<'_>,
    seed_indices: Vec<usize>,
    (src_level, target_level): (u8, u8),
    in_flight: &BTreeSet<SstId>,
    gc_safe_point_ts: Option<u64>,
  ) -> Option<CompactionPlan> {
    if seed_indices.is_empty() {
      return None;
    }
    let snap = index.snap;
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
      let mut next_min = range_min;
      let mut next_max = range_max;
      let mut visit = |idx: usize| {
        if selected.insert(idx) {
          let sst = &snap.sst_li[idx];
          if self.domain.cmp_keys(&sst.min_key, next_min).is_lt() {
            next_min = sst.min_key.as_slice();
          }
          if self.domain.cmp_keys(&sst.max_key, next_max).is_gt() {
            next_max = sst.max_key.as_slice();
          }
          added = true;
        }
      };
      index.for_each_overlap(src_level, range_min, range_max, &mut visit);
      if target_level != src_level {
        index.for_each_overlap(target_level, range_min, range_max, &mut visit);
      }
      range_min = next_min;
      range_max = next_max;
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

    let can_drop_tombstones = !index.has_deeper_overlap(target_level, range_min, range_max);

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

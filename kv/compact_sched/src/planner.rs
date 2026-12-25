//! Compaction plan generation driven by L0 count, tombstone ratio, and level size budgets.

use anydb_kv_compact_spi::JobTierSpec;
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

/// Summary metadata of one SST consumed by the compaction planner.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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
}

impl SstMeta {
  /// Integer percentage of tombstones in this SST (`0..=100`).
  pub fn tombstone_ratio_pct(self) -> u8 {
    if self.entry_cnt == 0 {
      return 0;
    }
    ((self.tombstone_cnt.saturating_mul(100)) / self.entry_cnt).min(100) as u8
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
  /// Input SST IDs to merge.
  pub input_sst_li: Vec<SstId>,
  /// Target LSM level receiving the merged output.
  pub target_level: u8,
}

/// Deterministic compaction planner prioritizing L0 pressure, level size, then tombstones.
#[derive(Debug, Clone, Copy)]
pub struct CompactionPlanner {
  policy: SchedPolicy,
}

impl CompactionPlanner {
  /// Creates a planner configured with `policy`.
  pub fn new(policy: SchedPolicy) -> Self {
    Self { policy }
  }

  /// Selects the next compaction plan, or `None` when all levels remain within budget.
  pub fn plan(&self, snap: &LevelSnapshot) -> Option<CompactionPlan> {
    let l0_li: Vec<SstId> = snap
      .sst_li
      .iter()
      .filter(|s| s.level == 0)
      .map(|s| s.id)
      .collect();
    if l0_li.len() >= self.policy.l0_trigger_cnt {
      return Some(CompactionPlan {
        input_sst_li: l0_li,
        target_level: 1.min(self.policy.max_level),
      });
    }

    for level in 1..self.policy.max_level {
      let budget = self.level_budget(level);
      let level_sst_li: Vec<&SstMeta> = snap.sst_li.iter().filter(|s| s.level == level).collect();
      let level_bytes: u64 = level_sst_li.iter().map(|s| s.size_byte).sum();
      if level_bytes > budget && !level_sst_li.is_empty() {
        return Some(CompactionPlan {
          input_sst_li: level_sst_li.into_iter().map(|s| s.id).collect(),
          target_level: level + 1,
        });
      }
    }

    for sst in &snap.sst_li {
      if sst.tombstone_ratio_pct() >= self.policy.tombstone_pct && sst.level < self.policy.max_level
      {
        return Some(CompactionPlan {
          input_sst_li: vec![sst.id],
          target_level: sst.level + 1,
        });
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
    let plan = self.plan(snap)?;
    let spec = tier.resolve(plan.target_level);
    Some((plan, spec))
  }

  fn level_budget(&self, level: u8) -> u64 {
    let mut budget = self.policy.level_base_byte;
    for _ in 1..level {
      budget = budget.saturating_mul(self.policy.level_ratio);
    }
    budget
  }
}

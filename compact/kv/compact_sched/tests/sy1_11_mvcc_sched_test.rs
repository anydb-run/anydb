//! Regression tests for SY1_11 MVCC safe-point scheduling policy.

use std::{collections::BTreeSet, error::Error};

use anydb_kv_compact_sched::{CompactionPlanner, LevelSnapshot, SchedPolicy, SstMeta};
use anydb_kv_format::FilterKeyDomain;
use anydb_spi_compact::SstId;

type TestResult = Result<(), Box<dyn Error>>;

fn mk_sst(
  id: u64,
  level: u8,
  size_byte: u64,
  entry_cnt: u64,
  tombstone_cnt: u64,
  bounds: (&[u8], &[u8]),
) -> SstMeta {
  SstMeta {
    id: SstId(id),
    level,
    size_byte,
    entry_cnt,
    tombstone_cnt,
    min_key: bounds.0.to_vec(),
    max_key: bounds.1.to_vec(),
  }
}

#[test]
fn sy1_11_planner_arms_safe_point_when_bottommost_and_reclaims_max_level() -> TestResult {
  let safe_point = 500_000_u64;
  let planner = CompactionPlanner::new(
    SchedPolicy {
      l0_trigger_cnt: 4,
      level_base_byte: 1_000_000,
      level_ratio: 10,
      tombstone_pct: 30,
      max_level: 2,
    },
    FilterKeyDomain::FullKey,
  )
  .with_gc_safe_point(safe_point);

  // L1 -> L2 with no deeper overlap is bottommost-safe and carries gc_safe_point_ts.
  let l1_snap = LevelSnapshot {
    sst_li: vec![mk_sst(10, 1, 100, 10, 5, (b"a", b"m"))],
  };
  let l1_plan = planner.plan(&l1_snap).ok_or("expected L1->L2 plan")?;
  assert_eq!(l1_plan.target_level, 2);
  assert!(l1_plan.can_drop_tombstones);
  assert_eq!(l1_plan.gc_safe_point_ts, Some(safe_point));

  // Already at max_level with high tombstone ratio: skipped without safe point,
  // but scheduled as bottommost self-compaction when safe point is armed.
  let max_lvl_snap = LevelSnapshot {
    sst_li: vec![mk_sst(20, 2, 100, 10, 5, (b"a", b"m"))],
  };
  let without_sp = CompactionPlanner::new(
    SchedPolicy {
      l0_trigger_cnt: 4,
      level_base_byte: 1_000_000,
      level_ratio: 10,
      tombstone_pct: 30,
      max_level: 2,
    },
    FilterKeyDomain::FullKey,
  );
  assert!(without_sp.plan(&max_lvl_snap).is_none());

  let max_plan = planner
    .plan(&max_lvl_snap)
    .ok_or("expected max-level tombstone/MVCC plan")?;
  assert_eq!(max_plan.input_sst_li, vec![SstId(20)]);
  assert_eq!(max_plan.target_level, 2);
  assert!(max_plan.can_drop_tombstones);
  assert_eq!(max_plan.gc_safe_point_ts, Some(safe_point));
  Ok(())
}

#[test]
fn sy1_11_planner_withholds_safe_point_on_deeper_overlap() -> TestResult {
  let safe_point = 500_000_u64;
  let planner = CompactionPlanner::new(
    SchedPolicy {
      l0_trigger_cnt: 4,
      level_base_byte: 1_000_000,
      level_ratio: 10,
      tombstone_pct: 30,
      max_level: 4,
    },
    FilterKeyDomain::FullKey,
  )
  .with_gc_safe_point(safe_point);

  // Overlapping L3 SST blocks tombstone/MVCC safe-point folding during L1 -> L2.
  let snap = LevelSnapshot {
    sst_li: vec![
      mk_sst(10, 1, 100, 10, 5, (b"k:1", b"k:3")),
      mk_sst(2, 2, 100, 10, 0, (b"k:0", b"k:4")),
      mk_sst(1, 3, 100, 10, 0, (b"k:2", b"k:5")),
    ],
  };
  let plan = planner.plan(&snap).ok_or("expected L1->L2 plan")?;
  assert_eq!(plan.target_level, 2);
  assert!(!plan.can_drop_tombstones);
  assert_eq!(plan.gc_safe_point_ts, None);

  // Explicit plan_with_gc_safe_point(None) behaves without a safe point.
  let no_sp_plan = planner
    .plan_with_gc_safe_point(&snap, &BTreeSet::new(), None)
    .ok_or("expected plan without safe point")?;
  assert_eq!(no_sp_plan.gc_safe_point_ts, None);
  Ok(())
}

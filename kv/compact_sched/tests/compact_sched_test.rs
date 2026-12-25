use std::collections::BTreeSet;

use anydb_kv_compact_sched::{CompactionPlanner, LevelSnapshot, SchedPolicy, SstMeta};
use anydb_spi_compact::SstId;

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
fn planner_prioritizes_l0_then_budget_then_tombstone() {
  let planner = CompactionPlanner::new(SchedPolicy {
    l0_trigger_cnt: 3,
    level_base_byte: 100,
    level_ratio: 10,
    tombstone_pct: 40,
    max_level: 4,
  });

  // L0 count reaches threshold.
  let l0_snap = LevelSnapshot {
    sst_li: vec![
      mk_sst(1, 0, 10, 10, 0, (b"a", b"c")),
      mk_sst(2, 0, 10, 10, 0, (b"b", b"d")),
      mk_sst(3, 0, 10, 10, 0, (b"c", b"e")),
    ],
  };
  let plan = planner.plan(&l0_snap).unwrap();
  assert_eq!(plan.input_sst_li, vec![SstId(1), SstId(2), SstId(3)]);
  assert_eq!(plan.target_level, 1);
  assert!(plan.can_drop_tombstones);

  // L1 exceeds level_base_byte budget.
  let budget_snap = LevelSnapshot {
    sst_li: vec![
      mk_sst(10, 1, 70, 10, 0, (b"a", b"c")),
      mk_sst(11, 1, 50, 10, 0, (b"d", b"f")),
    ],
  };
  let plan = planner.plan(&budget_snap).unwrap();
  assert_eq!(plan.input_sst_li, vec![SstId(10), SstId(11)]);
  assert_eq!(plan.target_level, 2);

  // High tombstone ratio triggers cleanup even when under byte budget.
  let tomb_snap = LevelSnapshot {
    sst_li: vec![mk_sst(20, 2, 20, 10, 5, (b"a", b"m"))],
  };
  let plan = planner.plan(&tomb_snap).unwrap();
  assert_eq!(plan.input_sst_li, vec![SstId(20)]);
  assert_eq!(plan.target_level, 3);
}

#[test]
fn rl7_02_planner_expands_overlap_closure_and_sets_drop_tombstone_flag() {
  let planner = CompactionPlanner::new(SchedPolicy {
    l0_trigger_cnt: 4,
    level_base_byte: 1_000_000,
    level_ratio: 10,
    tombstone_pct: 30,
    max_level: 4,
  });

  // Counterexample 1: L1 has overlapping older sst_B(id=5, k..k) and high-tombstone sst_A(id=10, k..k),
  // plus overlapping L2 sst_D(id=2) and non-overlapping L2 sst_far(id=3), and deeper overlapping L3(id=1).
  let snap = LevelSnapshot {
    sst_li: vec![
      mk_sst(10, 1, 20, 10, 5, (b"k:1", b"k:3")),
      mk_sst(5, 1, 20, 10, 0, (b"k:0", b"k:2")),
      mk_sst(2, 2, 20, 10, 0, (b"k:0", b"k:4")),
      mk_sst(3, 2, 20, 10, 0, (b"z:0", b"z:9")),
      mk_sst(1, 3, 20, 10, 0, (b"k:2", b"k:5")),
    ],
  };
  let plan = planner.plan(&snap).unwrap();
  assert_eq!(plan.target_level, 2);
  // Authoritative (level DESC, sst_id ASC): L2(id=2), then L1(id=5), then L1(id=10).
  assert_eq!(plan.input_sst_li, vec![SstId(2), SstId(5), SstId(10)]);
  assert_eq!(
    plan.input_level_li,
    vec![(2, SstId(2)), (1, SstId(5)), (1, SstId(10))]
  );
  assert!(
    !plan.can_drop_tombstones,
    "overlapping L3 SST must forbid dropping tombstones at target_level=2"
  );

  // If overlapping L2 SST(id=2) is in-flight, planner must skip the conflicting plan instead of migrating without it.
  let mut in_flight = BTreeSet::new();
  in_flight.insert(SstId(2));
  assert!(
    planner.plan_with_in_flight(&snap, &in_flight).is_none(),
    "must skip plan when an overlapping target-level SST is in flight"
  );

  // Without overlapping L3 SST (only disjoint L3 z:0..z:9), tombstones MAY be dropped.
  let snap_safe = LevelSnapshot {
    sst_li: vec![
      mk_sst(10, 1, 20, 10, 5, (b"k:1", b"k:3")),
      mk_sst(5, 1, 20, 10, 0, (b"k:0", b"k:2")),
      mk_sst(2, 2, 20, 10, 0, (b"k:0", b"k:4")),
      mk_sst(1, 3, 20, 10, 0, (b"z:0", b"z:9")),
    ],
  };
  let safe_plan = planner.plan(&snap_safe).unwrap();
  assert!(safe_plan.can_drop_tombstones);
}

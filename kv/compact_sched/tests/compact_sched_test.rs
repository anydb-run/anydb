use anydb_kv_compact_sched::{CompactionPlanner, LevelSnapshot, SchedPolicy, SstMeta};
use anydb_kv_compact_spi::SstId;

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
      SstMeta {
        id: SstId(1),
        level: 0,
        size_byte: 10,
        entry_cnt: 10,
        tombstone_cnt: 0,
      },
      SstMeta {
        id: SstId(2),
        level: 0,
        size_byte: 10,
        entry_cnt: 10,
        tombstone_cnt: 0,
      },
      SstMeta {
        id: SstId(3),
        level: 0,
        size_byte: 10,
        entry_cnt: 10,
        tombstone_cnt: 0,
      },
    ],
  };
  let plan = planner.plan(&l0_snap).unwrap();
  assert_eq!(plan.input_sst_li, vec![SstId(1), SstId(2), SstId(3)]);
  assert_eq!(plan.target_level, 1);

  // L1 exceeds level_base_byte budget.
  let budget_snap = LevelSnapshot {
    sst_li: vec![
      SstMeta {
        id: SstId(10),
        level: 1,
        size_byte: 70,
        entry_cnt: 10,
        tombstone_cnt: 0,
      },
      SstMeta {
        id: SstId(11),
        level: 1,
        size_byte: 50,
        entry_cnt: 10,
        tombstone_cnt: 0,
      },
    ],
  };
  let plan = planner.plan(&budget_snap).unwrap();
  assert_eq!(plan.input_sst_li, vec![SstId(10), SstId(11)]);
  assert_eq!(plan.target_level, 2);

  // High tombstone ratio triggers cleanup even when under byte budget.
  let tomb_snap = LevelSnapshot {
    sst_li: vec![SstMeta {
      id: SstId(20),
      level: 2,
      size_byte: 20,
      entry_cnt: 10,
      tombstone_cnt: 5,
    }],
  };
  let plan = planner.plan(&tomb_snap).unwrap();
  assert_eq!(plan.input_sst_li, vec![SstId(20)]);
  assert_eq!(plan.target_level, 3);
}

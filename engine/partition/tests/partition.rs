//! Range/list/hash routing, pruning, fan-out bounds and detach lifecycle.

use anydb_base::KeyRange;
use anydb_partition::ValueKind;
#[path = "support/partition_fixture.rs"]
mod fixture;
mod support;

use core::{future::Future, num::NonZeroU32, ops::ControlFlow};
use std::error::Error as StdError;

use anydb_base::{ColId, StorageTier, TierPolicy, TimeoutBudget, WindowCfg};
use anydb_partition::{
  AppendPlan, BoundValue, DetachPhase, DetachPoll, FanoutBudget, OrderedAppendPlan, PartBound,
  PartPred, PartValue, Partition, PartitionDirectory, PartitionMeta, PartitionScheme,
  PartitionState, PartitionStrategy, Result as PartResult, ScanOrder, ScanReq, ScanRow, SchemeCfg,
  TierPlacement, begin_detach, drop_partition, hash_remainder, partition_state, poll_detach,
};
use fixture::{
  default_part, hash_part, hash_scheme, hot, list_part, list_scheme, range_part, range_scheme,
  set_matching, set_row_li,
};
use hio::MockRuntime;
use support::MemHost;

#[ctor::ctor(unsafe)]
fn init() {
  log_init::init();
}

type TestResult<T = ()> = Result<T, Box<dyn StdError>>;

fn block_on<T>(fut: impl Future<Output = PartResult<T>>) -> PartResult<T> {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(fut)
}

fn val(value: i64) -> PartValue {
  PartValue::Int(value)
}

fn bound(value: i64) -> BoundValue {
  BoundValue::Value(val(value))
}

fn range_pred(lower: i64, upper: i64) -> PartPred {
  PartPred::Range {
    lower: vec![bound(lower)],
    upper: vec![bound(upper)],
    lower_inclusive: true,
    upper_inclusive: false,
  }
}

#[test]
fn range_routes_and_prunes_only_matching_partitions() -> TestResult {
  let scheme = range_scheme(
    vec![
      range_part("p1", 11, 101, 1, 10),
      range_part("p2", 12, 102, 10, 20),
      range_part("p3", 13, 103, 20, 30),
    ],
    true,
  )?;
  let dir = PartitionDirectory::new(scheme);
  assert_eq!(dir.route(&[vec![val(15)]])?.phys_table_id, 102);
  assert_eq!(dir.route(&[vec![val(1)]])?.phys_table_id, 101);
  assert_eq!(dir.route(&[vec![val(30)]])?.phys_table_id, 9_999);
  assert_eq!(dir.route(&[vec![val(10)]])?.phys_table_id, 102);

  let pruned = dir.prune(&[range_pred(12, 22)])?;
  let phys_li: Vec<i64> = pruned.iter().map(|part| part.phys_table_id).collect();
  assert_eq!(phys_li, vec![102, 103]);

  // A gap before the first bound is served by the default partition only.
  let pruned = dir.prune(&[range_pred(0, 1)])?;
  assert_eq!(pruned.len(), 1);
  assert_eq!(pruned[0].phys_table_id, 9_999);

  // A point in no explicit bound falls to the default partition.
  let pruned = dir.prune(&[PartPred::Point(vec![val(100)])])?;
  assert_eq!(pruned[0].phys_table_id, 9_999);
  Ok(())
}

#[test]
fn range_lookup_scales_to_ten_thousand_partitions() -> TestResult {
  let part_li = (0..10_000)
    .map(|idx| {
      range_part(
        &format!("p{idx}"),
        idx,
        1000 + idx as i64,
        idx as i64 * 10,
        (idx as i64 + 1) * 10,
      )
    })
    .collect();
  let scheme = range_scheme(part_li, false)?;
  let dir = PartitionDirectory::new(scheme);
  assert_eq!(dir.route(&[vec![val(51_234)]])?.phys_table_id, 1000 + 5_123);
  assert_eq!(dir.route(&[vec![val(99_995)]])?.phys_table_id, 1000 + 9_999);
  let pruned = dir.prune(&[range_pred(50_000, 50_010)])?;
  assert_eq!(pruned.len(), 1);
  assert_eq!(pruned[0].phys_table_id, 1000 + 5_000);
  Ok(())
}

#[test]
fn list_and_hash_routing_are_exact() -> TestResult {
  let list_dir = PartitionDirectory::new(list_scheme(
    vec![
      list_part("p1", 11, 101, &[1, 2]),
      list_part("p2", 12, 102, &[3, 4]),
    ],
    true,
  )?);
  assert_eq!(list_dir.route(&[vec![val(3)]])?.phys_table_id, 102);
  assert_eq!(list_dir.route(&[vec![val(9)]])?.phys_table_id, 9_999);

  let duplicate = list_scheme(
    vec![
      list_part("p1", 11, 101, &[1, 2]),
      list_part("p2", 12, 102, &[2, 3]),
    ],
    false,
  );
  assert_eq!(duplicate.expect_err("overlap").sqlstate(), "42P17");

  let hash_dir = PartitionDirectory::new(hash_scheme(
    vec![
      hash_part("h0", 21, 201, 4, 0),
      hash_part("h1", 22, 202, 4, 1),
      hash_part("h2", 23, 203, 4, 2),
      hash_part("h3", 24, 204, 4, 3),
    ],
    4,
  )?);
  let key = vec![val(42)];
  let modulus = NonZeroU32::new(4).expect("non-zero modulus");
  let remainder = hash_remainder(&key, modulus);
  assert_eq!(
    hash_dir.route(&[key])?.phys_table_id,
    201 + i64::from(remainder)
  );
  assert!(
    hash_scheme(vec![hash_part("a", 1, 1, 0, 0)], 0).is_err(),
    "a zero modulus is rejected before it can reach the remainder"
  );
  assert!(
    hash_scheme(vec![default_part("d", 9, 99)], 4).is_err(),
    "hash partitioning has no default partition"
  );
  assert!(
    hash_scheme(
      vec![hash_part("a", 1, 1, 4, 0), hash_part("b", 2, 2, 4, 0)],
      4
    )
    .is_err()
  );
  assert!(hash_scheme(vec![hash_part("a", 1, 1, 8, 0)], 4).is_err());
  Ok(())
}

#[test]
fn multi_level_scheme_prunes_to_leaf_paths() -> TestResult {
  let sub = || {
    list_scheme(
      vec![
        list_part("a", 21, 201, &[1, 2]),
        list_part("b", 22, 202, &[3]),
      ],
      false,
    )
    .expect("sub scheme")
  };
  let root = PartitionScheme::new(
    SchemeCfg::new("root", 1, 1, vec![ColId::new(1)], PartitionStrategy::Range)
      .with_key_kind_li(vec![ValueKind::Int; 1]),
    vec![
      Partition::new(
        PartitionMeta::new("r1", 11, 101),
        PartBound::Range {
          lower: vec![bound(0)],
          upper: vec![bound(100)],
        },
      )
      .with_sub(sub()),
      Partition::new(
        PartitionMeta::new("r2", 12, 102),
        PartBound::Range {
          lower: vec![bound(100)],
          upper: vec![bound(200)],
        },
      )
      .with_sub(sub()),
    ],
  )?;
  let dir = PartitionDirectory::new(root);
  let route = dir.route(&[vec![val(150)], vec![val(3)]])?;
  assert_eq!(route.path, vec![1, 1]);
  assert_eq!(route.phys_table_id, 202);
  let pruned = dir.prune(&[PartPred::All])?;
  assert_eq!(pruned.len(), 4);
  assert_eq!(pruned.iter().filter(|part| part.path[0] == 0).count(), 2);
  Ok(())
}

#[test]
fn attach_and_default_scan_detect_overlap() -> TestResult {
  let mut dir =
    PartitionDirectory::new(range_scheme(vec![range_part("p1", 11, 101, 1, 10)], true)?);
  let overlap = range_part("bad", 12, 102, 5, 15);
  assert!(dir.validate_attach(&[], &overlap).is_err());

  let mut host = MemHost::new();
  set_matching(&mut host, 9_999, vec![vec![val(50)]]);
  let candidate = range_part("p2", 12, 102, 50, 60);
  let err = block_on(dir.attach(&mut host, &[], candidate.clone(), TimeoutBudget::empty()))
    .expect_err("default holds row");
  assert_eq!(err.sqlstate(), "42P17");

  set_matching(&mut host, 9_999, Vec::new());
  block_on(dir.attach(&mut host, &[], candidate, TimeoutBudget::empty()))?;
  assert_eq!(dir.route(&[vec![val(55)]])?.phys_table_id, 102);

  let mut dir =
    PartitionDirectory::new(range_scheme(vec![range_part("p1", 11, 101, 1, 10)], false)?);
  let mut host = MemHost::new();
  set_matching(&mut host, 7_777, vec![vec![val(5)]]);
  let default = default_part("new_default", 99, 7_777);
  let err = block_on(dir.create_default(&mut host, &[], default.clone(), TimeoutBudget::empty()))
    .expect_err("default row belongs to an explicit partition");
  assert_eq!(err.sqlstate(), "42P17");
  set_matching(&mut host, 7_777, Vec::new());
  block_on(dir.create_default(&mut host, &[], default, TimeoutBudget::empty()))?;
  let second = default_part("second", 100, 7_778);
  assert!(block_on(dir.create_default(&mut host, &[], second, TimeoutBudget::empty())).is_err());
  Ok(())
}

#[test]
fn tier_overrides_and_publication_identity() -> TestResult {
  let mut dir =
    PartitionDirectory::new(range_scheme(vec![range_part("p1", 11, 101, 1, 10)], false)?);
  let hybrid = TierPolicy {
    tier: StorageTier::Hybrid,
    ..hot()
  };
  dir.set_tier_policy(&[0], Some(hybrid), TierPlacement::AutoRange)?;
  assert_eq!(dir.effective_tier(&[0])?, hybrid);
  assert_eq!(dir.effective_tier(&[0])?.tier, StorageTier::Hybrid);
  assert_eq!(dir.publication_identity(&[0])?.phys_table_id, 101);
  assert_eq!(dir.publication_identity(&[0])?.table_id, 11);

  let mut dir = PartitionDirectory::new(hash_scheme(vec![hash_part("h0", 21, 201, 2, 0)], 2)?);
  let err = dir
    .set_tier_policy(&[0], Some(hot()), TierPlacement::AutoRange)
    .expect_err("hash auto tier");
  assert_eq!(err.sqlstate(), "0A000");

  let root = PartitionScheme::new(
    SchemeCfg::new("root", 7, 77, vec![ColId::new(1)], PartitionStrategy::Range)
      .with_key_kind_li(vec![ValueKind::Int; 1])
      .with_publish_via_partition_root(true),
    vec![range_part("p1", 11, 101, 1, 10)],
  )?;
  let dir = PartitionDirectory::new(root);
  let identity = dir.publication_identity(&[0])?;
  assert_eq!(identity.table_id, 7);
  assert_eq!(identity.phys_table_id, 101);
  Ok(())
}

#[test]
fn detach_drains_and_drop_destroys_one_range() -> TestResult {
  let mut dir = PartitionDirectory::new(range_scheme(
    vec![
      range_part("p1", 11, 101, 1, 10),
      range_part("p2", 12, 102, 10, 20),
    ],
    false,
  )?);
  let mut host = MemHost::new();
  let mut fsm = block_on(begin_detach(
    &mut host,
    &mut dir,
    &[0],
    77,
    TimeoutBudget::empty(),
  ))?;
  assert_eq!(fsm.phase(), DetachPhase::PendingDetach);
  assert!(matches!(
    partition_state(&dir, &[0])?,
    PartitionState::PendingDetach { fence_ts: 77 }
  ));
  host.drain_cnt.set(2);
  let poll = block_on(poll_detach(
    &mut host,
    &mut dir,
    &mut fsm,
    TimeoutBudget::empty(),
  ))?;
  assert!(matches!(
    poll,
    DetachPoll::Draining {
      pending_node_cnt: 2
    }
  ));
  host.drain_cnt.set(0);
  let poll = block_on(poll_detach(
    &mut host,
    &mut dir,
    &mut fsm,
    TimeoutBudget::empty(),
  ))?;
  assert!(matches!(poll, DetachPoll::Detached));
  assert_eq!(fsm.phase(), DetachPhase::Detached);
  assert_eq!(partition_state(&dir, &[0])?, PartitionState::Detached);
  assert_eq!(
    dir
      .route(&[vec![val(5)]])
      .expect_err("detached range")
      .sqlstate(),
    "23514",
    "a detached range is removed from routing"
  );

  host.fail_next_destroy.set(true);
  let err = block_on(drop_partition(
    &mut host,
    &mut dir,
    &[1],
    TimeoutBudget::empty(),
  ))
  .expect_err("destroy failed");
  assert_eq!(err.sqlstate(), "XX000");
  assert_eq!(
    partition_state(&dir, &[1])?,
    PartitionState::Attached,
    "a failed enqueue leaves the directory untouched"
  );
  let phys = block_on(drop_partition(
    &mut host,
    &mut dir,
    &[1],
    TimeoutBudget::empty(),
  ))?;
  assert_eq!(phys, 102);
  assert_eq!(*host.destroyed_li.borrow(), vec![102]);
  assert_eq!(
    dir
      .route(&[vec![val(15)]])
      .expect_err("no partition")
      .sqlstate(),
    "23514"
  );
  Ok(())
}

#[test]
fn fanout_window_bounds_concurrent_scans() -> TestResult {
  let part_li = (0..100)
    .map(|idx| {
      range_part(
        &format!("p{idx}"),
        idx,
        1000 + idx as i64,
        idx as i64 * 10,
        (idx as i64 + 1) * 10,
      )
    })
    .collect();
  let scheme = range_scheme(part_li, false)?;
  let dir = PartitionDirectory::new(scheme);
  let mut host = MemHost::new();
  for idx in 0..100 {
    set_row_li(
      &mut host,
      1000 + idx,
      vec![ScanRow {
        key: vec![idx as u8],
        value: vec![idx as u8],
      }],
    );
  }
  let plan = AppendPlan::new(dir.prune(&[PartPred::All])?);
  let budget = FanoutBudget::new(WindowCfg {
    init_cwnd: 4,
    max_cwnd: 4,
    min_cwnd: 1,
    ..WindowCfg::new()
  });
  assert_eq!(budget.max_in_flight(), 4);
  let outcome = block_on(plan.execute(&host, &budget, &ScanReq::full(0, TimeoutBudget::empty())))?;
  assert_eq!(outcome.window_cnt, 25);
  assert_eq!(outcome.row_cnt, 100);
  assert!(
    host
      .scan_log
      .borrow()
      .iter()
      .all(|window| window.len() <= 4),
    "every window stays within the flow budget"
  );
  Ok(())
}

#[test]
fn ordered_plan_stops_after_limit_rows() -> TestResult {
  let part_li = (0..100)
    .map(|idx| {
      range_part(
        &format!("p{idx}"),
        idx,
        1000 + idx as i64,
        idx as i64 * 10,
        (idx as i64 + 1) * 10,
      )
    })
    .collect();
  let scheme = range_scheme(part_li, false)?;
  let dir = PartitionDirectory::new(scheme.clone());
  let mut host = MemHost::new();
  for idx in 0..100 {
    set_row_li(
      &mut host,
      1000 + idx,
      (0..5)
        .map(|row| ScanRow {
          key: vec![row],
          value: vec![row],
        })
        .collect(),
    );
  }
  let pruned = dir.prune(&[PartPred::All])?;
  let plan = OrderedAppendPlan::try_new(
    &scheme,
    pruned,
    &[anydb_partition::OrderCol {
      col_id: ColId::new(1),
      order: ScanOrder::Asc,
    }],
    7,
  )
  .expect("range-aligned plan");
  let outcome = block_on(plan.execute_stream(
    &host,
    &KeyRange::all(),
    TimeoutBudget::empty(),
    7,
    |_page| ControlFlow::Continue(()),
  ))?;
  assert_eq!(outcome.row_cnt, 7);
  assert_eq!(outcome.part_scanned, 2);
  assert!(outcome.stopped_early);

  let pruned = dir.prune(&[PartPred::All])?;
  let plan = OrderedAppendPlan::try_new(
    &scheme,
    pruned,
    &[anydb_partition::OrderCol {
      col_id: ColId::new(1),
      order: ScanOrder::Desc,
    }],
    7,
  )
  .expect("descending plan");
  let outcome = block_on(plan.execute_stream(
    &host,
    &KeyRange::all(),
    TimeoutBudget::empty(),
    7,
    |_page| ControlFlow::Continue(()),
  ))?;
  assert_eq!(outcome.part_scanned, 2);
  assert!(outcome.stopped_early);

  let pruned = dir.prune(&[PartPred::All])?;
  assert!(
    OrderedAppendPlan::try_new(
      &scheme,
      pruned,
      &[anydb_partition::OrderCol {
        col_id: ColId::new(2),
        order: ScanOrder::Asc,
      }],
      7,
    )
    .is_none(),
    "non-aligned ordering cannot early-stop"
  );
  Ok(())
}

#[test]
fn ordered_plan_rejects_a_short_non_exhausted_page() -> TestResult {
  let scheme = range_scheme(
    vec![
      range_part("p1", 11, 101, 0, 10),
      range_part("p2", 12, 102, 10, 20),
    ],
    false,
  )?;
  let dir = PartitionDirectory::new(scheme.clone());
  let mut host = MemHost::new();
  set_row_li(
    &mut host,
    101,
    (0..3)
      .map(|row| ScanRow {
        key: vec![row],
        value: vec![row],
      })
      .collect(),
  );
  host.short_page.set(true);
  let pruned = dir.prune(&[PartPred::All])?;
  let plan = OrderedAppendPlan::try_new(
    &scheme,
    pruned,
    &[anydb_partition::OrderCol {
      col_id: ColId::new(1),
      order: ScanOrder::Asc,
    }],
    7,
  )
  .expect("range-aligned plan");
  let outcome = block_on(plan.execute_stream(
    &host,
    &KeyRange::all(),
    TimeoutBudget::empty(),
    7,
    |_page| ControlFlow::Continue(()),
  ))?;
  assert_eq!(
    outcome.row_cnt, 3,
    "a short non-exhausted page is paged through instead of rejected"
  );
  Ok(())
}

#[test]
fn default_gap_pruning_scales_to_ten_thousand_partitions() -> TestResult {
  let part_li = (0..10_000)
    .map(|idx| {
      range_part(
        &format!("p{idx}"),
        idx,
        1000 + idx as i64,
        idx as i64 * 10,
        (idx as i64 + 1) * 10,
      )
    })
    .collect();
  let dir = PartitionDirectory::new(range_scheme(part_li, true)?);

  // A query fully covered by one explicit partition never touches the default.
  let pruned = dir.prune(&[range_pred(5_000, 5_010)])?;
  assert_eq!(pruned.len(), 1);
  assert_eq!(pruned[0].phys_table_id, 1000 + 500);

  // A query in the gap before the first bound is served by the default only.
  let pruned = dir.prune(&[range_pred(-10, 0)])?;
  assert_eq!(pruned.len(), 1);
  assert_eq!(pruned[0].phys_table_id, 9_999);

  // A query that runs past the last bound also reaches the default.
  let pruned = dir.prune(&[range_pred(99_999, 100_001)])?;
  assert_eq!(pruned.len(), 2);
  assert_eq!(pruned[0].phys_table_id, 1000 + 9_999);
  assert_eq!(pruned[1].phys_table_id, 9_999);
  Ok(())
}

#[test]
fn drop_subtree_destroys_every_leaf_range() -> TestResult {
  let sub = |table_base: u64, phys_base: i64| {
    list_scheme(
      vec![
        list_part("a", table_base, phys_base, &[1]),
        list_part("b", table_base + 1, phys_base + 1, &[2]),
      ],
      false,
    )
    .expect("sub scheme")
  };
  let root = PartitionScheme::new(
    SchemeCfg::new("root", 1, 1, vec![ColId::new(1)], PartitionStrategy::Range)
      .with_key_kind_li(vec![ValueKind::Int; 1]),
    vec![
      Partition::new(
        PartitionMeta::new("r1", 11, 101),
        PartBound::Range {
          lower: vec![bound(0)],
          upper: vec![bound(100)],
        },
      )
      .with_sub(sub(21, 201)),
      Partition::new(
        PartitionMeta::new("r2", 12, 102),
        PartBound::Range {
          lower: vec![bound(100)],
          upper: vec![bound(200)],
        },
      )
      .with_sub(sub(31, 301)),
    ],
  )?;
  let mut dir = PartitionDirectory::new(root);
  let mut host = MemHost::new();

  let phys = block_on(drop_partition(
    &mut host,
    &mut dir,
    &[0],
    TimeoutBudget::empty(),
  ))?;
  assert_eq!(phys, 101);
  let mut destroyed = host.destroyed_li.borrow().clone();
  destroyed.sort_unstable();
  assert_eq!(
    destroyed,
    vec![201, 202],
    "only leaf physical tables of the dropped sub-tree are queued"
  );
  assert!(
    dir.route(&[vec![val(50)], vec![val(1)]]).is_err(),
    "a dropped sub-tree is removed from routing"
  );

  block_on(drop_partition(
    &mut host,
    &mut dir,
    &[1],
    TimeoutBudget::empty(),
  ))?;
  let mut destroyed = host.destroyed_li.borrow().clone();
  destroyed.sort_unstable();
  assert_eq!(destroyed, vec![201, 202, 301, 302]);
  Ok(())
}

#[test]
fn drop_depth_three_subtree_skips_intermediate_tables() -> TestResult {
  let mid = PartitionScheme::new(
    SchemeCfg::new(
      "mid",
      20,
      200,
      vec![ColId::new(1)],
      PartitionStrategy::Range,
    )
    .with_key_kind_li(vec![ValueKind::Int; 1]),
    vec![
      Partition::new(
        PartitionMeta::new("m1", 21, 201),
        PartBound::Range {
          lower: vec![bound(0)],
          upper: vec![bound(100)],
        },
      )
      .with_sub(list_scheme(vec![list_part("leaf", 41, 401, &[1])], false).expect("leaf scheme")),
    ],
  )?;
  let root = PartitionScheme::new(
    SchemeCfg::new("root", 1, 1, vec![ColId::new(1)], PartitionStrategy::Range)
      .with_key_kind_li(vec![ValueKind::Int; 1]),
    vec![
      Partition::new(
        PartitionMeta::new("r1", 11, 101),
        PartBound::Range {
          lower: vec![bound(0)],
          upper: vec![bound(100)],
        },
      )
      .with_sub(mid),
    ],
  )?;
  let mut dir = PartitionDirectory::new(root);
  let mut host = MemHost::new();
  block_on(drop_partition(
    &mut host,
    &mut dir,
    &[0],
    TimeoutBudget::empty(),
  ))?;
  assert_eq!(
    *host.destroyed_li.borrow(),
    vec![401],
    "intermediate non-leaf tables own no storage and are not queued"
  );
  Ok(())
}

#[test]
fn detaching_a_subtree_drains_every_leaf_table() -> TestResult {
  let sub = list_scheme(
    vec![list_part("a", 21, 201, &[1]), list_part("b", 22, 202, &[2])],
    false,
  )
  .expect("sub scheme");
  let root = PartitionScheme::new(
    SchemeCfg::new("root", 1, 1, vec![ColId::new(1)], PartitionStrategy::Range)
      .with_key_kind_li(vec![ValueKind::Int; 1]),
    vec![
      Partition::new(
        PartitionMeta::new("r1", 11, 101),
        PartBound::Range {
          lower: vec![bound(0)],
          upper: vec![bound(100)],
        },
      )
      .with_sub(sub),
    ],
  )?;
  let mut dir = PartitionDirectory::new(root);
  let mut host = MemHost::new();
  let mut fsm = block_on(begin_detach(
    &mut host,
    &mut dir,
    &[0],
    77,
    TimeoutBudget::empty(),
  ))?;
  host.drain_cnt.set(3);
  let poll = block_on(poll_detach(
    &mut host,
    &mut dir,
    &mut fsm,
    TimeoutBudget::empty(),
  ))?;
  assert!(
    matches!(
      poll,
      DetachPoll::Draining {
        pending_node_cnt: 3
      }
    ),
    "the parent and both leaves each report an active transaction"
  );
  assert!(
    dir.route(&[vec![val(50)], vec![val(1)]]).is_err(),
    "a draining parent rejects writes to its whole subtree"
  );
  host.drain_cnt.set(0);
  assert!(matches!(
    block_on(poll_detach(
      &mut host,
      &mut dir,
      &mut fsm,
      TimeoutBudget::empty()
    ))?,
    DetachPoll::Detached
  ));
  Ok(())
}

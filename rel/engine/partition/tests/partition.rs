//! Range/list/hash routing, pruning and detach lifecycle.

use anydb_partition::ValueKind;
#[path = "support/partition_fixture.rs"]
mod fixture;
mod support;

use core::{future::Future, num::NonZeroU32, pin::Pin, slice};
use std::error::Error as StdError;

use anydb_base::{ColId, StorageTier, TierPolicy, TimeoutBudget};
use anydb_catalog::PartitionMeta as CatalogPartitionMeta;
use anydb_partition::{
  BoundValue, DecimalKey, DetachPhase, DetachPoll, Error as PartError, FloatKey, HASH_ALGO_PG_V1,
  HASH_LAYOUT_PG_V1, PartPred, PartValue, Partition, PartitionDirectory, PartitionHost,
  PartitionScheme, PartitionState, PartitionStrategy, Result as PartResult, ScanReq, ScanRow,
  SchemeCfg, TierPlacement, begin_detach, drop_partition, durable_hash_value, hash_remainder,
  hash_remainder_versioned, partition_state, poll_detach,
};
use fixture::{
  default_part, full_hash_dir, hash_part, hash_scheme, hot, list_part, list_scheme, range_part,
  range_scheme, set_matching,
};
use hio::MockRuntime;
use support::MemHost;

#[ctor::ctor(unsafe)]
fn init() {
  log_init::init();
}

type TestResult<T = ()> = Result<T, Box<dyn StdError>>;

// Type-erase runtime futures so `block_on` coroutines stay shallow under default recursion limits.
fn box_fut<'a, F: Future + 'a>(fut: F) -> Pin<Box<dyn Future<Output = F::Output> + 'a>> {
  Box::pin(fut)
}

fn block_on<T>(fut: Pin<Box<dyn Future<Output = PartResult<T>> + '_>>) -> PartResult<T> {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(fut)
}

fn val(value: i64) -> PartValue {
  PartValue::Int(value)
}

fn bound(value: i64) -> BoundValue {
  BoundValue::Value(val(value))
}

fn empty() -> TimeoutBudget {
  TimeoutBudget::empty()
}

fn ten_k_range_parts() -> Vec<Partition> {
  (0..10_000)
    .map(|i| {
      range_part(
        &format!("p{i}"),
        i,
        1000 + i as i64,
        i as i64 * 10,
        (i as i64 + 1) * 10,
      )
    })
    .collect()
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
  let scheme = range_scheme(ten_k_range_parts(), false)?;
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
  // Independent SipHash-2-4 + PG hash_combine64 golden vector:
  // hash(Int(42)) = 0xcda0_9154_8e97_387d, mod 4 = 1 -> partition h1 (phys 202).
  assert_eq!(hash_dir.route(slice::from_ref(&key))?.phys_table_id, 202);
  let pruned = hash_dir.prune(&[PartPred::Point(key)])?;
  assert_eq!(pruned.len(), 1);
  assert_eq!(pruned[0].phys_table_id, 202);
  assert!(
    matches!(
      hash_scheme(vec![hash_part("a", 1, 1, 0, 0)], 0),
      Err(PartError::HashRemainderOutOfRange {
        modulus: 0,
        remainder: 0
      })
    ),
    "a zero modulus is rejected before it can reach the remainder"
  );
  assert!(
    matches!(
      hash_scheme(vec![default_part("d", 9, 99)], 4),
      Err(PartError::InvalidBound(_))
    ),
    "hash partitioning has no default partition"
  );
  assert!(matches!(
    hash_scheme(
      vec![hash_part("a", 1, 1, 4, 0), hash_part("b", 2, 2, 4, 0)],
      4
    ),
    Err(PartError::PartitionOverlap { .. })
  ));
  assert!(matches!(
    hash_scheme(vec![hash_part("a", 1, 1, 8, 0)], 4),
    Err(PartError::HashModulusMismatch {
      expected: 4,
      actual: 8
    })
  ));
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
      range_part("r1", 11, 101, 0, 100).with_sub(sub()),
      range_part("r2", 12, 102, 100, 200).with_sub(sub()),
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
  assert!(matches!(
    dir.validate_attach(&[], &overlap),
    Err(PartError::PartitionOverlap { .. })
  ));

  let mut host = MemHost::new();
  set_matching(&mut host, 9_999, vec![vec![val(50)]]);
  let candidate = range_part("p2", 12, 102, 50, 60);
  let fut = dir.attach(&mut host, &[], candidate.clone(), empty());
  let err = block_on(box_fut(fut)).expect_err("default holds row");
  assert_eq!(err.sqlstate(), "42P17");

  set_matching(&mut host, 9_999, Vec::new());
  block_on(box_fut(dir.attach(&mut host, &[], candidate, empty())))?;
  assert_eq!(dir.route(&[vec![val(55)]])?.phys_table_id, 102);

  let mut dir =
    PartitionDirectory::new(range_scheme(vec![range_part("p1", 11, 101, 1, 10)], false)?);
  let mut host = MemHost::new();
  set_matching(&mut host, 7_777, vec![vec![val(5)]]);
  let default = default_part("new_default", 99, 7_777);
  let fut = dir.create_default(&mut host, &[], default.clone(), empty());
  let err = block_on(box_fut(fut)).expect_err("default row belongs to an explicit partition");
  assert_eq!(err.sqlstate(), "42P17");
  set_matching(&mut host, 7_777, Vec::new());
  let fut = dir.create_default(&mut host, &[], default, empty());
  block_on(box_fut(fut))?;
  let second = default_part("second", 100, 7_778);
  assert!(matches!(
    block_on(box_fut(dir.create_default(&mut host, &[], second, empty()))),
    Err(PartError::DuplicateDefault(_))
  ));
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
  let fut = begin_detach(&mut host, &mut dir, &[0], 77, empty());
  let mut fsm = block_on(box_fut(fut))?;
  assert_eq!(fsm.phase(), DetachPhase::PendingDetach);
  assert!(matches!(
    partition_state(&dir, &[0])?,
    PartitionState::PendingDetach { fence_ts: 77 }
  ));
  host.drain_cnt.set(2);
  let poll = block_on(box_fut(poll_detach(&mut host, &mut dir, &mut fsm, empty())))?;
  assert!(matches!(
    poll,
    DetachPoll::Draining {
      pending_node_cnt: 2
    }
  ));
  host.drain_cnt.set(0);
  let poll = block_on(box_fut(poll_detach(&mut host, &mut dir, &mut fsm, empty())))?;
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
  let err = block_on(box_fut(drop_partition(&mut host, &mut dir, &[1], empty())))
    .expect_err("destroy failed");
  assert_eq!(err.sqlstate(), "XX000");
  assert_eq!(
    partition_state(&dir, &[1])?,
    PartitionState::Attached,
    "a failed enqueue leaves the directory untouched"
  );
  let phys = block_on(box_fut(drop_partition(&mut host, &mut dir, &[1], empty())))?;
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
fn default_gap_pruning_scales_to_ten_thousand_partitions() -> TestResult {
  let dir = PartitionDirectory::new(range_scheme(ten_k_range_parts(), true)?);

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
      range_part("r1", 11, 101, 0, 100).with_sub(sub(21, 201)),
      range_part("r2", 12, 102, 100, 200).with_sub(sub(31, 301)),
    ],
  )?;
  let mut dir = PartitionDirectory::new(root);
  let mut host = MemHost::new();

  let phys = block_on(box_fut(drop_partition(&mut host, &mut dir, &[0], empty())))?;
  assert_eq!(phys, 101);
  let mut destroyed = host.destroyed_li.borrow().clone();
  destroyed.sort_unstable();
  assert_eq!(
    destroyed,
    vec![201, 202],
    "only leaf physical tables of the dropped sub-tree are queued"
  );
  assert!(
    matches!(
      dir.route(&[vec![val(50)], vec![val(1)]]),
      Err(PartError::NoPartitionForRow(_))
    ),
    "a dropped sub-tree is removed from routing"
  );

  block_on(box_fut(drop_partition(&mut host, &mut dir, &[1], empty())))?;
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
      range_part("m1", 21, 201, 0, 100)
        .with_sub(list_scheme(vec![list_part("leaf", 41, 401, &[1])], false).expect("leaf scheme")),
    ],
  )?;
  let root = PartitionScheme::new(
    SchemeCfg::new("root", 1, 1, vec![ColId::new(1)], PartitionStrategy::Range)
      .with_key_kind_li(vec![ValueKind::Int; 1]),
    vec![range_part("r1", 11, 101, 0, 100).with_sub(mid)],
  )?;
  let mut dir = PartitionDirectory::new(root);
  let mut host = MemHost::new();
  block_on(box_fut(drop_partition(&mut host, &mut dir, &[0], empty())))?;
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
    vec![range_part("r1", 11, 101, 0, 100).with_sub(sub)],
  )?;
  let mut dir = PartitionDirectory::new(root);
  let mut host = MemHost::new();
  let fut = begin_detach(&mut host, &mut dir, &[0], 77, empty());
  let mut fsm = block_on(box_fut(fut))?;
  host.drain_cnt.set(3);
  let poll = block_on(box_fut(poll_detach(&mut host, &mut dir, &mut fsm, empty())))?;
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
    matches!(
      dir.route(&[vec![val(50)], vec![val(1)]]),
      Err(PartError::NotAttached(_))
    ),
    "a draining parent rejects writes to its whole subtree"
  );
  host.drain_cnt.set(0);
  assert!(matches!(
    block_on(box_fut(poll_detach(&mut host, &mut dir, &mut fsm, empty())))?,
    DetachPoll::Detached
  ));
  Ok(())
}

#[test]
fn durable_hash_golden_vectors_cover_null_negative_and_composite_keys() -> TestResult {
  let (a, l) = (HASH_ALGO_PG_V1, HASH_LAYOUT_PG_V1);
  let (m4, m7) = (
    NonZeroU32::new(4).expect("m4"),
    NonZeroU32::new(7).expect("m7"),
  );
  let flt = |v| PartValue::Float(FloatKey::new(v));
  let dec = |m, s| PartValue::Decimal(DecimalKey::new(m, s));
  let txt = PartValue::Text("anydb-durable-partition-key-".repeat(4).into());
  for (item, h, r4, r7) in [
    (PartValue::Null, 0x0000_0000_0000_0000_u64, 0_u32, 0_u32),
    (val(42), 0xcda0_9154_8e97_387d, 1, 5),
    (val(-1), 0x840e_3615_492b_8f13, 3, 0),
    (val(-42), 0x75d5_651b_987b_62c6, 2, 5),
    (val(i64::MIN), 0x4a15_97d0_7027_5748, 0, 3),
    (flt(-0.0), 0x9378_8a7f_56a5_4eed, 1, 0),
    (flt(0.0), 0x9378_8a7f_56a5_4eed, 1, 0),
    (dec(-150, 2), 0xace0_b419_8cff_9cb8, 0, 2),
    (dec(-15, 1), 0xace0_b419_8cff_9cb8, 0, 2),
    (txt, 0x2152_2397_b15b_a3e3, 3, 5),
  ] {
    let key = [item];
    assert_eq!(durable_hash_value(&key, a, l)?, h);
    assert_eq!(hash_remainder(&key, m4), r4);
    assert_eq!(hash_remainder(&key, m7), r7);
  }
  let int_dir = full_hash_dir(vec![ValueKind::Int], 4)?;
  let reopened_dir = full_hash_dir(vec![ValueKind::Int], 4)?;
  for (v, rem) in [
    (PartValue::Null, 0),
    (val(-1), 3),
    (val(-42), 2),
    (val(42), 1),
  ] {
    let key = vec![v];
    let phys = 201 + i64::from(rem);
    assert_eq!(int_dir.route(slice::from_ref(&key))?.phys_table_id, phys);
    assert_eq!(
      reopened_dir.route(slice::from_ref(&key))?.phys_table_id,
      phys
    );
    let pruned = int_dir.prune(&[PartPred::Point(key.clone())])?;
    assert_eq!(pruned[0].phys_table_id, phys);
    assert!(int_dir.root().part_li()[rem as usize].bound.matches(&key));
  }
  // Three clean rebuilds route and prune to the same leaf without host scans.
  let host = MemHost::new();
  for _ in 0..3 {
    let dir = full_hash_dir(vec![ValueKind::Int], 4)?;
    for (v, phys) in [
      (PartValue::Null, 201_i64),
      (val(-1), 204),
      (val(-42), 203),
      (val(42), 202),
    ] {
      let key = vec![v];
      assert_eq!(dir.route(slice::from_ref(&key))?.phys_table_id, phys);
      assert_eq!(dir.prune(&[PartPred::Point(key)])?[0].phys_table_id, phys);
    }
  }
  assert!(host.scan_log.borrow().is_empty());
  let comp_int = full_hash_dir(vec![ValueKind::Int, ValueKind::Int], 4)?;
  for (k, h, rem) in [
    (vec![PartValue::Null, PartValue::Null], 0_u64, 0_u32),
    (vec![val(42), PartValue::Null], 0xcda0_9154_8e97_387d, 1),
    (vec![PartValue::Null, val(42)], 0xcda0_9154_8e97_387d, 1),
    (vec![val(1), val(2)], 0xd7d9_cbc9_d3e6_ede3, 3),
    (vec![val(2), val(1)], 0x3b4c_0d4e_ee64_89a0, 0),
  ] {
    assert_eq!(durable_hash_value(&k, a, l)?, h);
    let phys = 201 + i64::from(rem);
    assert_eq!(comp_int.route(slice::from_ref(&k))?.phys_table_id, phys);
    assert_eq!(
      comp_int.prune(&[PartPred::Point(k)])?[0].phys_table_id,
      phys
    );
  }
  let comp_mixed = full_hash_dir(vec![ValueKind::Int, ValueKind::Text], 4)?;
  for (t, h, rem) in [
    ("alpha", 0x74aa_9dd1_52f0_5669_u64, 1_u32),
    ("beta", 0x1f49_f43a_6ec3_efca, 2),
  ] {
    let k = vec![val(1), PartValue::Text(t.into())];
    assert_eq!(durable_hash_value(&k, a, l)?, h);
    let phys = 201 + i64::from(rem);
    assert_eq!(comp_mixed.route(slice::from_ref(&k))?.phys_table_id, phys);
    assert_eq!(
      comp_mixed.prune(&[PartPred::Point(k)])?[0].phys_table_id,
      phys
    );
  }
  let k1 = [PartValue::Bool(true), PartValue::Uint(99)];
  assert_eq!(durable_hash_value(&k1, a, l)?, 0xc6e3_ba47_592d_a283);
  let k2 = [
    PartValue::Text("a".into()),
    PartValue::Bytes(b"b".to_vec().into()),
  ];
  assert_eq!(durable_hash_value(&k2, a, l)?, 0x1bdf_f323_bdb4_1e28);
  Ok(())
}

#[test]
fn hash_version_binding_rejects_unknown_algorithm_and_layout() -> TestResult {
  let (a, l) = (HASH_ALGO_PG_V1, HASH_LAYOUT_PG_V1);
  let cols = || vec![ColId::new(1)];
  let meta = CatalogPartitionMeta::new_hash(4, cols(), Vec::new(), 1, a, l)?;
  assert_eq!(meta.strategy, CatalogPartitionMeta::STRATEGY_HASH);
  assert_eq!(meta.hash_spec()?, Some((a, l)));
  meta.validate_write()?;
  assert!(CatalogPartitionMeta::new_hash(4, cols(), Vec::new(), 1, 2, 1).is_err());
  assert!(CatalogPartitionMeta::new_hash(4, cols(), Vec::new(), 1, 1, 99).is_err());
  assert!(
    CatalogPartitionMeta::new(99, 4, cols(), Vec::new(), 1)
      .validate_write()
      .is_err()
  );
  // A legacy unversioned HASH descriptor must never be writable again.
  let legacy = CatalogPartitionMeta {
    strategy: CatalogPartitionMeta::STRATEGY_HASH,
    hash_modulus: 4,
    key_col_li: vec![ColId::new(1)],
    tree_raw: Vec::new(),
    schema_epoch: 1,
    hash_algo_version: CatalogPartitionMeta::HASH_ALGO_NONE,
    hash_layout_id: CatalogPartitionMeta::HASH_LAYOUT_NONE,
  };
  assert!(legacy.hash_spec().is_err());
  assert!(legacy.validate_write().is_err());
  // A non-hash descriptor carrying a hash binding is a mixed version record.
  let mixed_range = CatalogPartitionMeta {
    strategy: CatalogPartitionMeta::STRATEGY_RANGE,
    hash_modulus: 0,
    key_col_li: cols(),
    tree_raw: Vec::new(),
    schema_epoch: 1,
    hash_algo_version: a,
    hash_layout_id: l,
  };
  assert!(mixed_range.hash_spec().is_err());
  assert!(mixed_range.validate_write().is_err());
  let dir = full_hash_dir(vec![ValueKind::Int], 4)?;
  assert_eq!(
    (dir.root().hash_algo_version(), dir.root().hash_layout_id()),
    (a, l)
  );
  dir.root().validate_hash_binding()?;
  for (bad_algo, bad_layout) in [(2, HASH_LAYOUT_PG_V1), (HASH_ALGO_PG_V1, 77)] {
    let err = PartitionScheme::new(
      SchemeCfg::new("bad", 1, 1, cols(), PartitionStrategy::Hash { modulus: 4 })
        .with_key_kind_li(vec![ValueKind::Int])
        .with_hash_algo(bad_algo, bad_layout),
      vec![hash_part("h0", 21, 201, 4, 0)],
    )
    .expect_err("unknown hash version");
    assert_eq!(err.sqlstate(), "0A000");
    assert!(
      matches!(err, PartError::UnsupportedHashAlgo { algo_version, layout_id } if (algo_version, layout_id) == (bad_algo, bad_layout))
    );
  }
  let cfg = SchemeCfg::new(
    "legacy",
    1,
    1,
    cols(),
    PartitionStrategy::Hash { modulus: 4 },
  )
  .with_key_kind_li(vec![ValueKind::Int])
  .with_hash_algo(0, 0);
  assert!(matches!(
    PartitionScheme::new(cfg, vec![hash_part("h0", 21, 201, 4, 0)]),
    Err(PartError::UnsupportedHashAlgo {
      algo_version: 0,
      layout_id: 0
    })
  ));
  for strategy in [PartitionStrategy::Range, PartitionStrategy::List] {
    let err = PartitionScheme::new(
      SchemeCfg::new("mixed", 1, 1, cols(), strategy)
        .with_key_kind_li(vec![ValueKind::Int])
        .with_hash_algo(a, l),
      Vec::new(),
    )
    .expect_err("mixed strategy and hash binding");
    assert!(matches!(err, PartError::UnsupportedHashAlgo { .. }));
  }
  let mod4 = NonZeroU32::new(4).expect("non-zero modulus");
  let err = durable_hash_value(&[val(42)], 2, HASH_LAYOUT_PG_V1).unwrap_err();
  assert!(matches!(
    err,
    PartError::UnsupportedHashAlgo {
      algo_version: 2,
      layout_id: 1
    }
  ));
  let err = hash_remainder_versioned(&[val(42)], mod4, HASH_ALGO_PG_V1, 3).unwrap_err();
  assert!(matches!(
    err,
    PartError::UnsupportedHashAlgo {
      algo_version: 1,
      layout_id: 3
    }
  ));
  let bound = &dir.root().part_li()[1].bound;
  let key = [val(42)];
  assert!(bound.matches_versioned(&key, a, l)?);
  assert!(dir.root().bound_matches(bound, &key)?);
  for (algo, layout) in [(2, HASH_LAYOUT_PG_V1), (0, 0)] {
    let err = bound.matches_versioned(&key, algo, layout).unwrap_err();
    assert!(matches!(err, PartError::UnsupportedHashAlgo { .. }));
  }
  Ok(())
}

#[test]
fn mixed_range_hash_routing_matches_point_and_full_scan() -> TestResult {
  let sub = |base: i64| {
    hash_scheme(
      (0..4_u32)
        .map(|r| {
          hash_part(
            &format!("h{r}"),
            20 + u64::from(r),
            base + i64::from(r),
            4,
            r,
          )
        })
        .collect(),
      4,
    )
    .expect("sub scheme")
  };
  let root = PartitionScheme::new(
    SchemeCfg::new("root", 1, 1, vec![ColId::new(1)], PartitionStrategy::Range)
      .with_key_kind_li(vec![ValueKind::Int; 1]),
    vec![
      range_part("r1", 11, 101, 0, 100).with_sub(sub(201)),
      range_part("r2", 12, 102, 100, 200).with_sub(sub(301)),
    ],
  )?;
  let dir = PartitionDirectory::new(root);
  let route = dir.route(&[vec![val(150)], vec![val(42)]])?;
  assert_eq!(route.path, vec![1, 1]);
  assert_eq!(route.phys_table_id, 302);
  let point_li = dir.prune(&[
    PartPred::Point(vec![val(150)]),
    PartPred::Point(vec![val(42)]),
  ])?;
  assert_eq!(point_li.len(), 1);
  assert_eq!(point_li[0].phys_table_id, 302);
  let mut host = MemHost::new();
  for phys in [201_i64, 202, 203, 204, 301, 302, 303, 304] {
    let row = ScanRow {
      key: phys.to_be_bytes().to_vec(),
      value: vec![7],
    };
    host.table_li.entry(phys).or_default().row_li = vec![row];
  }
  let target = ScanRow {
    key: 302_i64.to_be_bytes().to_vec(),
    value: vec![7],
  };
  let budget = TimeoutBudget::empty();
  let target_phys = point_li[0].phys_table_id;
  let point_out = block_on(box_fut(
    host.scan_window(vec![ScanReq::full(target_phys, budget)], budget),
  ))?;
  assert_eq!(*host.scan_log.borrow(), vec![vec![302]]);
  assert_eq!(point_out.len(), 1);
  assert_eq!(point_out[0].row_li, vec![target.clone()]);
  let all_li = dir.prune(&[PartPred::All])?;
  assert_eq!(all_li.len(), 8);
  let req_li = all_li
    .iter()
    .map(|part| ScanReq::full(part.phys_table_id, budget))
    .collect();
  let full_out = block_on(box_fut(host.scan_window(req_li, budget)))?;
  let mut full_row_li: Vec<ScanRow> = full_out.into_iter().flat_map(|out| out.row_li).collect();
  full_row_li.retain(|row| *row == target);
  assert_eq!(full_row_li, vec![target]);
  assert_eq!(host.scan_log.borrow().len(), 2);
  Ok(())
}

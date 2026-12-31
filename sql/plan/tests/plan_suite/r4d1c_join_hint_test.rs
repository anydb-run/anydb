//! r4d1c regressions: hash join runtime filter hints must mirror the real
//! nullability and collation of the join key columns.

use anydb_plan::opt::{JoinEdge, JoinKindPlan, RelStat, reorder};
use anydb_spi_type::SqlType;

/// Builds a nullable or collated edge via struct update on the typed base.
fn edge(nullable: bool, binary: bool, key_type: SqlType) -> JoinEdge {
  JoinEdge {
    key_nullable: nullable,
    collation_is_binary: binary,
    ..JoinEdge::new_typed(0, 1, 0.01, true, key_type)
  }
}

#[test]
fn dynamic_hint_reflects_nullability_and_collation() {
  let rel_li = [
    RelStat::new(1_000.0, 100, false),
    RelStat::new(10.0, 10, false),
  ];

  let plan = reorder(&rel_li, &[edge(true, true, SqlType::Int4)]).expect("plan");
  assert_eq!(plan.kind, JoinKindPlan::HashJoin);
  let hint = plan.runtime_filter.expect("hash join hint");
  assert!(hint.has_null, "nullable key must admit nulls in the hint");
  assert!(hint.collation_is_binary);
  assert_eq!(hint.sql_type, SqlType::Int4);

  let plan = reorder(&rel_li, &[edge(false, false, SqlType::Text)]).expect("plan");
  let hint = plan.runtime_filter.expect("hash join hint");
  assert!(!hint.has_null);
  assert!(
    !hint.collation_is_binary,
    "locale collation must disable the hint"
  );
  assert_eq!(hint.sql_type, SqlType::Text);

  let plan = reorder(&rel_li, &[edge(false, true, SqlType::Int8)]).expect("plan");
  let hint = plan.runtime_filter.expect("hash join hint");
  assert!(!hint.has_null);
  assert!(hint.collation_is_binary);
}

#[test]
fn composite_keys_fold_nullability_and_collation() {
  let rel_li = [
    RelStat::new(1_000.0, 100, false),
    RelStat::new(1_000.0, 100, false),
  ];
  // Two equality columns form one composite build key: one nullable column
  // makes it admit nulls, one locale-collated column makes it unhashable.
  let edge_li = [
    JoinEdge {
      key_nullable: true,
      ..JoinEdge::new_typed(0, 1, 0.1, true, SqlType::Int4)
    },
    JoinEdge {
      collation_is_binary: false,
      ..JoinEdge::new_typed(0, 1, 0.1, true, SqlType::Text)
    },
  ];
  let plan = reorder(&rel_li, &edge_li).expect("plan");
  let hint = plan.runtime_filter.expect("hash join hint");
  assert!(hint.has_null, "any nullable key column must admit nulls");
  assert!(
    !hint.collation_is_binary,
    "any locale column must disable hashing"
  );
}

#[test]
fn greedy_hint_reflects_nullability_and_collation() {
  // Nine relations force the greedy expansion; every chained edge carries the
  // same real column facts.
  let rel_li: Vec<RelStat> = (0..9)
    .map(|index| RelStat::new(100.0 + index as f64, 10, false))
    .collect();
  let edge_li: Vec<JoinEdge> = (0..8)
    .map(|index| JoinEdge {
      left: index,
      right: index + 1,
      key_nullable: true,
      collation_is_binary: false,
      ..JoinEdge::new_typed(index, index + 1, 0.1, true, SqlType::Int8)
    })
    .collect();
  let plan = reorder(&rel_li, &edge_li).expect("greedy plan");
  assert_eq!(plan.leaf_cnt(), 9);
  let hint = plan.runtime_filter.expect("greedy hash join hint");
  assert!(hint.has_null);
  assert!(!hint.collation_is_binary);
}

#[test]
fn non_hash_joins_stay_hint_free() {
  // A non-equality predicate forces a nested-loop join without a hint.
  let rel_li = [
    RelStat::new(1_000.0, 100, false),
    RelStat::new(10.0, 10, false),
  ];
  let plan = reorder(
    &rel_li,
    &[JoinEdge::new_typed(0, 1, 0.2, false, SqlType::Int4)],
  )
  .expect("plan");
  assert_eq!(plan.kind, JoinKindPlan::NestedLoopJoin);
  assert!(plan.runtime_filter.is_none());

  // Both inputs ordered and a small output keep a merge join, which builds no
  // hash table and carries no hint.
  let ordered = [
    RelStat::new(100.0, 100, true),
    RelStat::new(100.0, 100, true),
  ];
  let merge_edge = JoinEdge::new_typed(0, 1, 0.001, true, SqlType::Int8);
  let plan = reorder(&ordered, &[merge_edge]).expect("merge plan");
  assert_eq!(plan.kind, JoinKindPlan::MergeJoin);
  assert!(plan.runtime_filter.is_none());
}

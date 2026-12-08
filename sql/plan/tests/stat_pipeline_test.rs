//! `SYS_STATS`-driven join ordering and point selectivity.

use anydb_base::{SqlType, TableId};
use anydb_plan::{
  NoStatsCatalog, StatsCatalog,
  opt::{
    ColumnStat, DEFAULT_NDV, DEFAULT_POINT_SELECTIVITY, DEFAULT_ROW_CNT, JoinEdge, JoinKindPlan,
    JoinPlan, JoinRel, OptimizerPipeline, RelStat, TableStat, reorder,
  },
};
use anydb_sql_dialect::PgDialect;

fn column(ndv: u64) -> ColumnStat {
  ColumnStat {
    kind: SqlType::Int8,
    numeric_prec: None,
    numeric_scale: None,
    ndv,
    null_frac: 0.0,
    histogram: None,
    sketch: None,
  }
}

fn table(row_cnt: u64, ndv: u64) -> TableStat {
  TableStat::new(row_cnt, vec![column(ndv)])
}

fn leaf_rel(plan: &JoinPlan) -> Option<usize> {
  plan.rel
}

#[test]
fn relation_estimate_comes_from_the_stat_catalog() {
  let mut stat_catalog = StatsCatalog::new();
  stat_catalog.insert(TableId::new(1), table(1_000_000, 1_000));
  stat_catalog.insert(TableId::new(2), table(10, 10));
  assert_eq!(stat_catalog.len(), 2);
  assert!(!stat_catalog.is_empty());

  let pipeline = OptimizerPipeline::<_, PgDialect>::new(&stat_catalog);
  let big = pipeline.rel_stat(JoinRel::new(TableId::new(1), 0));
  assert_eq!(big.row_cnt, 1_000_000.0);
  assert_eq!(big.ndv, 1_000);
  let small = pipeline.rel_stat(JoinRel::new(TableId::new(2), 0).with_ordered(true));
  assert_eq!(small.row_cnt, 10.0);
  assert!(small.ordered);
  assert_eq!(
    pipeline
      .table_stat(TableId::new(2))
      .map(|stat| stat.row_cnt),
    Some(10)
  );

  // A table without an ANALYZE row keeps the conservative defaults.
  let unknown = pipeline.rel_stat(JoinRel::new(TableId::new(9), 0));
  assert_eq!(unknown.row_cnt, DEFAULT_ROW_CNT);
  assert_eq!(unknown.ndv, DEFAULT_NDV);

  assert_eq!(
    stat_catalog
      .remove(TableId::new(2))
      .map(|stat| stat.row_cnt),
    Some(10)
  );
  assert_eq!(stat_catalog.len(), 1);
}

#[test]
fn join_order_is_derived_from_statistics() {
  let mut stat_catalog = StatsCatalog::new();
  stat_catalog.insert(TableId::new(1), table(1_000_000, 1_000));
  stat_catalog.insert(TableId::new(2), table(10, 10));
  let pipeline = OptimizerPipeline::<_, PgDialect>::new(&stat_catalog);
  let rel_li = [
    JoinRel::new(TableId::new(1), 0),
    JoinRel::new(TableId::new(2), 0),
  ];
  let edge_li = [JoinEdge::new_typed(0, 1, 0.001, true, SqlType::Int8)];
  let plan = pipeline.plan_join(&rel_li, &edge_li).expect("join plan");

  assert_eq!(plan.kind, JoinKindPlan::HashJoin);
  assert_eq!(plan.leaf_cnt(), 2);
  // 1e6 rows * 10 rows * 0.001 selectivity.
  assert!((plan.row_cnt - 10_000.0).abs() < f64::EPSILON);
  // The build side is the smaller input and seeds the runtime filter hint.
  let hint = plan.runtime_filter.expect("hash-join hint");
  assert_eq!(hint.build_row_cnt, 10);
}

#[test]
fn a_join_without_statistics_uses_the_default_cardinality() {
  let pipeline = OptimizerPipeline::<_, PgDialect>::new(&NoStatsCatalog);
  let rel_li = [
    JoinRel::new(TableId::new(1), 0),
    JoinRel::new(TableId::new(2), 0),
  ];
  let edge_li = [JoinEdge::new_typed(0, 1, 0.001, true, SqlType::Int8)];
  let plan = pipeline.plan_join(&rel_li, &edge_li).expect("join plan");
  assert!((plan.row_cnt - DEFAULT_ROW_CNT * DEFAULT_ROW_CNT * 0.001).abs() < 1.0);
  assert_eq!(plan.runtime_filter.expect("hint").build_row_cnt, 1_000);
}

#[test]
fn three_way_reordering_follows_the_smaller_intermediate() {
  let mut stat_catalog = StatsCatalog::new();
  let id_li = [TableId::new(1), TableId::new(2), TableId::new(3)];
  stat_catalog.insert(id_li[0], table(1_000_000, 1_000));
  stat_catalog.insert(id_li[1], table(10, 10));
  stat_catalog.insert(id_li[2], table(100, 100));
  let rel_li = [
    JoinRel::new(id_li[0], 0),
    JoinRel::new(id_li[1], 0),
    JoinRel::new(id_li[2], 0),
  ];
  let edge_li = [
    JoinEdge::new_typed(0, 1, 0.0001, true, SqlType::Int8),
    JoinEdge::new_typed(1, 2, 0.5, true, SqlType::Int8),
  ];

  let pipeline = OptimizerPipeline::<_, PgDialect>::new(&stat_catalog);
  let plan = pipeline.plan_join(&rel_li, &edge_li).expect("join plan");
  assert_eq!(plan.leaf_cnt(), 3);

  // Default statistics make `(0, 1)` the cheapest intermediate, so relation 2
  // joins last and becomes the right leaf of the root.
  let plain = OptimizerPipeline::<_, PgDialect>::new(&NoStatsCatalog)
    .plan_join(&rel_li, &edge_li)
    .expect("join plan");
  assert_eq!(plain.leaf_cnt(), 3);
  assert!(plain.left.as_deref().expect("left").rel.is_none());
  assert_eq!(leaf_rel(plain.right.as_deref().expect("right")), Some(2));

  // With `SYS_STATS`, `(1, 2)` becomes the cheaper intermediate. The smaller
  // `(1, 2)` side is the build input, so it stays on the left and relation 0 is
  // the probe leaf on the right.
  assert!(plan.left.as_deref().expect("left").rel.is_none());
  assert_eq!(leaf_rel(plan.right.as_deref().expect("right")), Some(0));
  assert_eq!(
    plan.runtime_filter.expect("root hint").build_row_cnt,
    10,
    "the runtime filter must use the build side cardinality"
  );
}

/// Collects the hash-join node that emitted a runtime filter.
fn hint_node(plan: &JoinPlan) -> Option<&JoinPlan> {
  if plan.runtime_filter.is_some() {
    return Some(plan);
  }
  plan
    .left
    .as_deref()
    .and_then(hint_node)
    .or_else(|| plan.right.as_deref().and_then(hint_node))
}

#[test]
fn the_dynamic_tree_puts_the_smaller_build_side_on_the_left() {
  let rel_li = [
    RelStat::new(1_000.0, 100, false),
    RelStat::new(10.0, 10, false),
  ];
  let edge_li = [
    // A leading non-equi edge must not force the key type back to `Int8`.
    JoinEdge::new_typed(0, 1, 0.5, false, SqlType::Text),
    JoinEdge::new_typed(0, 1, 0.001, true, SqlType::Int4),
  ];
  let plan = reorder(&rel_li, &edge_li).expect("join plan");
  let hint = plan.runtime_filter.expect("hash-join hint");
  assert_eq!(hint.sql_type, SqlType::Int4);
  assert_eq!(hint.build_row_cnt, 10);
  // The build side is the 10-row relation and occupies `left`.
  assert_eq!(plan.left.as_deref().and_then(|left| left.rel), Some(1));
  assert_eq!(plan.right.as_deref().and_then(|right| right.rel), Some(0));
}

#[test]
fn greedy_flips_the_build_side_and_counts_the_smaller_relation() {
  let stat_li: Vec<RelStat> = (0..9)
    .map(|index| {
      if index == 0 {
        RelStat::new(10.0, 10, false)
      } else {
        RelStat::new(1_000.0, 100, false)
      }
    })
    .collect();
  let edge_li = [
    JoinEdge::new_typed(0, 1, 0.5, false, SqlType::Text),
    JoinEdge::new_typed(0, 1, 0.001, true, SqlType::Int4),
  ];
  let plan = reorder(&stat_li, &edge_li).expect("greedy plan");
  let node = hint_node(&plan).expect("hash-join node");
  let hint = node.runtime_filter.as_ref().expect("hint");
  assert_eq!(hint.sql_type, SqlType::Int4);
  assert_eq!(hint.build_row_cnt, 10);
  assert_eq!(node.left.as_deref().and_then(|left| left.rel), Some(0));
  assert_eq!(node.right.as_deref().and_then(|right| right.rel), Some(1));
}

#[test]
fn point_selectivity_uses_column_statistics() {
  let mut stat_catalog = StatsCatalog::new();
  stat_catalog.insert(TableId::new(1), table(1_000_000, 1_000));
  let pipeline = OptimizerPipeline::<_, PgDialect>::new(&stat_catalog);
  let selectivity = pipeline.point_selectivity(TableId::new(1), 0, 42.0);
  assert!((selectivity - 0.001).abs() < 1e-9);
  assert!((pipeline.point_row_cnt(TableId::new(1), 0, 42.0) - 1_000.0).abs() < 1.0);

  let unknown = OptimizerPipeline::<_, PgDialect>::new(&NoStatsCatalog);
  assert_eq!(
    unknown.point_selectivity(TableId::new(1), 0, 42.0),
    DEFAULT_POINT_SELECTIVITY
  );
  assert_eq!(
    unknown.point_row_cnt(TableId::new(1), 0, 42.0),
    DEFAULT_ROW_CNT * DEFAULT_POINT_SELECTIVITY
  );
}

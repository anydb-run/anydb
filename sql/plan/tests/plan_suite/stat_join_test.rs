//! Statistics bounds and join enumeration regressions.

use core::{num::NonZeroUsize, ops::Bound::Included};

use anydb_plan::opt::{
  ColumnStat, JoinEdge, JoinKindPlan, JoinPlan, RelStat, ReorderAlgorithm, reorder,
};
use anydb_spi_type::SqlType;
use equi_depth::Histogram;

fn has_nested_loop(plan: &JoinPlan) -> bool {
  plan.kind == JoinKindPlan::NestedLoopJoin
    || plan.left.as_deref().is_some_and(has_nested_loop)
    || plan.right.as_deref().is_some_and(has_nested_loop)
}

#[test]
fn unbounded_histogram_ranges_stay_finite() {
  let sample_li = vec![1.0, 1.0, 2.0, 3.0, 4.0, 5.0, 5.0, 9.0];
  let histogram = Histogram::build(sample_li, NonZeroUsize::new(4).unwrap());
  let below = histogram.selectivity_range(None, Some(5.0));
  assert!(below.is_finite(), "unbounded lower edge must not yield NaN");
  assert!(below > 0.5 && below <= 1.0, "selectivity={below}");
  assert_eq!(histogram.selectivity_range(Some(100.0), Some(200.0)), 0.0);
  assert_eq!(histogram.selectivity_range(Some(-100.0), Some(0.0)), 0.0);
  // Bucket zero is a point mass at its upper bound, so an equality band at
  // that bound still contributes.
  assert!(histogram.selectivity_range(Some(1.0), Some(1.0)) > 0.0);
}

#[test]
fn count_min_sketch_folds_signed_zero() {
  let stat = ColumnStat::from_sample(SqlType::Float8, &[-0.0, -0.0, 1.0], 3, 2);
  let positive = stat.selectivity_eq(0.0);
  let negative = stat.selectivity_eq(-0.0);
  assert!(positive > 0.0);
  assert!(
    (positive - negative).abs() < 1e-12,
    "0.0 and -0.0 must share one CMS row"
  );
}

#[test]
fn mixed_conditions_keep_a_hash_join() {
  let rel_li = [
    RelStat::new(1_000.0, 100, false),
    RelStat::new(10.0, 10, false),
  ];
  let edge_li = [
    JoinEdge::new(0, 1, 0.01, true),
    JoinEdge::new(0, 1, 0.2, false),
  ];
  let plan = reorder(&rel_li, &edge_li).expect("join plan");
  assert_eq!(plan.kind, JoinKindPlan::HashJoin);
  assert_eq!(plan.leaf_cnt(), 2);
}

#[test]
fn disconnected_graphs_stay_on_the_dynamic_programming_path() {
  let rel_li = [
    RelStat::new(10.0, 10, false),
    RelStat::new(20.0, 20, false),
    RelStat::new(30.0, 30, false),
  ];
  let edge_li = [JoinEdge::new(0, 1, 0.01, true)];
  let plan = reorder(&rel_li, &edge_li).expect("join plan");
  assert_eq!(plan.algorithm, ReorderAlgorithm::DynamicProgramming);
  assert_eq!(plan.leaf_cnt(), 3);
  assert!(
    has_nested_loop(&plan),
    "the unconnected relation needs a cross-product node"
  );
}

#[test]
fn ordered_inputs_merge_only_when_the_output_stays_small() {
  // A selective equi-join over two ordered inputs keeps the merge pass cheap.
  let rel_li = [RelStat::new(10.0, 10, true), RelStat::new(20.0, 20, true)];
  let edge_li = [JoinEdge::new(0, 1, 0.01, true)];
  let plan = reorder(&rel_li, &edge_li).expect("merge plan");
  assert_eq!(plan.kind, JoinKindPlan::MergeJoin);

  // A non-selective join inflates the merge output past the hash probe cost.
  let rel_li = [
    RelStat::new(100.0, 100, true),
    RelStat::new(100.0, 100, true),
  ];
  let edge_li = [JoinEdge::new(0, 1, 1.0, true)];
  let plan = reorder(&rel_li, &edge_li).expect("hash plan");
  assert_eq!(plan.kind, JoinKindPlan::HashJoin);
}

#[test]
fn a_composite_join_edge_keeps_its_key_width() {
  let edge = JoinEdge::new_multi(0, 1, 0.001, SqlType::Int8, 3);
  assert!(edge.equi);
  assert_eq!(edge.key_col_cnt, 3);
  let default = JoinEdge::new(0, 1, 0.1, true);
  assert_eq!(default.key_col_cnt, 1);
}

#[test]
fn prefix_lookup_edge_drives_outer_orders_into_lineitem() {
  let rel_li = [
    RelStat::new(6_001_215.0, 1_500_000, false),
    RelStat::new(322_139.0, 150_000, false),
    RelStat::new(2_000.0, 10_000, false),
  ];
  let mut order_edge = JoinEdge::new(0, 1, 1.0 / 1_500_000.0, true);
  order_edge.pk_lookup_left = true;
  let supplier_edge = JoinEdge::new(0, 2, 1.0 / 10_000.0, true);
  let plan = reorder(&rel_li, &[order_edge, supplier_edge]).expect("join plan");
  let hash_plan = reorder(
    &rel_li,
    &[
      JoinEdge::new(0, 1, 1.0 / 1_500_000.0, true),
      JoinEdge::new(0, 2, 1.0 / 10_000.0, true),
    ],
  )
  .expect("hash join plan");
  assert_eq!(plan.leaf_cnt(), 3);
  assert!(
    plan.cost < hash_plan.cost,
    "prefix lookup must beat hash plan, lookup_cost={}, hash_cost={}",
    plan.cost,
    hash_plan.cost
  );
}

#[test]
fn closed_point_range_uses_point_selectivity_not_histogram_density() {
  let samples = [0.0, 0.05, 0.10, 0.15, 0.20, 0.25, 0.30, 0.35, 0.40, 0.50];
  let stat = ColumnStat::from_sample(SqlType::Float8, &samples, samples.len() as u64, 1);
  let point_range = stat.selectivity_range(Included(0.20), Included(0.20));
  let eq = stat.selectivity_eq(0.20);
  assert!(
    (point_range - 0.1).abs() < 1e-12,
    "point_range={point_range}"
  );
  assert!((point_range - eq).abs() < 1e-12);
}

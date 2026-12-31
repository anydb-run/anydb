//! r10p24 composite join selectivity and join-order regressions.

use std::{error, num::NonZeroU32};

use anydb_base::{ColId, DatabaseId, IndexId, OrgId, SchemaId, TableId};
use anydb_catalog::{ConstraintKind, ConstraintMeta, IndexMeta};
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_plan::{
  StatsCatalog, StatsCatalogSpi, TableSnapshot,
  ir::{ExprTy, JoinNode, PlanId, PlanIr, PlanNode, ScanNode, StmtKind},
  opt::{OptimizerPipeline, PlanCost},
  stats::TableSample,
};
use anydb_spi_type::SqlType;
use anydb_sql_ir::JoinKind;

use crate::support::{SharedTableSpec, shared_table};

type TestResult = Result<(), Box<dyn error::Error>>;
type CompositePlan = (PlanIr, StatsCatalog);

const BOOL_TY: ExprTy = ExprTy {
  sql_type: SqlType::Bool,
  nullable: true,
};
const INT_TY: ExprTy = ExprTy {
  sql_type: SqlType::Int8,
  nullable: false,
};

fn table_meta(
  table_id: u64,
  col_li: &[(&str, SqlType)],
  pk_li: Option<&[u32]>,
  unique_idx_li: Option<&[u32]>,
) -> Result<TableSnapshot, Box<dyn error::Error>> {
  let mut snap = shared_table(SharedTableSpec {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(table_id),
    name: "t",
    phys_table_id: 1000 + table_id as i64,
    col_li,
  });
  if let Some(pk) = pk_li {
    snap.meta.constraint_li.push(ConstraintMeta {
      name: "pk".into(),
      pg_oid: NonZeroU32::new(1).ok_or("nz")?,
      kind: ConstraintKind::PrimaryKey,
      conenforced: true,
      convalidated: true,
      conperiod: false,
      col_li: pk.iter().map(|&col_id| ColId::new(col_id)).collect(),
      expr_raw: None,
    });
  }
  if let Some(key) = unique_idx_li {
    let mut index = IndexMeta::new(
      IndexId::new(1),
      "uq",
      0,
      key.iter().map(|&col_id| ColId::new(col_id)).collect(),
    );
    index.unique = true;
    snap.meta.index_li.push(index);
  }
  Ok(snap)
}

use crate::stats;

fn add_stats(
  stats: &mut StatsCatalog,
  snap: &TableSnapshot,
  row_cnt: u64,
  col_ndv_li: &[(i64, u64)],
) -> TestResult {
  let cols: Vec<_> = col_ndv_li
    .iter()
    .map(|&(id, ndv)| (id, row_cnt, 0, ndv, &[][..]))
    .collect();
  let raw = stats::encode_table(snap.meta.phys_table_id, row_cnt, &cols)?;
  stats.insert_sample(
    snap.meta.table_id,
    Some(&snap.meta),
    TableSample::decode(&raw)?,
  )?;
  Ok(())
}

fn push_scan(
  plan: &mut PlanIr,
  table_id: u64,
  col_cnt: u32,
) -> Result<PlanId, Box<dyn error::Error>> {
  let start = u32::try_from(plan.col_ref_li.len())?;
  for idx in 1..=col_cnt {
    plan.push_col_ref(ColId::new(idx))?;
  }
  let end = u32::try_from(plan.col_ref_li.len())?;
  let id = plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(table_id),
    schema_sig: 1,
    col_li: start..end,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: Default::default(),
    order_li: Vec::new(),
  })))?;
  Ok(id)
}

fn cross(plan: &mut PlanIr, left: PlanId, right: PlanId) -> Result<PlanId, Box<dyn error::Error>> {
  Ok(plan.push_node(PlanNode::Join(JoinNode {
    kind: JoinKind::Cross,
    left,
    right,
    on: None,
  }))?)
}

fn eq_slots(
  plan: &mut PlanIr,
  left_slot: u32,
  right_slot: u32,
) -> Result<ExprId, Box<dyn error::Error>> {
  let left = plan.push_expr(ExprNode::Column(left_slot), INT_TY)?;
  let right = plan.push_expr(ExprNode::Column(right_slot), INT_TY)?;
  Ok(plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left,
      right,
    },
    BOOL_TY,
  )?)
}

fn lt_slots(
  plan: &mut PlanIr,
  left_slot: u32,
  right_slot: u32,
) -> Result<ExprId, Box<dyn error::Error>> {
  let left = plan.push_expr(ExprNode::Column(left_slot), INT_TY)?;
  let right = plan.push_expr(ExprNode::Column(right_slot), INT_TY)?;
  Ok(plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Lt,
      left,
      right,
    },
    BOOL_TY,
  )?)
}

fn eq_const(plan: &mut PlanIr, slot: u32, value: i64) -> Result<ExprId, Box<dyn error::Error>> {
  let left = plan.push_expr(ExprNode::Column(slot), INT_TY)?;
  let right = plan.push_expr(ExprNode::Int8(value), INT_TY)?;
  Ok(plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left,
      right,
    },
    BOOL_TY,
  )?)
}

fn and_all(plan: &mut PlanIr, expr_li: &[ExprId]) -> Result<ExprId, Box<dyn error::Error>> {
  let mut acc = expr_li[0];
  for &next in &expr_li[1..] {
    acc = plan.push_expr(ExprNode::And(acc, next), BOOL_TY)?;
  }
  Ok(acc)
}

fn root_filter(
  plan: &mut PlanIr,
  input: PlanId,
  expr_li: &[ExprId],
) -> Result<PlanId, Box<dyn error::Error>> {
  let pred = and_all(plan, expr_li)?;
  Ok(plan.push_node(PlanNode::Filter { input, pred })?)
}

fn estimate_root_rows(
  plan: &mut PlanIr,
  stats: &StatsCatalog,
) -> Result<f64, Box<dyn error::Error>> {
  let report = OptimizerPipeline::reorder_join(plan, stats);
  let cost_map =
    OptimizerPipeline::estimate_cost(&plan.as_ref(), plan.root, stats, Some(&report.join_kind_li));
  Ok(cost_map.get(&plan.root).ok_or("missing root cost")?.row_cnt)
}

fn rel_diff(actual: f64, expected: f64) -> f64 {
  let scale = expected.abs().max(1.0);
  (actual - expected).abs() / scale
}

fn composite_pair_plan(
  unique_idx: bool,
  swapped: bool,
  second_col: bool,
  extra_col: bool,
) -> Result<CompositePlan, Box<dyn error::Error>> {
  let mut line_stats = StatsCatalog::new();
  let line_meta = table_meta(
    1,
    &[
      ("l_partkey", SqlType::Int8),
      ("l_suppkey", SqlType::Int8),
      ("l_extra", SqlType::Int8),
    ],
    None,
    None,
  )?;
  let part_meta = table_meta(
    2,
    &[
      ("ps_partkey", SqlType::Int8),
      ("ps_suppkey", SqlType::Int8),
      ("ps_extra", SqlType::Int8),
    ],
    (!unique_idx).then_some(&[1, 2][..]),
    unique_idx.then_some(&[1, 2][..]),
  )?;
  add_stats(
    &mut line_stats,
    &line_meta,
    6_001_215,
    &[(1, 200_000), (2, 10_000), (3, 50)],
  )?;
  add_stats(
    &mut line_stats,
    &part_meta,
    800_000,
    &[(1, 200_000), (2, 10_000), (3, 50)],
  )?;

  let mut plan = PlanIr::new();
  plan.stmt_kind = StmtKind::Select;
  let line = push_scan(&mut plan, 1, 3)?;
  let part = push_scan(&mut plan, 2, 3)?;
  let (left, right, width) = if swapped {
    (part, line, 3)
  } else {
    (line, part, 3)
  };
  let join = cross(&mut plan, left, right)?;
  let mut pred_li = vec![eq_slots(&mut plan, 0, width)?];
  if second_col {
    pred_li.push(eq_slots(&mut plan, 1, width + 1)?);
  }
  if extra_col {
    pred_li.push(eq_slots(&mut plan, 2, width + 2)?);
  }
  plan.root = root_filter(&mut plan, join, &pred_li)?;
  Ok((plan, line_stats))
}

#[test]
fn composite_primary_key_join_uses_unique_side_rows() -> TestResult {
  for (unique_idx, swapped) in [(false, false), (false, true), (true, false)] {
    let (mut plan, stats) = composite_pair_plan(unique_idx, swapped, true, false)?;
    let rows = estimate_root_rows(&mut plan, &stats)?;
    assert!(
      rel_diff(rows, 6_001_215.0) <= 1e-6,
      "expected 6001215.0, got {rows}"
    );
  }
  Ok(())
}

#[test]
fn partial_and_missing_unique_keys_keep_independent_estimates() -> TestResult {
  let (mut partial, stats) = composite_pair_plan(false, false, false, true)?;
  let partial_rows = estimate_root_rows(&mut partial, &stats)?;
  assert!(
    rel_diff(partial_rows, 480_097.2) <= 1e-6,
    "expected 480097.2, got {partial_rows}"
  );

  let mut no_unique = StatsCatalog::new();
  let line_meta = table_meta(
    1,
    &[("l_partkey", SqlType::Int8), ("l_suppkey", SqlType::Int8)],
    None,
    None,
  )?;
  let part_meta = table_meta(
    2,
    &[("ps_partkey", SqlType::Int8), ("ps_suppkey", SqlType::Int8)],
    None,
    None,
  )?;
  add_stats(
    &mut no_unique,
    &line_meta,
    6_001_215,
    &[(1, 200_000), (2, 10_000)],
  )?;
  add_stats(
    &mut no_unique,
    &part_meta,
    800_000,
    &[(1, 200_000), (2, 10_000)],
  )?;
  let mut plan = PlanIr::new();
  plan.stmt_kind = StmtKind::Select;
  let line = push_scan(&mut plan, 1, 2)?;
  let part = push_scan(&mut plan, 2, 2)?;
  let join = cross(&mut plan, line, part)?;
  let pred_li = [eq_slots(&mut plan, 0, 2)?, eq_slots(&mut plan, 1, 3)?];
  plan.root = root_filter(&mut plan, join, &pred_li)?;
  // The combined 5e-10 selectivity clamps to the 1e-9 floor.
  let no_unique_rows = estimate_root_rows(&mut plan, &no_unique)?;
  assert!(
    rel_diff(no_unique_rows, 4_800.972) <= 1e-6,
    "expected 4800.972, got {no_unique_rows}"
  );
  assert!(no_unique.unique_key_li(TableId::new(2)).is_empty());
  Ok(())
}

#[test]
fn empty_stats_single_column_and_non_equi_paths_stay_unchanged() -> TestResult {
  // Empty statistics keep the default point selectivity product.
  let mut plan = PlanIr::new();
  plan.stmt_kind = StmtKind::Select;
  let a = push_scan(&mut plan, 1, 1)?;
  let b = push_scan(&mut plan, 2, 1)?;
  let join = cross(&mut plan, a, b)?;
  let pred = eq_slots(&mut plan, 0, 1)?;
  plan.root = root_filter(&mut plan, join, &[pred])?;
  let empty_rows = estimate_root_rows(&mut plan, &StatsCatalog::new())?;
  assert!(
    rel_diff(empty_rows, 100_000.0) <= 1e-6,
    "expected 100000.0, got {empty_rows}"
  );

  // A single-column unique key keeps the original max-NDV estimate.
  let mut single_stats = StatsCatalog::new();
  let a_meta = table_meta(1, &[("id", SqlType::Int8)], Some(&[1]), None)?;
  let b_meta = table_meta(2, &[("id", SqlType::Int8)], None, None)?;
  add_stats(&mut single_stats, &a_meta, 10_000, &[(1, 5_000)])?;
  add_stats(&mut single_stats, &b_meta, 20_000, &[(1, 20_000)])?;
  let mut single_plan = PlanIr::new();
  single_plan.stmt_kind = StmtKind::Select;
  let a = push_scan(&mut single_plan, 1, 1)?;
  let b = push_scan(&mut single_plan, 2, 1)?;
  let join = cross(&mut single_plan, a, b)?;
  let pred = eq_slots(&mut single_plan, 0, 1)?;
  single_plan.root = root_filter(&mut single_plan, join, &[pred])?;
  let single_rows = estimate_root_rows(&mut single_plan, &single_stats)?;
  assert!(
    rel_diff(single_rows, 10_000.0) <= 1e-6,
    "expected 10000.0, got {single_rows}"
  );

  // Non-equi predicates keep the default 0.33 selectivity.
  let mut non_equi_stats = StatsCatalog::new();
  let a_meta = table_meta(1, &[("x", SqlType::Int8)], None, None)?;
  let b_meta = table_meta(2, &[("y", SqlType::Int8)], None, None)?;
  add_stats(&mut non_equi_stats, &a_meta, 1_000, &[(1, 1_000)])?;
  add_stats(&mut non_equi_stats, &b_meta, 2_000, &[(1, 2_000)])?;
  let mut non_equi_plan = PlanIr::new();
  non_equi_plan.stmt_kind = StmtKind::Select;
  let a = push_scan(&mut non_equi_plan, 1, 1)?;
  let b = push_scan(&mut non_equi_plan, 2, 1)?;
  let join = cross(&mut non_equi_plan, a, b)?;
  let pred = lt_slots(&mut non_equi_plan, 0, 1)?;
  non_equi_plan.root = root_filter(&mut non_equi_plan, join, &[pred])?;
  let non_equi_rows = estimate_root_rows(&mut non_equi_plan, &non_equi_stats)?;
  assert!(
    rel_diff(non_equi_rows, 660_000.0) <= 1e-6,
    "expected 660000.0, got {non_equi_rows}"
  );
  Ok(())
}

#[test]
fn both_sides_unique_take_the_stricter_bound() -> TestResult {
  let mut stats = StatsCatalog::new();
  let a_meta = table_meta(
    1,
    &[("a1", SqlType::Int8), ("a2", SqlType::Int8)],
    Some(&[1, 2]),
    None,
  )?;
  let b_meta = table_meta(
    2,
    &[("b1", SqlType::Int8), ("b2", SqlType::Int8)],
    Some(&[1, 2]),
    None,
  )?;
  add_stats(&mut stats, &a_meta, 1_000, &[(1, 10), (2, 10)])?;
  add_stats(&mut stats, &b_meta, 5_000, &[(1, 20), (2, 20)])?;
  let mut plan = PlanIr::new();
  plan.stmt_kind = StmtKind::Select;
  let a = push_scan(&mut plan, 1, 2)?;
  let b = push_scan(&mut plan, 2, 2)?;
  let join = cross(&mut plan, a, b)?;
  let pred_li = [eq_slots(&mut plan, 0, 2)?, eq_slots(&mut plan, 1, 3)?];
  plan.root = root_filter(&mut plan, join, &pred_li)?;
  // Output is bounded by min(rows_left, rows_right) = 1,000.
  let rows = estimate_root_rows(&mut plan, &stats)?;
  assert!(
    rel_diff(rows, 1_000.0) <= 1e-6,
    "expected 1000.0, got {rows}"
  );
  Ok(())
}

fn max_build_rows(plan: &PlanIr, root: PlanId, cost_map: &ihash::HashMap<PlanId, PlanCost>) -> f64 {
  let mut max_build = 0.0_f64;
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    match plan.node(id) {
      Some(PlanNode::Join(join)) => {
        // Materialization stores the smaller build input on `right`.
        let build_rows = cost_map.get(&join.right).map_or(0.0, |cost| cost.row_cnt);
        max_build = max_build.max(build_rows);
        stack.push(join.left);
        stack.push(join.right);
      }
      Some(
        PlanNode::Filter { input, .. }
        | PlanNode::Project { input, .. }
        | PlanNode::Sort { input, .. }
        | PlanNode::Limit { input, .. }
        | PlanNode::Lateral { input, .. },
      ) => stack.push(*input),
      Some(PlanNode::Aggregate(agg)) => stack.push(agg.input),
      _ => {}
    }
  }
  max_build
}

fn has_leaf_pair(plan: &PlanIr, root: PlanId, left: u64, right: u64) -> bool {
  fn leaf_tables(plan: &PlanIr, id: PlanId, out: &mut Vec<u64>) {
    match plan.node(id) {
      Some(PlanNode::Scan(scan)) => out.push(scan.table_id.get()),
      Some(PlanNode::Join(join)) => {
        leaf_tables(plan, join.left, out);
        leaf_tables(plan, join.right, out);
      }
      Some(PlanNode::Filter { input, .. } | PlanNode::Project { input, .. }) => {
        leaf_tables(plan, *input, out);
      }
      _ => {}
    }
  }
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    if let Some(PlanNode::Join(join)) = plan.node(id) {
      let mut li = Vec::new();
      leaf_tables(plan, id, &mut li);
      if li.len() == 2 && li.contains(&left) && li.contains(&right) {
        return true;
      }
      stack.push(join.left);
      stack.push(join.right);
    } else if let Some(PlanNode::Filter { input, .. }) = plan.node(id) {
      stack.push(*input);
    }
  }
  false
}

#[test]
fn q9_composite_join_order_filters_dimension_before_large_build() -> TestResult {
  let mut stats = StatsCatalog::new();
  let line_meta = table_meta(
    1,
    &[
      ("l_partkey", SqlType::Int8),
      ("l_suppkey", SqlType::Int8),
      ("l_extendedprice", SqlType::Int8),
    ],
    None,
    None,
  )?;
  let partsupp_meta = table_meta(
    2,
    &[("ps_partkey", SqlType::Int8), ("ps_suppkey", SqlType::Int8)],
    Some(&[1, 2]),
    None,
  )?;
  let part_meta = table_meta(
    3,
    &[("p_partkey", SqlType::Int8), ("p_size", SqlType::Int8)],
    Some(&[1]),
    None,
  )?;
  let supplier_meta = table_meta(
    4,
    &[("s_suppkey", SqlType::Int8), ("s_nationkey", SqlType::Int8)],
    Some(&[1]),
    None,
  )?;
  let nation_meta = table_meta(
    5,
    &[
      ("n_nationkey", SqlType::Int8),
      ("n_regionkey", SqlType::Int8),
    ],
    Some(&[1]),
    None,
  )?;
  add_stats(
    &mut stats,
    &line_meta,
    6_001_215,
    &[(1, 200_000), (2, 10_000), (3, 1_000)],
  )?;
  add_stats(
    &mut stats,
    &partsupp_meta,
    800_000,
    &[(1, 200_000), (2, 10_000)],
  )?;
  add_stats(&mut stats, &part_meta, 200_000, &[(1, 200_000), (2, 50)])?;
  add_stats(&mut stats, &supplier_meta, 10_000, &[(1, 10_000), (2, 25)])?;
  add_stats(&mut stats, &nation_meta, 25, &[(1, 25), (2, 5)])?;

  let mut plan = PlanIr::new();
  plan.stmt_kind = StmtKind::Select;
  let line = push_scan(&mut plan, 1, 3)?;
  let partsupp = push_scan(&mut plan, 2, 2)?;
  let part = push_scan(&mut plan, 3, 2)?;
  let supplier = push_scan(&mut plan, 4, 2)?;
  let nation = push_scan(&mut plan, 5, 2)?;
  let tree = cross(&mut plan, line, partsupp)?;
  let tree = cross(&mut plan, tree, part)?;
  let tree = cross(&mut plan, tree, supplier)?;
  let tree = cross(&mut plan, tree, nation)?;
  let pred_li = [
    eq_slots(&mut plan, 0, 3)?,
    eq_slots(&mut plan, 1, 4)?,
    eq_slots(&mut plan, 0, 5)?,
    eq_slots(&mut plan, 1, 7)?,
    eq_slots(&mut plan, 8, 9)?,
    eq_const(&mut plan, 6, 15)?,
  ];
  plan.root = root_filter(&mut plan, tree, &pred_li)?;
  let report = OptimizerPipeline::reorder_join(&mut plan, &stats);
  let cost_map = OptimizerPipeline::estimate_cost(
    &plan.as_ref(),
    plan.root,
    &stats,
    Some(&report.join_kind_li),
  );
  let build_rows = max_build_rows(&plan, plan.root, &cost_map);
  assert!(
    build_rows < 400_000.0,
    "Q9 build side must not materialize unfiltered partsupp, got {build_rows}"
  );
  assert!(
    has_leaf_pair(&plan, plan.root, 2, 3),
    "filtered part must join partsupp before lineitem"
  );
  assert!(
    !has_leaf_pair(&plan, plan.root, 1, 2),
    "lineitem must not join unfiltered partsupp directly"
  );
  Ok(())
}

#[test]
fn q10_q5_q18_q21_plans_bound_build_rows() -> TestResult {
  let mut stats = StatsCatalog::new();
  let customer = table_meta(
    1,
    &[("c_custkey", SqlType::Int8), ("c_nationkey", SqlType::Int8)],
    Some(&[1]),
    None,
  )?;
  let orders = table_meta(
    2,
    &[
      ("o_orderkey", SqlType::Int8),
      ("o_custkey", SqlType::Int8),
      ("o_orderdate", SqlType::Int8),
    ],
    Some(&[1]),
    None,
  )?;
  let lineitem = table_meta(
    3,
    &[
      ("l_orderkey", SqlType::Int8),
      ("l_linenumber", SqlType::Int8),
      ("l_suppkey", SqlType::Int8),
      ("l_partkey", SqlType::Int8),
    ],
    Some(&[1, 2]),
    None,
  )?;
  let supplier = table_meta(
    4,
    &[("s_suppkey", SqlType::Int8), ("s_nationkey", SqlType::Int8)],
    Some(&[1]),
    None,
  )?;
  let nation = table_meta(
    5,
    &[
      ("n_nationkey", SqlType::Int8),
      ("n_regionkey", SqlType::Int8),
    ],
    Some(&[1]),
    None,
  )?;
  let region = table_meta(
    6,
    &[("r_regionkey", SqlType::Int8), ("r_name", SqlType::Int8)],
    Some(&[1]),
    None,
  )?;
  add_stats(&mut stats, &customer, 150_000, &[(1, 150_000), (2, 25)])?;
  add_stats(
    &mut stats,
    &orders,
    1_500_000,
    &[(1, 1_500_000), (2, 150_000), (3, 2_406)],
  )?;
  add_stats(
    &mut stats,
    &lineitem,
    6_001_215,
    &[(1, 1_500_000), (2, 7), (3, 10_000), (4, 200_000)],
  )?;
  add_stats(&mut stats, &supplier, 10_000, &[(1, 10_000), (2, 25)])?;
  add_stats(&mut stats, &nation, 25, &[(1, 25), (2, 5)])?;
  add_stats(&mut stats, &region, 5, &[(1, 5), (2, 5)])?;

  // Q10-like: filtered customer -> orders -> lineitem.
  let mut q10 = PlanIr::new();
  q10.stmt_kind = StmtKind::Select;
  let c = push_scan(&mut q10, 1, 2)?;
  let o = push_scan(&mut q10, 2, 3)?;
  let l = push_scan(&mut q10, 3, 4)?;
  let tree = cross(&mut q10, c, o)?;
  let tree = cross(&mut q10, tree, l)?;
  let pred_li = [
    eq_slots(&mut q10, 0, 2)?,
    eq_slots(&mut q10, 2, 5)?,
    eq_const(&mut q10, 6, 7)?,
  ];
  q10.root = root_filter(&mut q10, tree, &pred_li)?;
  let report = OptimizerPipeline::reorder_join(&mut q10, &stats);
  let cost =
    OptimizerPipeline::estimate_cost(&q10.as_ref(), q10.root, &stats, Some(&report.join_kind_li));
  assert!(max_build_rows(&q10, q10.root, &cost) < 600_000.0);

  // Q5-like: region/nation filter drives customer/supplier/orders/lineitem.
  let mut q5 = PlanIr::new();
  q5.stmt_kind = StmtKind::Select;
  let c = push_scan(&mut q5, 1, 2)?;
  let o = push_scan(&mut q5, 2, 3)?;
  let l = push_scan(&mut q5, 3, 4)?;
  let s = push_scan(&mut q5, 4, 2)?;
  let n = push_scan(&mut q5, 5, 2)?;
  let r = push_scan(&mut q5, 6, 2)?;
  let tree = cross(&mut q5, c, o)?;
  let tree = cross(&mut q5, tree, l)?;
  let tree = cross(&mut q5, tree, s)?;
  let tree = cross(&mut q5, tree, n)?;
  let tree = cross(&mut q5, tree, r)?;
  let pred_li = [
    eq_slots(&mut q5, 0, 2)?,
    eq_slots(&mut q5, 2, 5)?,
    eq_slots(&mut q5, 2, 8)?,
    eq_slots(&mut q5, 8, 10)?,
    eq_slots(&mut q5, 1, 10)?,
    eq_slots(&mut q5, 10, 12)?,
    eq_const(&mut q5, 13, 1)?,
  ];
  q5.root = root_filter(&mut q5, tree, &pred_li)?;
  let report = OptimizerPipeline::reorder_join(&mut q5, &stats);
  let cost =
    OptimizerPipeline::estimate_cost(&q5.as_ref(), q5.root, &stats, Some(&report.join_kind_li));
  assert!(max_build_rows(&q5, q5.root, &cost) < 600_000.0);

  // Q18-like: customer/orders join with the composite-key lineitem side.
  let mut q18 = PlanIr::new();
  q18.stmt_kind = StmtKind::Select;
  let c = push_scan(&mut q18, 1, 2)?;
  let o = push_scan(&mut q18, 2, 3)?;
  let l = push_scan(&mut q18, 3, 4)?;
  let tree = cross(&mut q18, c, o)?;
  let tree = cross(&mut q18, tree, l)?;
  let pred_li = [
    eq_slots(&mut q18, 2, 5)?,
    eq_slots(&mut q18, 5, 7)?,
    eq_slots(&mut q18, 0, 2)?,
  ];
  q18.root = root_filter(&mut q18, tree, &pred_li)?;
  let report = OptimizerPipeline::reorder_join(&mut q18, &stats);
  let cost =
    OptimizerPipeline::estimate_cost(&q18.as_ref(), q18.root, &stats, Some(&report.join_kind_li));
  assert!(max_build_rows(&q18, q18.root, &cost) < 600_000.0);

  // Q21-like: nation-filtered supplier joins lineitem/orders.
  let mut q21 = PlanIr::new();
  q21.stmt_kind = StmtKind::Select;
  let o = push_scan(&mut q21, 2, 3)?;
  let l = push_scan(&mut q21, 3, 4)?;
  let s = push_scan(&mut q21, 4, 2)?;
  let n = push_scan(&mut q21, 5, 2)?;
  let tree = cross(&mut q21, o, l)?;
  let tree = cross(&mut q21, tree, s)?;
  let tree = cross(&mut q21, tree, n)?;
  let pred_li = [
    eq_slots(&mut q21, 0, 3)?,
    eq_slots(&mut q21, 6, 7)?,
    eq_slots(&mut q21, 7, 9)?,
    eq_const(&mut q21, 10, 4)?,
  ];
  q21.root = root_filter(&mut q21, tree, &pred_li)?;
  let report = OptimizerPipeline::reorder_join(&mut q21, &stats);
  let cost =
    OptimizerPipeline::estimate_cost(&q21.as_ref(), q21.root, &stats, Some(&report.join_kind_li));
  assert!(max_build_rows(&q21, q21.root, &cost) < 600_000.0);
  Ok(())
}

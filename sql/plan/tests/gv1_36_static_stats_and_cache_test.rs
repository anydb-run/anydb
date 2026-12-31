//! Regressions for GV1_36 static stats dispatch, zero-alloc selectivity, and hio-free plan cache.

use core::error::Error;
use std::rc::Rc;

use anydb_base::{ColId, DatabaseId, OrgId, RoleId, TableId, TierPolicy};
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_plan::{
  BoundValue, ExprTy, JoinNode, PlanId, PlanIr, PlanNode, ScanNode, Slot, StmtKind,
  catalog::{NoStatsCatalog, StatsCatalog, StatsCatalogSpi},
  opt::{ColumnStat, OptimizerPipeline, TableStat},
  plan_cache::{PlanCache, PlanKey, PlanScope},
};
use anydb_spi_type::{EngineId, SqlType};
use anydb_sql_ir::JoinKind;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const fn ty(sql_type: SqlType, nullable: bool) -> ExprTy {
  ExprTy { sql_type, nullable }
}

fn push_scan(plan: &mut PlanIr, table_id: u64, col_li: &[u32]) -> TestResult<PlanId> {
  let start = u32::try_from(plan.col_ref_li.len())?;
  for &cid in col_li {
    plan.col_ref_li.push(ColId::new(cid));
  }
  let end = u32::try_from(plan.col_ref_li.len())?;
  Ok(plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(table_id),
    schema_sig: 1,
    col_li: start..end,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))?)
}

fn i64_lit(plan: &mut PlanIr, val: i64) -> TestResult<ExprId> {
  let slot = plan.push_slot(Slot::Literal(BoundValue::Numeric(val.to_string())))?;
  Ok(plan.push_expr(ExprNode::Param(slot), ty(SqlType::Int8, false))?)
}

fn col_expr(plan: &mut PlanIr, slot: u32) -> TestResult<ExprId> {
  Ok(plan.push_expr(ExprNode::Column(slot), ty(SqlType::Int8, false))?)
}

fn cmp_expr(plan: &mut PlanIr, op: BinaryOp, left: ExprId, right: ExprId) -> TestResult<ExprId> {
  Ok(plan.push_expr(
    ExprNode::Binary { op, left, right },
    ty(SqlType::Bool, false),
  )?)
}

fn and_expr(plan: &mut PlanIr, left: ExprId, right: ExprId) -> TestResult<ExprId> {
  Ok(plan.push_expr(ExprNode::And(left, right), ty(SqlType::Bool, false))?)
}

fn plain_col(ndv: u64) -> ColumnStat {
  ColumnStat {
    kind: SqlType::Int8,
    numeric_prec: None,
    numeric_scale: None,
    ndv,
    null_frac: 0.0,
    histogram: None,
    byte_histogram: None,
    top_n: None,
    correlation: 0.0,
    sketch: None,
  }
}

#[test]
fn gv1_36_is_exact_key_ty_classifies_exact_and_ambiguous_types() {
  for exact in [
    SqlType::Bool,
    SqlType::Int1,
    SqlType::Uint1,
    SqlType::Int2,
    SqlType::Uint2,
    SqlType::Int4,
    SqlType::Uint4,
    SqlType::Int8,
    SqlType::Uint8,
    SqlType::Int128,
    SqlType::Uint128,
    SqlType::Date,
    SqlType::Time,
    SqlType::Timestamp,
    SqlType::Oid,
    SqlType::Uuid,
    SqlType::Bytea,
    SqlType::Numeric,
  ] {
    assert!(
      OptimizerPipeline::is_exact_key_ty(exact),
      "{exact:?} must be exact"
    );
  }
  for non_exact in [
    SqlType::Float4,
    SqlType::Float8,
    SqlType::Text,
    SqlType::Varchar,
    SqlType::Jsonb,
    SqlType::Unknown,
  ] {
    assert!(
      !OptimizerPipeline::is_exact_key_ty(non_exact),
      "{non_exact:?} must not be treated as exact"
    );
  }
}

#[test]
fn gv1_36_estimate_cost_static_dispatch_matches_dyn_and_handles_composite_join_and_range()
-> TestResult {
  let mut plan = PlanIr::new();
  plan.stmt_kind = StmtKind::Select;
  let left = push_scan(&mut plan, 1, &[1, 2])?;
  let right = push_scan(&mut plan, 2, &[1, 2])?;

  // Single-column closed range filter on left scan (`c0 >= 10 AND c0 <= 5`).
  // Contradictory range must fold cleanly to floor selectivity -> 1.0 row.
  let c0 = col_expr(&mut plan, 0)?;
  let ten = i64_lit(&mut plan, 10)?;
  let five = i64_lit(&mut plan, 5)?;
  let ge10 = cmp_expr(&mut plan, BinaryOp::Ge, c0, ten)?;
  let le5 = cmp_expr(&mut plan, BinaryOp::Le, c0, five)?;
  let empty_range = and_expr(&mut plan, ge10, le5)?;
  let filter = plan.push_node(PlanNode::Filter {
    input: left,
    pred: empty_range,
  })?;

  let l0 = col_expr(&mut plan, 0)?;
  let l1 = col_expr(&mut plan, 1)?;
  let r0 = col_expr(&mut plan, 2)?;
  let r1 = col_expr(&mut plan, 3)?;
  let eq0 = cmp_expr(&mut plan, BinaryOp::Eq, l0, r0)?;
  let eq1 = cmp_expr(&mut plan, BinaryOp::Eq, l1, r1)?;
  let join_on = and_expr(&mut plan, eq0, eq1)?;
  let join = plan.push_node(PlanNode::Join(JoinNode {
    kind: JoinKind::Inner,
    left,
    right,
    on: Some(join_on),
  }))?;
  plan.root = join;

  let mut stats = StatsCatalog::new();
  stats.insert_with_col_li(
    TableId::new(1),
    &[ColId::new(1), ColId::new(2)],
    TableStat::new(1_000, vec![plain_col(100), plain_col(50)]),
  );
  stats.insert_with_col_li(
    TableId::new(2),
    &[ColId::new(1), ColId::new(2)],
    TableStat::new(2_000, vec![plain_col(200), plain_col(100)]),
  );

  let plan_ref = plan.as_ref();
  let concrete_costs = OptimizerPipeline::estimate_cost(&plan_ref, join, &stats, None);
  let dyn_stats: &dyn StatsCatalogSpi = &stats;
  let dyn_costs = OptimizerPipeline::estimate_cost(&plan_ref, join, dyn_stats, None);
  assert_eq!(concrete_costs.len(), dyn_costs.len());
  for (id, concrete) in &concrete_costs {
    let dynamic = dyn_costs.get(id).ok_or("missing node in dyn cost map")?;
    assert!((concrete.row_cnt - dynamic.row_cnt).abs() <= f64::EPSILON);
    assert!((concrete.total_cost - dynamic.total_cost).abs() <= f64::EPSILON);
  }
  let filter_est = concrete_costs
    .get(&filter)
    .ok_or("missing filter node cost")?;
  assert!((filter_est.row_cnt - 1.0).abs() <= f64::EPSILON);

  let no_stats = NoStatsCatalog;
  let no_stats_dyn: &dyn StatsCatalogSpi = &no_stats;
  let no_a = OptimizerPipeline::estimate_cost(&plan_ref, join, &no_stats, None);
  let no_b = OptimizerPipeline::estimate_cost(&plan_ref, join, no_stats_dyn, None);
  let join_a = no_a.get(&join).ok_or("missing join cost")?;
  let join_b = no_b.get(&join).ok_or("missing dyn join cost")?;
  assert!((join_a.row_cnt - join_b.row_cnt).abs() <= f64::EPSILON);
  Ok(())
}

#[test]
fn gv1_36_reorder_join_matches_between_concrete_and_dyn_stats() -> TestResult {
  let build_plan = || -> TestResult<PlanIr> {
    let mut plan = PlanIr::new();
    plan.stmt_kind = StmtKind::Select;
    let left = push_scan(&mut plan, 1, &[1])?;
    let right = push_scan(&mut plan, 2, &[1])?;
    let l0 = col_expr(&mut plan, 0)?;
    let r0 = col_expr(&mut plan, 1)?;
    let on = cmp_expr(&mut plan, BinaryOp::Eq, l0, r0)?;
    let join = plan.push_node(PlanNode::Join(JoinNode {
      kind: JoinKind::Inner,
      left,
      right,
      on: Some(on),
    }))?;
    plan.root = join;
    Ok(plan)
  };

  let mut stats = StatsCatalog::new();
  stats.insert_with_col_li(
    TableId::new(1),
    &[ColId::new(1)],
    TableStat::new(1_000, vec![plain_col(100)]),
  );
  stats.insert_with_col_li(
    TableId::new(2),
    &[ColId::new(1)],
    TableStat::new(2_000, vec![plain_col(200)]),
  );

  let mut concrete_plan = build_plan()?;
  let concrete = OptimizerPipeline::reorder_join(&mut concrete_plan, &stats);
  let mut dyn_plan = build_plan()?;
  let dyn_stats: &dyn StatsCatalogSpi = &stats;
  let dynamic = OptimizerPipeline::reorder_join(&mut dyn_plan, dyn_stats);

  assert_eq!(concrete.changed, dynamic.changed);
  assert_eq!(concrete.join_kind_li, dynamic.join_kind_li);
  assert_eq!(concrete.index_join_li, dynamic.index_join_li);
  assert_eq!(concrete.semi_build_left_li, dynamic.semi_build_left_li);
  assert_eq!(
    concrete.runtime_filter_li.len(),
    dynamic.runtime_filter_li.len()
  );
  assert!(
    concrete
      .runtime_filter_li
      .keys()
      .all(|id| dynamic.runtime_filter_li.contains_key(id))
  );
  assert_eq!(concrete_plan.node_li.len(), dyn_plan.node_li.len());
  Ok(())
}

#[test]
fn gv1_36_plan_cache_works_without_hio_facade() -> TestResult {
  let mut cache: PlanCache<Vec<u8>> = PlanCache::new(4)?;
  let scope = PlanScope::new(
    EngineId::PG,
    1,
    OrgId::new(1),
    DatabaseId::new(1),
    RoleId::new(1),
    false,
  );
  for i in 0..6_u8 {
    let key = PlanKey::new(scope.clone(), Vec::new(), &format!("SELECT {i}"));
    cache.insert(key, Rc::new(vec![i]));
  }
  assert_eq!(cache.capacity(), 4);
  assert_eq!(cache.len(), 4);
  cache.reclaim();
  assert!(cache.len() <= 2);
  Ok(())
}

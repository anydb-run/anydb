//! r25p5b: outer-join build-side selection swaps the smaller side onto the
//! hash build (right) input, flips `Left`/`Right`, and remaps upper slots.

use core::error::Error;

use anydb_base::{ColId, TableId, TierPolicy};
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_plan::{
  AggFunc, AggItem, AggregateNode, ExprTy, JoinNode, NoStatsCatalog, PlanId, PlanIr, PlanNode,
  ScanNode, StmtKind,
  catalog::StatsCatalog,
  opt::{ColumnStat, OptimizerPipeline, TableStat},
};
use anydb_spi_type::SqlType;
use anydb_sql_ir::JoinKind;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const BOOL_TY: ExprTy = ExprTy {
  sql_type: SqlType::Bool,
  nullable: true,
};
const INT8_TY: ExprTy = ExprTy {
  sql_type: SqlType::Int8,
  nullable: false,
};

fn plain_col(kind: SqlType, ndv: u64) -> ColumnStat {
  ColumnStat {
    kind,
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

fn push_scan(plan: &mut PlanIr, table_id: u64, col_cnt: u32) -> TestResult<PlanId> {
  let start = u32::try_from(plan.col_ref_li.len())?;
  for idx in 1..=col_cnt {
    plan.push_col_ref(ColId::new(idx))?;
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

fn eq_cols(plan: &mut PlanIr, left: u32, right: u32) -> TestResult<ExprId> {
  let l = plan.push_expr(ExprNode::Column(left), INT8_TY)?;
  let r = plan.push_expr(ExprNode::Column(right), INT8_TY)?;
  Ok(plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: l,
      right: r,
    },
    BOOL_TY,
  )?)
}

fn push_agg(
  plan: &mut PlanIr,
  input: PlanId,
  group_slots: &[u32],
  agg_specs: &[(AggFunc, Option<ExprId>)],
) -> TestResult<PlanId> {
  let gs = plan.mark_expr_ref();
  for &slot in group_slots {
    let col = plan.push_expr(ExprNode::Column(slot), INT8_TY)?;
    plan.push_expr_ref(col)?;
  }
  let group_li = plan.range_tail(gs)?;
  let am = plan.mark_agg_ref();
  for &(func, arg) in agg_specs {
    let idx = plan.push_agg_item(AggItem {
      func,
      arg,
      delim: None,
      distinct: false,
      filter: None,
      order_li: 0..0,
      within_group_dir: None,
    })?;
    plan.push_agg_ref(idx)?;
  }
  let agg_li = plan.agg_range_tail(am)?;
  Ok(plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input,
    group_li,
    agg_li,
    having: None,
    grouping_set_li: Vec::new(),
  })))?)
}

/// Builds `LEFT JOIN(small_outer, Aggregate(inner_fact))` with a parent
/// `Project` selecting one column from each side, matching the decorrelated
/// Q17 join shape where the outer input is much smaller than the inner aggregate.
fn build_q17_outer_agg_plan() -> TestResult<(PlanIr, PlanId)> {
  let mut plan = PlanIr::new();
  plan.stmt_kind = StmtKind::Select;
  let outer = push_scan(&mut plan, 41, 2)?;
  let inner_fact = push_scan(&mut plan, 40, 2)?;
  let inner_val = plan.push_expr(ExprNode::Column(1), INT8_TY)?;
  let inner_agg = push_agg(
    &mut plan,
    inner_fact,
    &[0],
    &[(AggFunc::Avg, Some(inner_val))],
  )?;
  let lj_on = eq_cols(&mut plan, 0, 2)?;
  let lj = plan.push_node(PlanNode::Join(JoinNode {
    kind: JoinKind::Left,
    left: outer,
    right: inner_agg,
    on: Some(lj_on),
  }))?;
  let proj_outer = plan.push_expr(ExprNode::Column(0), INT8_TY)?;
  let proj_agg = plan.push_expr(ExprNode::Column(3), INT8_TY)?;
  let i0 = plan.push_project_item(anydb_plan::ProjectItem {
    expr: proj_outer,
    name_id: 0,
  })?;
  let i1 = plan.push_project_item(anydb_plan::ProjectItem {
    expr: proj_agg,
    name_id: 0,
  })?;
  let root = plan.push_node(PlanNode::Project {
    input: lj,
    item_li: i0..i1 + 1,
  })?;
  plan.root = root;
  Ok((plan, lj))
}

fn q17_stats() -> StatsCatalog {
  let mut stats = StatsCatalog::new();
  stats.insert_with_col_li(
    TableId::new(40),
    &[ColId::new(1), ColId::new(2)],
    TableStat::new(
      6_001_215,
      vec![
        plain_col(SqlType::Int8, 200_000),
        plain_col(SqlType::Int8, 50),
      ],
    ),
  );
  stats.insert_with_col_li(
    TableId::new(41),
    &[ColId::new(1), ColId::new(2)],
    TableStat::new(
      1_000,
      vec![
        plain_col(SqlType::Int8, 1_000),
        plain_col(SqlType::Int8, 50),
      ],
    ),
  );
  stats
}

#[test]
fn outer_left_join_swaps_small_side_to_build_and_remaps_slots() -> TestResult {
  let (mut plan, join_id) = build_q17_outer_agg_plan()?;
  let stats = q17_stats();

  let _ = OptimizerPipeline::reorder_join(&mut plan, &stats);

  let root_id = plan.root;
  let Some(PlanNode::Project { input, item_li }) = plan.node(root_id) else {
    return Err("expected root Project".into());
  };
  assert_eq!(
    *input, join_id,
    "root Project must keep reading the outer join"
  );
  let Some(PlanNode::Join(join)) = plan.node(join_id) else {
    return Err("expected outer join node".into());
  };
  assert_eq!(join.kind, JoinKind::Right, "LEFT JOIN must flip to RIGHT");
  assert!(
    matches!(plan.node(join.left), Some(PlanNode::Aggregate(_))),
    "aggregate inner side must become the probe"
  );
  assert!(
    matches!(plan.node(join.right), Some(PlanNode::Scan(scan)) if scan.table_id.get() == 41),
    "small outer table must become the build side"
  );

  // Old `outer.c0` (slot 0) moved to right offset 2; old aggregate group key
  // (slot 2) moved to the new left group column 0.
  let on = join.on.ok_or("join predicate must survive the swap")?;
  let pref = plan.as_ref();
  let Some(ExprNode::Binary {
    op: BinaryOp::Eq,
    left,
    right,
  }) = pref.expr.node(on)
  else {
    return Err("expected equi-join predicate".into());
  };
  assert!(matches!(pref.expr.node(*left), Some(ExprNode::Column(2))));
  assert!(matches!(pref.expr.node(*right), Some(ExprNode::Column(0))));

  // Parent projection referenced original slot 0 (outer key) and slot 3
  // (aggregate value); after the swap they are new slots 2 and 1.
  let item_start = usize::try_from(item_li.start)?;
  let item_li = plan
    .project_item_li
    .get(item_start..item_start + 2)
    .ok_or("project item range out of bounds")?;
  let pref = plan.as_ref();
  assert!(
    matches!(pref.expr.node(item_li[0].expr), Some(ExprNode::Column(2))),
    "outer key must remap to the new right-side slot"
  );
  assert!(
    matches!(pref.expr.node(item_li[1].expr), Some(ExprNode::Column(1))),
    "aggregate value must remap to the new left-side slot"
  );
  Ok(())
}

#[test]
fn outer_left_join_stays_without_table_statistics() -> TestResult {
  let (mut plan, join_id) = build_q17_outer_agg_plan()?;
  let _ = OptimizerPipeline::reorder_join(&mut plan, &NoStatsCatalog);
  let Some(PlanNode::Join(join)) = plan.node(join_id) else {
    return Err("expected outer join node".into());
  };
  assert_eq!(join.kind, JoinKind::Left);
  assert!(matches!(plan.node(join.left), Some(PlanNode::Scan(_))));
  assert!(matches!(
    plan.node(join.right),
    Some(PlanNode::Aggregate(_))
  ));
  Ok(())
}

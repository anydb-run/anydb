//! Tests for r25p1 cost-gated index-lookup join selection on `Left`, `Semi`,
//! and `AntiSemi` joins over plain `Scan` and pure `Filter(Scan)` inputs.

use std::error;

use anydb_base::{ColId, ScopeId, SqlType, TableId, TierPolicy};
use anydb_expr::{BinaryOp, ExprId, ExprNode, FuncId};
use anydb_plan::{
  StatsCatalog,
  ir::{ExprTy, JoinNode, OuterRef, PlanId, PlanIr, PlanNode, ScanNode, Slot, StmtKind},
  opt::{
    ColumnStat, TableStat,
    join::{JoinKindPlan, index_lookup_join_cost},
    reorder::reorder_join,
  },
};
use anydb_sql_ir::JoinKind;

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;

const BOOL_TY: ExprTy = ExprTy {
  sql_type: SqlType::Bool,
  nullable: true,
};

const I8_TY: ExprTy = ExprTy {
  sql_type: SqlType::Int8,
  nullable: true,
};

fn push_scan(plan: &mut PlanIr, table_id: u64, col_cnt: u32) -> TestResult<PlanId> {
  let start = u32::try_from(plan.col_ref_li.len())?;
  for idx in 1..=col_cnt {
    plan.push_col_ref(ColId::new(idx))?;
  }
  let end = u32::try_from(plan.col_ref_li.len())?;
  Ok(plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(table_id),
    schema_sig: 1,
    scope_id: Some(ScopeId::new(1)),
    col_li: start..end,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))?)
}

fn eq_cols(plan: &mut PlanIr, left_slot: u32, right_slot: u32) -> TestResult<ExprId> {
  let lhs = plan.push_expr(ExprNode::Column(left_slot), I8_TY)?;
  let rhs = plan.push_expr(ExprNode::Column(right_slot), I8_TY)?;
  Ok(plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: lhs,
      right: rhs,
    },
    BOOL_TY,
  )?)
}

fn col_gt_const(plan: &mut PlanIr, slot: u32, val: i64) -> TestResult<ExprId> {
  let lhs = plan.push_expr(ExprNode::Column(slot), I8_TY)?;
  let rhs = plan.push_expr(ExprNode::Int8(val), I8_TY)?;
  Ok(plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Gt,
      left: lhs,
      right: rhs,
    },
    BOOL_TY,
  )?)
}

fn stats_with_rows(left_rows: u64, right_rows: u64, right_filter_ndv: Option<u64>) -> StatsCatalog {
  let mut stats = StatsCatalog::new();
  stats.insert(TableId::new(1), TableStat::new(left_rows, Vec::new()));
  if let Some(ndv) = right_filter_ndv {
    let mut pk_stat = ColumnStat::from_sample(SqlType::Int8, &[1.0, 2.0, 3.0], right_rows, 4);
    pk_stat.ndv = right_rows.max(1);
    let mut filt_stat = ColumnStat::from_sample(SqlType::Int8, &[1.0, 2.0, 3.0], right_rows, 4);
    filt_stat.ndv = ndv;
    stats.insert_with_col_li(
      TableId::new(2),
      &[ColId::new(1), ColId::new(2)],
      TableStat::new(right_rows, vec![pk_stat, filt_stat]),
    );
  } else {
    stats.insert(TableId::new(2), TableStat::new(right_rows, Vec::new()));
  }
  stats
}

fn build_join_plan(
  kind: JoinKind,
  wrap_filter_cnt: usize,
  extra_inner_on: bool,
) -> TestResult<(PlanIr, PlanId)> {
  let mut plan = PlanIr::new();
  plan.stmt_kind = StmtKind::Select;
  let left = push_scan(&mut plan, 1, 2)?;
  let mut right = push_scan(&mut plan, 2, 2)?;
  for _ in 0..wrap_filter_cnt {
    let pred = col_gt_const(&mut plan, 1, 5)?;
    right = plan.push_node(PlanNode::Filter { input: right, pred })?;
  }
  let eq = eq_cols(&mut plan, 0, 2)?;
  let on = if extra_inner_on {
    let inner_pred = col_gt_const(&mut plan, 3, 10)?;
    plan.push_expr(ExprNode::And(eq, inner_pred), BOOL_TY)?
  } else {
    eq
  };
  let join_id = plan.push_node(PlanNode::Join(JoinNode {
    kind,
    left,
    right,
    on: Some(on),
  }))?;
  plan.root = join_id;
  Ok((plan, join_id))
}

#[test]
fn semi_and_anti_semi_select_index_join_for_small_outer() -> TestResult {
  let stats = stats_with_rows(100, 100_000, None);
  for kind in [JoinKind::Left, JoinKind::Semi, JoinKind::AntiSemi] {
    for wrap_filter_cnt in [0usize, 1, 2] {
      let (mut plan, join_id) = build_join_plan(kind, wrap_filter_cnt, false)?;
      let report = reorder_join(&mut plan, &stats);
      assert_eq!(
        report.join_kind_li.get(&join_id).copied(),
        Some(JoinKindPlan::HashJoin)
      );
      assert!(
        report.index_join_li.contains(&join_id),
        "expected {kind:?} with {wrap_filter_cnt} filter(s) to select index join"
      );
    }
  }
  Ok(())
}

#[test]
fn selective_inner_filter_uses_base_scan_rows_for_cost() -> TestResult {
  // Base inner table has 1,000,000 rows, outer has 50,000 rows.
  // A selective filter shrinks estimated inner output well below outer_rows,
  // but HashJoin must still scan all 1,000,000 base rows.
  let left_rows = 50_000.0_f64;
  let base_right_rows = 1_000_000.0_f64;
  assert!(index_lookup_join_cost(left_rows, base_right_rows, 1.0 / base_right_rows) < left_rows + base_right_rows);

  let stats = stats_with_rows(50_000, 1_000_000, Some(100));
  for kind in [JoinKind::Semi, JoinKind::AntiSemi, JoinKind::Left] {
    let (mut plan, join_id) = build_join_plan(kind, 1, false)?;
    let report = reorder_join(&mut plan, &stats);
    assert!(
      report.index_join_li.contains(&join_id),
      "expected {kind:?} over Filter(Scan) to price against base_right_rows"
    );
  }
  Ok(())
}

#[test]
fn left_join_with_pushed_inner_filter_keeps_index_join() -> TestResult {
  let stats = stats_with_rows(100, 100_000, None);
  let (mut plan, join_id) = build_join_plan(JoinKind::Left, 0, true)?;
  let report = reorder_join(&mut plan, &stats);
  assert!(report.changed);
  assert!(report.index_join_li.contains(&join_id));
  Ok(())
}

#[test]
fn large_outer_falls_back_to_hash_join_for_semi_anti_and_left() -> TestResult {
  let stats = stats_with_rows(100_000, 100_000, None);
  for kind in [JoinKind::Left, JoinKind::Semi, JoinKind::AntiSemi] {
    for wrap_filter_cnt in [0usize, 1] {
      let (mut plan, join_id) = build_join_plan(kind, wrap_filter_cnt, false)?;
      let report = reorder_join(&mut plan, &stats);
      assert_eq!(
        report.join_kind_li.get(&join_id).copied(),
        Some(JoinKindPlan::HashJoin)
      );
      assert!(
        !report.index_join_li.contains(&join_id),
        "expected large outer {kind:?} with {wrap_filter_cnt} filter(s) to fall back to HashJoin"
      );
    }
  }
  Ok(())
}

#[test]
fn impure_inner_filter_does_not_select_index_join() -> TestResult {
  let stats = stats_with_rows(10, 100_000, None);

  // Case 1: volatile function in inner filter.
  let mut plan_vol = PlanIr::new();
  plan_vol.stmt_kind = StmtKind::Select;
  let left = push_scan(&mut plan_vol, 1, 2)?;
  let scan_r = push_scan(&mut plan_vol, 2, 2)?;
  let rand_expr = plan_vol.push_expr(
    ExprNode::FuncCall {
      id: FuncId::Random,
      arg_li: 0..0,
    },
    ExprTy {
      sql_type: SqlType::Float8,
      nullable: false,
    },
  )?;
  let zero = plan_vol.push_expr(
    ExprNode::Float8(0.5),
    ExprTy {
      sql_type: SqlType::Float8,
      nullable: false,
    },
  )?;
  let vol_pred = plan_vol.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Gt,
      left: rand_expr,
      right: zero,
    },
    BOOL_TY,
  )?;
  let filt_r = plan_vol.push_node(PlanNode::Filter {
    input: scan_r,
    pred: vol_pred,
  })?;
  let on = eq_cols(&mut plan_vol, 0, 2)?;
  let join_id = plan_vol.push_node(PlanNode::Join(JoinNode {
    kind: JoinKind::Semi,
    left,
    right: filt_r,
    on: Some(on),
  }))?;
  plan_vol.root = join_id;
  let report_vol = reorder_join(&mut plan_vol, &stats);
  assert!(!report_vol.index_join_li.contains(&join_id));

  // Case 2: outer ref slot in inner filter.
  let mut plan_ref = PlanIr::new();
  plan_ref.stmt_kind = StmtKind::Select;
  let left = push_scan(&mut plan_ref, 1, 2)?;
  let scan_r = push_scan(&mut plan_ref, 2, 2)?;
  let outer_slot = u32::try_from(plan_ref.slot_li.len())?;
  plan_ref.slot_li.push(Slot::OuterRef(OuterRef {
    depth: 1,
    col_slot: 0,
  }));
  let lhs = plan_ref.push_expr(ExprNode::Column(1), I8_TY)?;
  let rhs = plan_ref.push_expr(ExprNode::Param(outer_slot), I8_TY)?;
  let ref_pred = plan_ref.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: lhs,
      right: rhs,
    },
    BOOL_TY,
  )?;
  let filt_r = plan_ref.push_node(PlanNode::Filter {
    input: scan_r,
    pred: ref_pred,
  })?;
  let on = eq_cols(&mut plan_ref, 0, 2)?;
  let join_id = plan_ref.push_node(PlanNode::Join(JoinNode {
    kind: JoinKind::AntiSemi,
    left,
    right: filt_r,
    on: Some(on),
  }))?;
  plan_ref.root = join_id;
  let report_ref = reorder_join(&mut plan_ref, &stats);
  assert!(!report_ref.index_join_li.contains(&join_id));
  Ok(())
}

//! Tests for r37b10 left-build semi/anti join orientation selection.

use std::error;

use anydb_base::{ColId, TableId, TierPolicy};
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_plan::{
  StatsCatalog,
  ir::{ExprTy, JoinNode, PlanId, PlanIr, PlanNode, ScanNode, StmtKind},
  opt::{TableStat, join::JoinKindPlan, reorder::reorder_join},
};
use anydb_spi_type::SqlType;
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

fn build_join_plan(kind: JoinKind) -> TestResult<(PlanIr, PlanId)> {
  let mut plan = PlanIr::new();
  plan.stmt_kind = StmtKind::Select;
  let left = push_scan(&mut plan, 1, 1)?;
  let right = push_scan(&mut plan, 2, 1)?;
  let on = eq_cols(&mut plan, 0, 1)?;
  let join_id = plan.push_node(PlanNode::Join(JoinNode {
    kind,
    left,
    right,
    on: Some(on),
  }))?;
  plan.root = join_id;
  Ok((plan, join_id))
}

fn stats_with_rows(left_rows: u64, right_rows: u64) -> StatsCatalog {
  let mut stats = StatsCatalog::new();
  stats.insert(TableId::new(1), TableStat::new(left_rows, Vec::new()));
  stats.insert(TableId::new(2), TableStat::new(right_rows, Vec::new()));
  stats
}

#[test]
fn semi_and_anti_choose_left_build_when_left_estimate_is_smaller() -> TestResult {
  let stats = stats_with_rows(50_000, 100_000);
  for kind in [JoinKind::Semi, JoinKind::AntiSemi] {
    let (mut plan, join_id) = build_join_plan(kind)?;
    let report = reorder_join(&mut plan, &stats);
    assert_eq!(
      report.join_kind_li.get(&join_id).copied(),
      Some(JoinKindPlan::HashJoin)
    );
    assert!(
      !report.index_join_li.contains(&join_id),
      "test setup must not pick index join for {kind:?}"
    );
    assert!(
      report.semi_build_left_li.contains(&join_id),
      "expected left-build orientation for {kind:?}"
    );
  }
  Ok(())
}

#[test]
fn semi_and_anti_keep_right_build_when_left_is_larger_or_equal() -> TestResult {
  for (left_rows, right_rows) in [(100_000, 50_000), (50_000, 50_000)] {
    let stats = stats_with_rows(left_rows, right_rows);
    for kind in [JoinKind::Semi, JoinKind::AntiSemi] {
      let (mut plan, join_id) = build_join_plan(kind)?;
      let report = reorder_join(&mut plan, &stats);
      assert!(
        !report.semi_build_left_li.contains(&join_id),
        "unexpected left-build orientation for {kind:?} with {left_rows}/{right_rows}"
      );
    }
  }
  Ok(())
}

#[test]
fn non_semi_join_never_records_left_build_orientation() -> TestResult {
  let stats = stats_with_rows(1_000, 100_000);
  let (mut plan, join_id) = build_join_plan(JoinKind::Left)?;
  let report = reorder_join(&mut plan, &stats);
  assert!(!report.semi_build_left_li.contains(&join_id));
  Ok(())
}

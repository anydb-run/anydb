//! r20p1: logical subquery decorrelation, SemiJoin/AntiSemiJoin EXPLAIN labels,
//! scalar empty-group COUNT -> COALESCE(cnt, 0), and generalized EXISTS
//! monotonic partial-agg splitting.

#[path = "r20p1_decorrelate_test/part_a.rs"]
mod part_a;
#[path = "r20p1_decorrelate_test/part_b.rs"]
mod part_b;

use core::error::Error;

use anydb_base::{ColId, TableId, TierPolicy};
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_plan::{ExprTy, PlanId, PlanIr, PlanNode, ScanNode, Slot, SubqueryKind, SubqueryRef};
use anydb_spi_type::SqlType;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

fn ty(sql_type: SqlType, nullable: bool) -> ExprTy {
  ExprTy { sql_type, nullable }
}

fn push_scan(
  plan: &mut PlanIr,
  table_id: u64,
  col_li: &[u32],
  filter: Option<ExprId>,
) -> TestResult<PlanId> {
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
    filter,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))?)
}

fn push_outer_ref(
  plan: &mut PlanIr,
  depth: u16,
  col_slot: u32,
  sql_type: SqlType,
) -> TestResult<ExprId> {
  let slot = u32::try_from(plan.slot_li.len())?;
  plan
    .slot_li
    .push(Slot::OuterRef(anydb_plan::OuterRef { depth, col_slot }));
  Ok(plan.push_expr(ExprNode::Param(slot), ty(sql_type, true))?)
}

fn push_exists_slot(plan: &mut PlanIr, sub: PlanId) -> TestResult<ExprId> {
  let slot = u32::try_from(plan.slot_li.len())?;
  plan.slot_li.push(Slot::Subquery(SubqueryRef {
    plan: sub,
    kind: SubqueryKind::Exists,
    left_li: 0..0,
    elem_ty: SqlType::Unknown,
  }));
  Ok(plan.push_expr(ExprNode::Param(slot), ty(SqlType::Bool, true))?)
}

fn push_scalar_slot(plan: &mut PlanIr, sub: PlanId, sql_type: SqlType) -> TestResult<ExprId> {
  let slot = u32::try_from(plan.slot_li.len())?;
  plan.slot_li.push(Slot::Subquery(SubqueryRef {
    plan: sub,
    kind: SubqueryKind::Scalar,
    left_li: 0..0,
    elem_ty: SqlType::Unknown,
  }));
  Ok(plan.push_expr(ExprNode::Param(slot), ty(sql_type, true))?)
}

fn push_eq(plan: &mut PlanIr, left: ExprId, right: ExprId) -> TestResult<ExprId> {
  Ok(plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left,
      right,
    },
    ty(SqlType::Bool, true),
  )?)
}

//! Residual predicate elision for index-covered conjuncts.

use anydb_base::{SqlType, TableId, TierPolicy};
use anydb_expr::{ExprId, ExprNode};
use anydb_plan::{Error, ExprTy, PlanIr, PlanNode, ScanNode, opt::elide_conjunct};

const BOOL_TY: ExprTy = ExprTy {
  sql_type: SqlType::Bool,
  nullable: true,
};

fn push_bool(plan: &mut PlanIr, value: bool) -> Result<ExprId, Error> {
  plan.push_expr(ExprNode::Bool(value), BOOL_TY)
}

fn scan(plan: &mut PlanIr, filter: Option<ExprId>) -> Result<anydb_plan::PlanId, Error> {
  plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(1),
    schema_sig: 0,
    scope_id: None,
    col_li: 0..2,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))
}

#[test]
fn scan_filter_keeps_uncovered_conjuncts() -> Result<(), Error> {
  let mut plan = PlanIr::new();
  let covered = push_bool(&mut plan, true)?;
  let other = push_bool(&mut plan, false)?;
  let root = push_bool(&mut plan, true)?;
  let and = plan.push_expr(ExprNode::And(root, other), BOOL_TY)?;
  let node = scan(&mut plan, Some(and))?;

  assert_eq!(elide_conjunct(&mut plan, node, &[covered])?, 0);
  assert_eq!(elide_conjunct(&mut plan, node, &[root])?, 1);
  let Some(PlanNode::Scan(scan)) = plan.node(node) else {
    return Err(Error::Internal("scan node vanished"));
  };
  assert_eq!(scan.filter, Some(other));
  Ok(())
}

#[test]
fn scan_filter_clears_when_fully_covered() -> Result<(), Error> {
  let mut plan = PlanIr::new();
  let covered = push_bool(&mut plan, true)?;
  let node = scan(&mut plan, Some(covered))?;

  assert_eq!(elide_conjunct(&mut plan, node, &[covered])?, 1);
  let Some(PlanNode::Scan(scan)) = plan.node(node) else {
    return Err(Error::Internal("scan node vanished"));
  };
  assert_eq!(scan.filter, None);
  Ok(())
}

#[test]
fn filter_node_degenerates_to_true_when_fully_covered() -> Result<(), Error> {
  let mut plan = PlanIr::new();
  let input = plan.push_node(PlanNode::SingleRow)?;
  let pred = push_bool(&mut plan, false)?;
  let node = plan.push_node(PlanNode::Filter { input, pred })?;

  assert_eq!(elide_conjunct(&mut plan, node, &[pred])?, 1);
  let residual = match plan.node(node) {
    Some(PlanNode::Filter { pred, .. }) => *pred,
    _ => return Err(Error::Internal("filter node vanished")),
  };
  let plan_ref = plan.as_ref();
  assert!(matches!(
    plan_ref.expr.node(residual),
    Some(ExprNode::Bool(true))
  ));
  Ok(())
}

#[test]
fn nested_and_is_flattened_and_recombined() -> Result<(), Error> {
  let mut plan = PlanIr::new();
  let first = push_bool(&mut plan, true)?;
  let second = push_bool(&mut plan, false)?;
  let third = push_bool(&mut plan, true)?;
  let inner = plan.push_expr(ExprNode::And(first, second), BOOL_TY)?;
  let root = plan.push_expr(ExprNode::And(inner, third), BOOL_TY)?;
  let node = scan(&mut plan, Some(root))?;

  assert_eq!(elide_conjunct(&mut plan, node, &[second])?, 1);
  let Some(PlanNode::Scan(scan)) = plan.node(node) else {
    return Err(Error::Internal("scan node vanished"));
  };
  let residual = scan.filter.ok_or(Error::Internal("filter vanished"))?;
  let plan_ref = plan.as_ref();
  let Some(ExprNode::And(left, right)) = plan_ref.expr.node(residual) else {
    return Err(Error::Internal("residual is not a conjunction"));
  };
  assert_eq!((*left, *right), (first, third));
  Ok(())
}

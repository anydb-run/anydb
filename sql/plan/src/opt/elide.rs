//! Residual predicate elision for index-covered conjuncts.
//!
//! A covering index already answers one conjunct exactly, so evaluating that
//! conjunct again only repeats work. This module rewrites the predicate of a
//! scan or filter node to the conjuncts the index does not cover.

use anydb_expr::{ExprId, ExprNode};
use anydb_spi_type::SqlType;

use crate::{
  Error, Result,
  ir::{ExprTy, PlanId, PlanIr, PlanNode},
  opt::expr_util::conjunct_li,
};

/// Boolean expression type shared by generated residuals.
const BOOL_TY: ExprTy = ExprTy {
  sql_type: SqlType::Bool,
  nullable: true,
};

/// Removes every `covered_li` conjunct from the predicate owned by `node_id`.
///
/// `node_id` must address a scan, index scan or filter node. Eliding every
/// conjunct leaves a constant `TRUE`; otherwise the surviving conjuncts are
/// recombined with `AND`. Returns the number of removed conjuncts.
pub fn elide_conjunct(plan: &mut PlanIr, node_id: PlanId, covered_li: &[ExprId]) -> Result<usize> {
  let root_opt = {
    let plan_ref = plan.as_ref();
    match plan_ref.node(node_id) {
      Some(PlanNode::Filter { pred, .. }) => Some(*pred),
      Some(PlanNode::Scan(scan)) => scan.filter,
      Some(PlanNode::IndexScan(scan)) => scan.filter,
      Some(_) => return Err(Error::InvalidPlan("elide target has no scan predicate")),
      None => return Err(Error::InvalidPlan("elide target is missing")),
    }
  };
  let Some(root) = root_opt else {
    return Ok(0);
  };
  let (keep_li, removed) = {
    let plan_ref = plan.as_ref();
    let conj_li = conjunct_li(&plan_ref, root);
    let total = conj_li.len();
    let keep_li: Vec<ExprId> = conj_li
      .into_iter()
      .filter(|id| !covered_li.contains(id))
      .collect();
    let kept = keep_li.len();
    if kept == total {
      return Ok(0);
    }
    (keep_li, total - kept)
  };
  let residual = match keep_li.as_slice() {
    [] => None,
    [single] => Some(*single),
    [first, rest @ ..] => {
      let mut acc = *first;
      for id in rest {
        acc = plan.push_expr(ExprNode::And(acc, *id), BOOL_TY)?;
      }
      Some(acc)
    }
  };
  // A filter node needs an expression even when every conjunct is covered.
  let true_id = if residual.is_none() && matches!(plan.node(node_id), Some(PlanNode::Filter { .. }))
  {
    Some(plan.push_expr(ExprNode::Bool(true), BOOL_TY)?)
  } else {
    None
  };
  match plan.node_mut(node_id) {
    Some(PlanNode::Filter { pred, .. }) => {
      *pred = residual
        .or(true_id)
        .ok_or(Error::Internal("elided filter lost its residual"))?;
    }
    Some(PlanNode::Scan(scan)) => scan.filter = residual,
    Some(PlanNode::IndexScan(scan)) => scan.filter = residual,
    _ => return Err(Error::Internal("plan node has no elidable predicate")),
  }
  Ok(removed)
}

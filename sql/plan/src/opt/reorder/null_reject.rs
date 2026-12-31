//! Top-down outer-join simplification via null-rejection analysis.
//!
//! Rewrites `LEFT`/`RIGHT`/`FULL` joins whose nullable side cannot pass upper
//! `Filter` predicates or enclosing join conditions without turning `NULL`
//! rows into non-`TRUE` results, before connected-component join reordering.

use anydb_expr::{ExprId, ExprNode, FuncId};
use anydb_sql_ir::JoinKind;
use ihash::{HashSet, HashSetExt};

use super::{
  ReorderContext,
  null_check::NullChecker,
  remap::{range_usize, subst_expr_columns},
  tree::{collect_expr_sub_li, node_width},
};
use crate::{
  catalog::StatsCatalogSpi,
  ir::{PlanId, PlanIr, PlanNode, PlanRef, Slot},
  opt::expr_util::visit_expr,
};

/// Predicate slice bound to a specific subtree column range.
#[derive(Clone, Copy)]
struct PredScope {
  expr: ExprId,
  base: u32,
  width: u32,
}

struct SimplifyState<'a, 'b, S: StatsCatalogSpi + ?Sized> {
  ctx: &'a mut ReorderContext<'b, S>,
  checker: NullChecker,
  visited_shared: HashSet<PlanId>,
  sub_done: HashSet<PlanId>,
}

/// Simplifies outer joins top-down across `plan` starting at `root`.
///
/// Rewrites `LEFT`/`RIGHT`/`FULL` joins whose nullable side cannot pass upper
/// `Filter` predicates or enclosing join conditions without turning `NULL`
/// rows into non-`TRUE` results.
pub(super) fn simplify_outer_joins<S: StatsCatalogSpi + ?Sized>(
  plan: &mut PlanIr,
  root: PlanId,
  ctx: &mut ReorderContext<'_, S>,
) {
  let mut state = SimplifyState {
    ctx,
    checker: NullChecker::default(),
    visited_shared: HashSet::new(),
    sub_done: HashSet::new(),
  };
  simplify_walk(plan, root, &[], &mut state);
}

fn simplify_walk<S: StatsCatalogSpi + ?Sized>(
  plan: &mut PlanIr,
  id: PlanId,
  upper_preds: &[PredScope],
  state: &mut SimplifyState<'_, '_, S>,
) {
  let shared = state.ctx.parent_cnt.get(id.index()).copied().unwrap_or(0) > 1
    || state.ctx.dml_cte_set.contains(&id);
  let active_preds = if shared {
    if !state.visited_shared.insert(id) {
      return;
    }
    &[][..]
  } else {
    upper_preds
  };

  let Some(node) = plan.node(id).cloned() else {
    return;
  };
  match node {
    PlanNode::Scan(scan) => {
      if let Some(filter) = scan.filter {
        simplify_expr_subqueries(plan, filter, state);
      }
    }
    PlanNode::IndexScan(scan) => {
      if let Some(filter) = scan.filter {
        simplify_expr_subqueries(plan, filter, state);
      }
    }
    PlanNode::Filter { input, pred } => {
      simplify_expr_subqueries(plan, pred, state);
      let mut next_preds = active_preds.to_vec();
      if let Some(width) = node_width(&plan.as_ref(), input).and_then(|w| u32::try_from(w).ok()) {
        next_preds.push(PredScope {
          expr: pred,
          base: 0,
          width,
        });
      }
      simplify_walk(plan, input, &next_preds, state);
    }
    PlanNode::Project { input, item_li } => {
      let item_expr_li: Vec<ExprId> = plan
        .project_item_li
        .get(range_usize(item_li.clone()))
        .map(|slice| slice.iter().map(|item| item.expr).collect())
        .unwrap_or_default();
      for &expr in &item_expr_li {
        simplify_expr_subqueries(plan, expr, state);
      }
      let next_preds = map_preds_through_project(plan, active_preds, input, &item_expr_li);
      simplify_walk(plan, input, &next_preds, state);
    }
    PlanNode::Sort { input, key_li } => {
      if let Some(slice) = plan.sort_key_li.get(range_usize(key_li)).map(<[_]>::to_vec) {
        for key in slice {
          simplify_expr_subqueries(plan, key.expr, state);
        }
      }
      simplify_walk(plan, input, active_preds, state);
    }
    PlanNode::Distinct { input, on_li } => {
      if let Some(slice) = plan
        .expr_ref_li
        .get(range_usize(on_li))
        .map(<[ExprId]>::to_vec)
      {
        for expr in slice {
          simplify_expr_subqueries(plan, expr, state);
        }
      }
      simplify_walk(plan, input, active_preds, state);
    }
    PlanNode::Limit { input, .. } => {
      // Never push predicates across a row limit boundary.
      simplify_walk(plan, input, &[], state);
    }
    PlanNode::Lateral { input, .. } => {
      simplify_walk(plan, input, &[], state);
    }
    PlanNode::Aggregate(agg) => {
      if let Some(having) = agg.having {
        simplify_expr_subqueries(plan, having, state);
      }
      simplify_walk(plan, agg.input, &[], state);
    }
    PlanNode::Window(win) => {
      if let Some(qualify) = win.qualify {
        simplify_expr_subqueries(plan, qualify, state);
      }
      simplify_walk(plan, win.input, &[], state);
    }
    PlanNode::SetOp { left, right, .. } => {
      simplify_walk(plan, left, &[], state);
      simplify_walk(plan, right, &[], state);
    }
    PlanNode::Join(mut join) => {
      if let Some(on) = join.on {
        simplify_expr_subqueries(plan, on, state);
      }
      let is_lateral = matches!(plan.node(join.right), Some(PlanNode::Lateral { .. }));
      let barrier_node =
        shared || is_lateral || plan.sequence_of(id).is_some() || plan.hierarchy_of(id).is_some();

      let (lw_opt, rw_opt) = {
        let plan_ref = plan.as_ref();
        (
          node_width(&plan_ref, join.left).and_then(|w| u32::try_from(w).ok()),
          node_width(&plan_ref, join.right).and_then(|w| u32::try_from(w).ok()),
        )
      };

      let (Some(lw), Some(rw)) = (lw_opt, rw_opt) else {
        simplify_walk(plan, join.left, &[], state);
        simplify_walk(plan, join.right, &[], state);
        return;
      };

      if !barrier_node && !active_preds.is_empty() {
        let plan_ref = plan.as_ref();
        let left_rejected = active_preds.iter().any(|p| {
          p.base.checked_add(lw).is_some_and(|end| {
            state
              .checker
              .is_null_rejected(&plan_ref, p.expr, p.base..end)
          })
        });
        let right_rejected = active_preds.iter().any(|p| {
          p.base
            .checked_add(lw)
            .zip(p.base.checked_add(lw + rw))
            .is_some_and(|(start, end)| {
              state
                .checker
                .is_null_rejected(&plan_ref, p.expr, start..end)
            })
        });
        let next_kind = match join.kind {
          JoinKind::Left if right_rejected => JoinKind::Inner,
          JoinKind::Right if left_rejected => JoinKind::Inner,
          JoinKind::Full => match (left_rejected, right_rejected) {
            (true, true) => JoinKind::Inner,
            (true, false) => JoinKind::Left,
            (false, true) => JoinKind::Right,
            (false, false) => JoinKind::Full,
          },
          other => other,
        };
        if next_kind != join.kind {
          join.kind = next_kind;
          if let Some(slot) = plan.node_mut(id) {
            *slot = PlanNode::Join(join.clone());
          }
          state.ctx.changed = true;
        }
      }

      let (left_preds, right_preds) = if barrier_node {
        (Vec::new(), Vec::new())
      } else {
        let narrow_left = |p: &PredScope| PredScope {
          expr: p.expr,
          base: p.base,
          width: lw,
        };
        let narrow_right = |p: &PredScope| {
          p.base.checked_add(lw).map(|base| PredScope {
            expr: p.expr,
            base,
            width: rw,
          })
        };
        match join.kind {
          JoinKind::Inner | JoinKind::Cross => {
            let mut l: Vec<PredScope> = active_preds.iter().map(narrow_left).collect();
            let mut r: Vec<PredScope> = active_preds.iter().filter_map(narrow_right).collect();
            if let Some(on) = join.on {
              l.push(PredScope {
                expr: on,
                base: 0,
                width: lw,
              });
              r.push(PredScope {
                expr: on,
                base: lw,
                width: rw,
              });
            }
            (l, r)
          }
          JoinKind::Left => {
            let l: Vec<PredScope> = active_preds.iter().map(narrow_left).collect();
            let r: Vec<PredScope> = join
              .on
              .map(|on| PredScope {
                expr: on,
                base: lw,
                width: rw,
              })
              .into_iter()
              .collect();
            (l, r)
          }
          JoinKind::Right => {
            let l: Vec<PredScope> = join
              .on
              .map(|on| PredScope {
                expr: on,
                base: 0,
                width: lw,
              })
              .into_iter()
              .collect();
            let r: Vec<PredScope> = active_preds.iter().filter_map(narrow_right).collect();
            (l, r)
          }
          JoinKind::Full => (Vec::new(), Vec::new()),
          JoinKind::Semi
          | JoinKind::AntiSemi
          | JoinKind::LeftOuterSemi
          | JoinKind::AntiLeftOuterSemi => {
            let l: Vec<PredScope> = active_preds.iter().map(narrow_left).collect();
            (l, Vec::new())
          }
        }
      };

      simplify_walk(plan, join.left, &left_preds, state);
      simplify_walk(plan, join.right, &right_preds, state);
    }
    _ => {}
  }
}

fn simplify_expr_subqueries<S: StatsCatalogSpi + ?Sized>(
  plan: &mut PlanIr,
  root: ExprId,
  state: &mut SimplifyState<'_, '_, S>,
) {
  let mut sub_li: Vec<(PlanId, Vec<ExprId>)> = Vec::new();
  {
    let plan_ref = plan.as_ref();
    collect_expr_sub_li(&plan_ref, root, &mut sub_li);
  }
  for (sub_plan, left_li) in sub_li {
    for expr in left_li {
      simplify_expr_subqueries(plan, expr, state);
    }
    if state.sub_done.insert(sub_plan) {
      simplify_walk(plan, sub_plan, &[], state);
    }
  }
}

fn map_preds_through_project(
  plan: &mut PlanIr,
  preds: &[PredScope],
  input: PlanId,
  item_expr_li: &[ExprId],
) -> Vec<PredScope> {
  if preds.is_empty() || !subtree_has_outer_join(&plan.as_ref(), input) {
    return Vec::new();
  }
  let Some(in_width) = node_width(&plan.as_ref(), input).and_then(|w| u32::try_from(w).ok()) else {
    return Vec::new();
  };
  let mut out = Vec::new();
  for &pred in preds {
    if let Some(mapped) = subst_pred_through_project(plan, pred, item_expr_li) {
      out.push(PredScope {
        expr: mapped,
        base: 0,
        width: in_width,
      });
    }
  }
  out
}

fn subtree_has_outer_join(plan: &PlanRef<'_>, root: PlanId) -> bool {
  let mut visited = HashSet::new();
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    if !visited.insert(id) {
      continue;
    }
    let Some(node) = plan.node(id) else {
      continue;
    };
    match node {
      PlanNode::Join(join) => {
        if matches!(join.kind, JoinKind::Left | JoinKind::Right | JoinKind::Full) {
          return true;
        }
        stack.push(join.left);
        stack.push(join.right);
      }
      PlanNode::Filter { input, .. }
      | PlanNode::Project { input, .. }
      | PlanNode::Sort { input, .. }
      | PlanNode::Limit { input, .. }
      | PlanNode::Distinct { input, .. }
      | PlanNode::Lateral { input, .. } => stack.push(*input),
      _ => {}
    }
  }
  false
}

fn subst_pred_through_project(
  plan: &mut PlanIr,
  pred: PredScope,
  item_expr_li: &[ExprId],
) -> Option<ExprId> {
  // Refuse substitution if any column escapes this projection's range or any
  // referenced projection item carries an unsafe/set-returning expression.
  let mut ok = true;
  {
    let plan_ref = plan.as_ref();
    visit_expr(&plan_ref, pred.expr, &mut |_, node| {
      if !ok {
        return;
      }
      if let ExprNode::Column(slot) = node {
        let Some(local) = slot.checked_sub(pred.base) else {
          ok = false;
          return;
        };
        if local >= pred.width {
          ok = false;
          return;
        }
        let Some(&item_expr) = item_expr_li.get(local as usize) else {
          ok = false;
          return;
        };
        if !proj_item_safe_for_null_check(&plan_ref, item_expr) {
          ok = false;
        }
      }
    });
  }
  if !ok {
    return None;
  }

  subst_expr_columns(plan, pred.expr, &|slot| {
    let local = slot.checked_sub(pred.base)? as usize;
    item_expr_li.get(local).copied()
  })
}

fn proj_item_safe_for_null_check(plan: &PlanRef<'_>, root: ExprId) -> bool {
  if plan.is_set_returning(root) {
    return false;
  }
  let mut safe = true;
  visit_expr(plan, root, &mut |id, node| {
    if !safe {
      return;
    }
    if plan.is_set_returning(id) {
      safe = false;
      return;
    }
    match node {
      ExprNode::Param(slot) => {
        if matches!(
          plan.slot_li.get(*slot as usize),
          Some(Slot::Aggregate(_) | Slot::Window(_) | Slot::Subquery(_) | Slot::OuterRef(_))
        ) {
          safe = false;
        }
      }
      ExprNode::SqlUdf(_) => safe = false,
      ExprNode::FuncCall { id: func_id, .. }
        if func_id.is_volatile() || *func_id == FuncId::ExtFunc =>
      {
        safe = false;
      }
      _ => {}
    }
  });
  safe
}

//! Correlated scalar aggregate subquery lowering to grouped `Left Join`.
//!
//! Supports both bare aggregate projections and pure deterministic scalar
//! wrapper expressions referencing a single `Slot::Aggregate` (such as
//! `0.2 * AVG(x)` or `COUNT(*) + 1`), preserving SQL empty-group semantics by
//! wrapping `COUNT` in `COALESCE(agg_col, 0)` before applying the wrapper and
//! letting `AVG`/`SUM`/`MIN`/`MAX` propagate `NULL`.

use anydb_base::SqlType;
use anydb_expr::{BinaryOp, ExprId, ExprNode, UnaryOp};
use anydb_sql_ir::JoinKind;

use super::{
  UsageCounts, and_expr_li, compute_plan_width, expr::visit_node_exprs, expr_has_subquery,
  expr_max_outer_depth, inner_subtree_clean, normalize::visit_children, rebuild_inner,
  remap_corr_expr, rewrite_expr, strip_inner_filters,
};
use crate::{
  ir::{AggFunc, AggregateNode, ExprTy, JoinNode, PlanId, PlanIr, PlanNode, Slot, SubqueryRef},
  opt::{keyrange::is_lossless_widening_cast, splitter::visit_expr},
};

const MAX_WRAPPER_DEPTH: usize = 128;

/// Whether a cast cannot raise for any input of its source type.
fn non_throwing_cast(from: SqlType, to: SqlType, type_mod: i32) -> bool {
  if is_lossless_widening_cast(from, to, type_mod) {
    return true;
  }
  if type_mod >= 0 {
    return false;
  }
  matches!(
    (from, to),
    (
      SqlType::Int1
        | SqlType::Int2
        | SqlType::Int4
        | SqlType::Int8
        | SqlType::Int128
        | SqlType::Uint1
        | SqlType::Uint2
        | SqlType::Uint4
        | SqlType::Uint8
        | SqlType::Uint128,
      SqlType::Float4 | SqlType::Float8 | SqlType::Numeric,
    ) | (SqlType::Float4, SqlType::Float8)
  )
}

/// Whether a binary operator is deterministic and cannot raise on typed inputs.
fn safe_binary_op(op: BinaryOp) -> bool {
  matches!(
    op,
    BinaryOp::Eq
      | BinaryOp::Ne
      | BinaryOp::Lt
      | BinaryOp::Le
      | BinaryOp::Gt
      | BinaryOp::Ge
      | BinaryOp::BitAnd
      | BinaryOp::BitOr
      | BinaryOp::BitXor
      | BinaryOp::Add
      | BinaryOp::Sub
      | BinaryOp::Mul
  )
}

/// Whether a unary operator is deterministic and cannot raise on typed inputs.
fn safe_unary_op(op: UnaryOp) -> bool {
  matches!(
    op,
    UnaryOp::Neg
      | UnaryOp::Not
      | UnaryOp::BitNot
      | UnaryOp::IsNull
      | UnaryOp::IsNotNull
      | UnaryOp::IsTrue
      | UnaryOp::IsFalse
      | UnaryOp::IsUnknown
  )
}

/// Whether `root` is pure, non-throwing and safe to evaluate outside the
/// correlated subquery iteration.
fn expr_pure_non_throwing(plan: &PlanIr, root: ExprId, allow_aggregate_slot: bool) -> bool {
  let pref = plan.as_ref();
  let mut ok = true;
  visit_expr(&pref, root, &mut |id, node| {
    if !ok {
      return;
    }
    if plan
      .expr_set_returning_li
      .get(id.index())
      .copied()
      .unwrap_or(false)
    {
      ok = false;
      return;
    }
    match node {
      ExprNode::Null
      | ExprNode::Bool(_)
      | ExprNode::Int1(_)
      | ExprNode::Uint1(_)
      | ExprNode::Int2(_)
      | ExprNode::Uint2(_)
      | ExprNode::Int4(_)
      | ExprNode::Uint4(_)
      | ExprNode::Int8(_)
      | ExprNode::Uint8(_)
      | ExprNode::Int128(_)
      | ExprNode::Uint128(_)
      | ExprNode::Float4(_)
      | ExprNode::Float8(_)
      | ExprNode::Text(_)
      | ExprNode::Bytea(_)
      | ExprNode::Uuid(_)
      | ExprNode::Column(_)
      | ExprNode::And(..)
      | ExprNode::Or(..)
      | ExprNode::Not(_)
      | ExprNode::IsDistinct { .. }
      | ExprNode::Case { .. }
      | ExprNode::Coalesce(_)
      | ExprNode::NullIf(..) => {}
      ExprNode::Param(slot) => {
        ok = match plan.slot_li.get(*slot as usize) {
          Some(Slot::Literal(_) | Slot::Param(_)) => true,
          Some(Slot::Aggregate(_)) => allow_aggregate_slot,
          _ => false,
        };
      }
      ExprNode::Unary { op, .. } => ok = safe_unary_op(*op),
      ExprNode::Binary { op, .. } => ok = safe_binary_op(*op),
      ExprNode::Cast { arg, to, type_mod } => {
        ok = non_throwing_cast(plan.expr_ty(*arg).sql_type, *to, *type_mod);
      }
      ExprNode::FuncCall { id: func, .. } => ok = func.is_pure_total(),
      ExprNode::SqlUdf(_) => ok = false,
    }
  });
  ok
}

/// Whether every expression inside the inner subquery subtree is safe to move
/// into the unconditional grouped aggregate.
fn inner_subtree_pure(plan: &PlanIr, root: PlanId, local_li: &[ExprId]) -> bool {
  if local_li
    .iter()
    .any(|&expr| !expr_pure_non_throwing(plan, expr, false))
  {
    return false;
  }
  let mut stack = vec![root];
  let mut seen = vec![false; plan.node_li.len()];
  while let Some(id) = stack.pop() {
    let Some(flag) = seen.get_mut(id.index()) else {
      return false;
    };
    if *flag {
      continue;
    }
    *flag = true;
    let Some(node) = plan.node(id) else {
      return false;
    };
    if !(id == root && matches!(node, PlanNode::Scan(_) | PlanNode::IndexScan(_))) {
      let mut ok = true;
      visit_node_exprs(plan, node, |expr| {
        ok &= expr_pure_non_throwing(plan, expr, false);
      });
      if !ok {
        return false;
      }
    }
    visit_children(node, |child| stack.push(child));
  }
  true
}

enum ScalarAggTarget {
  Bare {
    agg_pos: usize,
    agg_ty: ExprTy,
  },
  Wrapped {
    agg_item_idx: u32,
    agg_ty: ExprTy,
    expr: ExprId,
  },
}

pub(super) fn lower_scalar_agg(
  plan: &mut PlanIr,
  left: PlanId,
  orig_w: usize,
  cur_w: usize,
  sub_ref: &SubqueryRef,
  counts: &UsageCounts,
) -> Option<(PlanId, usize, ExprId)> {
  let mut cur = sub_ref.plan;
  let proj_target = if let PlanNode::Project { input, item_li } = plan.node(cur)?.clone() {
    let [single] = plan
      .project_item_li
      .get(item_li.start as usize..item_li.end as usize)?
    else {
      return None;
    };
    cur = input;
    Some(single.expr)
  } else {
    None
  };
  if let Some(expr) = proj_target
    && !expr_pure_non_throwing(plan, expr, true)
  {
    return None;
  }
  let PlanNode::Aggregate(agg) = plan.node(cur)?.clone() else {
    return None;
  };
  if !agg.group_li.is_empty() || agg.having.is_some() || !agg.grouping_set_li.is_empty() {
    return None;
  }
  let agg_refs = plan
    .agg_ref_li
    .get(agg.agg_li.start as usize..agg.agg_li.end as usize)?
    .to_vec();
  if agg_refs.is_empty() {
    return None;
  }
  for &item_idx in &agg_refs {
    let item = plan.agg_item_li.get(item_idx as usize)?;
    for opt in [item.arg, item.delim, item.filter] {
      if let Some(e) = opt
        && (expr_max_outer_depth(plan, e) > 0
          || expr_has_subquery(plan, e)
          || !expr_pure_non_throwing(plan, e, false))
      {
        return None;
      }
    }
    let order_slice = plan
      .sort_key_li
      .get(item.order_li.start as usize..item.order_li.end as usize)?;
    if order_slice
      .iter()
      .any(|key| !expr_pure_non_throwing(plan, key.expr, false))
    {
      return None;
    }
  }
  let target = resolve_scalar_agg_target(plan, proj_target, &agg_refs)?;
  let agg_pos = match &target {
    ScalarAggTarget::Bare { agg_pos, .. } => *agg_pos,
    ScalarAggTarget::Wrapped { .. } => 0,
  };
  let target_func = plan.agg_item_li.get(agg_refs[agg_pos] as usize)?.func;
  if !matches!(
    target_func,
    AggFunc::Count | AggFunc::Sum | AggFunc::Min | AggFunc::Max | AggFunc::Avg
  ) {
    return None;
  }
  let (inner_base, local_li, corr_li) = strip_inner_filters(plan, agg.input)?;
  if corr_li.is_empty()
    || !inner_subtree_clean(plan, inner_base, true)
    || !inner_subtree_pure(plan, inner_base, &local_li)
  {
    return None;
  }
  let inner_w = compute_plan_width(plan, inner_base)?;
  let (mut group_exprs, mut group_slots, mut eq_pairs) = (Vec::new(), Vec::new(), Vec::new());
  for pred in corr_li {
    if expr_has_subquery(plan, pred) || expr_max_outer_depth(plan, pred) != 1 {
      return None;
    }
    let Some(ExprNode::Binary {
      op: BinaryOp::Eq,
      left: lhs,
      right: rhs,
    }) = plan.expr_node_li.get(pred.index()).cloned()
    else {
      return None;
    };
    let (inner_e, outer_e) = match (
      expr_max_outer_depth(plan, lhs) > 0,
      expr_max_outer_depth(plan, rhs) > 0,
    ) {
      (false, true) => (lhs, rhs),
      (true, false) => (rhs, lhs),
      _ => return None,
    };
    let Some(ExprNode::Column(slot)) = plan.expr_node_li.get(inner_e.index()) else {
      return None;
    };
    let slot = *slot;
    if slot as usize >= inner_w {
      return None;
    }
    let g_idx = group_slots
      .iter()
      .position(|&s| s == slot)
      .unwrap_or_else(|| {
        group_slots.push(slot);
        group_exprs.push(inner_e);
        group_slots.len() - 1
      });
    eq_pairs.push((g_idx, outer_e));
  }
  let clean_inner = rebuild_inner(plan, inner_base, &local_li, counts)?;
  let group_len = group_exprs.len();
  let g_start = u32::try_from(plan.expr_ref_li.len()).ok()?;
  plan.expr_ref_li.extend(group_exprs);
  let g_end = u32::try_from(plan.expr_ref_li.len()).ok()?;
  let new_agg = plan
    .push_node(PlanNode::Aggregate(Box::new(AggregateNode {
      input: clean_inner,
      group_li: g_start..g_end,
      agg_li: agg.agg_li,
      having: None,
      grouping_set_li: Vec::new(),
    })))
    .ok()?;
  let mut on_li = Vec::with_capacity(eq_pairs.len());
  for (g_idx, outer_e) in eq_pairs {
    let rem_outer = remap_corr_expr(plan, outer_e, orig_w, cur_w, 0)?;
    let r_col = plan
      .push_expr(
        ExprNode::Column(u32::try_from(cur_w + g_idx).ok()?),
        plan.expr_ty(rem_outer),
      )
      .ok()?;
    on_li.push(
      plan
        .push_expr(
          ExprNode::Binary {
            op: BinaryOp::Eq,
            left: rem_outer,
            right: r_col,
          },
          ExprTy {
            sql_type: SqlType::Bool,
            nullable: true,
          },
        )
        .ok()?,
    );
  }
  let on = and_expr_li(plan, &on_li)?;
  let join_id = plan
    .push_node(PlanNode::Join(JoinNode {
      kind: JoinKind::Left,
      left,
      right: new_agg,
      on: Some(on),
    }))
    .ok()?;
  let agg_slot = u32::try_from(cur_w + group_len + agg_pos).ok()?;
  let is_count = target_func == AggFunc::Count;
  let orig_agg_ty = match &target {
    ScalarAggTarget::Bare { agg_ty, .. } | ScalarAggTarget::Wrapped { agg_ty, .. } => *agg_ty,
  };
  let col_ty = if is_count {
    ExprTy {
      sql_type: SqlType::Int8,
      nullable: true,
    }
  } else {
    ExprTy {
      sql_type: orig_agg_ty.sql_type,
      nullable: true,
    }
  };
  let col_expr = plan.push_expr(ExprNode::Column(agg_slot), col_ty).ok()?;
  // Empty groups evaluate COUNT to 0, whereas SUM/AVG/MIN/MAX propagate NULL.
  let base_repl = if is_count {
    let zero = plan
      .push_expr(
        ExprNode::Int8(0),
        ExprTy {
          sql_type: SqlType::Int8,
          nullable: false,
        },
      )
      .ok()?;
    let start = u32::try_from(plan.expr_arg_li.len()).ok()?;
    plan.expr_arg_li.push(col_expr);
    plan.expr_arg_li.push(zero);
    let end = u32::try_from(plan.expr_arg_li.len()).ok()?;
    plan
      .push_expr(
        ExprNode::Coalesce(start..end),
        ExprTy {
          sql_type: SqlType::Int8,
          nullable: false,
        },
      )
      .ok()?
  } else {
    col_expr
  };
  let repl = match target {
    ScalarAggTarget::Bare { .. } => base_repl,
    ScalarAggTarget::Wrapped {
      agg_item_idx, expr, ..
    } => rewrite_expr(plan, expr, &|p, en, _| match en {
      ExprNode::Param(s) => match p.slot_li.get(*s as usize) {
        Some(Slot::Aggregate(idx)) if *idx == agg_item_idx => Some(base_repl),
        _ => None,
      },
      _ => None,
    })?,
  };
  Some((join_id, cur_w + group_len + agg_refs.len(), repl))
}

fn resolve_scalar_agg_target(
  plan: &PlanIr,
  proj_target: Option<ExprId>,
  agg_refs: &[u32],
) -> Option<ScalarAggTarget> {
  let Some(expr) = proj_target else {
    return (agg_refs.len() == 1).then_some(ScalarAggTarget::Bare {
      agg_pos: 0,
      agg_ty: ExprTy::UNKNOWN,
    });
  };
  match plan.expr_node_li.get(expr.index())? {
    ExprNode::Param(s) => match plan.slot_li.get(*s as usize)? {
      Slot::Aggregate(idx) => {
        let agg_pos = agg_refs.iter().position(|&r| r == *idx)?;
        return Some(ScalarAggTarget::Bare {
          agg_pos,
          agg_ty: plan.expr_ty(expr),
        });
      }
      _ => return None,
    },
    ExprNode::Column(c) => {
      let agg_pos = usize::try_from(*c).ok().filter(|&p| p < agg_refs.len())?;
      return Some(ScalarAggTarget::Bare {
        agg_pos,
        agg_ty: plan.expr_ty(expr),
      });
    }
    _ => {}
  }
  if agg_refs.len() != 1 {
    return None;
  }
  let agg_item_idx = agg_refs[0];
  let agg_ty = validate_wrapper_expr(plan, expr, agg_item_idx)?;
  Some(ScalarAggTarget::Wrapped {
    agg_item_idx,
    agg_ty,
    expr,
  })
}

/// Validates that `root` is a pure deterministic scalar expression referencing
/// only `expected_agg_idx` (one or more times), constants, and query params.
fn validate_wrapper_expr(plan: &PlanIr, root: ExprId, expected_agg_idx: u32) -> Option<ExprTy> {
  let mut stack = vec![(root, 0usize)];
  let mut agg_ty = None;
  while let Some((id, depth)) = stack.pop() {
    if depth > MAX_WRAPPER_DEPTH {
      return None;
    }
    if plan
      .expr_set_returning_li
      .get(id.index())
      .copied()
      .unwrap_or(false)
    {
      return None;
    }
    let next_depth = depth + 1;
    match plan.expr_node_li.get(id.index())? {
      ExprNode::Null
      | ExprNode::Bool(_)
      | ExprNode::Int1(_)
      | ExprNode::Uint1(_)
      | ExprNode::Int2(_)
      | ExprNode::Uint2(_)
      | ExprNode::Int4(_)
      | ExprNode::Uint4(_)
      | ExprNode::Int8(_)
      | ExprNode::Uint8(_)
      | ExprNode::Int128(_)
      | ExprNode::Uint128(_)
      | ExprNode::Float4(_)
      | ExprNode::Float8(_)
      | ExprNode::Text(_)
      | ExprNode::Bytea(_)
      | ExprNode::Uuid(_) => {}
      ExprNode::Param(slot) => match plan.slot_li.get(*slot as usize)? {
        Slot::Literal(_) | Slot::Param(_) => {}
        Slot::Aggregate(idx) if *idx == expected_agg_idx => {
          if agg_ty.is_none() {
            agg_ty = Some(plan.expr_ty(id));
          }
        }
        Slot::Aggregate(_) | Slot::OuterRef(_) | Slot::Window(_) | Slot::Subquery(_) => {
          return None;
        }
      },
      ExprNode::Column(_) | ExprNode::SqlUdf(_) => return None,
      ExprNode::Unary { op, arg } => {
        if !safe_unary_op(*op) {
          return None;
        }
        stack.push((*arg, next_depth));
      }
      ExprNode::Not(arg) => stack.push((*arg, next_depth)),
      ExprNode::Cast { arg, to, type_mod } => {
        if !non_throwing_cast(plan.expr_ty(*arg).sql_type, *to, *type_mod) {
          return None;
        }
        stack.push((*arg, next_depth));
      }
      ExprNode::Binary { op, left, right } => {
        if !safe_binary_op(*op) {
          return None;
        }
        stack.push((*left, next_depth));
        stack.push((*right, next_depth));
      }
      ExprNode::And(left, right)
      | ExprNode::Or(left, right)
      | ExprNode::IsDistinct { left, right, .. }
      | ExprNode::NullIf(left, right) => {
        stack.push((*left, next_depth));
        stack.push((*right, next_depth));
      }
      ExprNode::Coalesce(range) => {
        let args = plan
          .expr_arg_li
          .get(range.start as usize..range.end as usize)?;
        if args.is_empty() {
          return None;
        }
        for &arg in args {
          stack.push((arg, next_depth));
        }
      }
      ExprNode::Case { when_li, default } => {
        let pairs = plan
          .expr_arg_li
          .get(when_li.start as usize..when_li.end as usize)?;
        if pairs.len() % 2 != 0 {
          return None;
        }
        stack.push((*default, next_depth));
        for &arg in pairs {
          stack.push((arg, next_depth));
        }
      }
      ExprNode::FuncCall {
        id: func_id,
        arg_li,
      } => {
        if !func_id.is_pure_total() {
          return None;
        }
        let args = plan
          .expr_arg_li
          .get(arg_li.start as usize..arg_li.end as usize)?;
        for &arg in args {
          stack.push((arg, next_depth));
        }
      }
    }
  }
  agg_ty
}

//! Correlated scalar aggregate subquery lowering to grouped `Left Join`.
//!
//! Supports both bare aggregate projections and pure deterministic scalar
//! wrapper expressions referencing a single `Slot::Aggregate` (such as
//! `0.2 * AVG(x)` or `COUNT(*) + 1`), preserving SQL empty-group semantics by
//! wrapping `COUNT` in `COALESCE(agg_col, 0)` before applying the wrapper and
//! letting `AVG`/`SUM`/`MIN`/`MAX` propagate `NULL`.

use anydb_base::SqlType;
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_sql_ir::JoinKind;

use super::{
  UsageCounts, and_expr_li, compute_plan_width, expr_has_subquery, expr_max_outer_depth,
  inner_subtree_clean, rebuild_inner, remap_corr_expr, rewrite_expr, strip_inner_filters,
};
use crate::ir::{
  AggFunc, AggregateNode, ExprTy, JoinNode, PlanId, PlanIr, PlanNode, Slot, SubqueryRef,
};

const MAX_WRAPPER_DEPTH: usize = 128;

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
        && (expr_max_outer_depth(plan, e) > 0 || expr_has_subquery(plan, e))
      {
        return None;
      }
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
  if corr_li.is_empty() || !inner_subtree_clean(plan, inner_base, true) {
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
      ExprNode::Unary { arg, .. } | ExprNode::Not(arg) | ExprNode::Cast { arg, .. } => {
        stack.push((*arg, next_depth));
      }
      ExprNode::Binary { left, right, .. }
      | ExprNode::And(left, right)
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

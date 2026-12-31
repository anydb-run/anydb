//! `SubqueryKind::In` lowering to semijoin and key-unique inner join.

use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_spi_type::SqlType;
use anydb_sql_ir::JoinKind;

use super::{
  JoinTarget, UsageCounts, and_expr_li, compute_plan_width, expr_has_subquery,
  expr_max_outer_depth, inner_subtree_clean, rebuild_inner, remap_corr_expr, strip_inner_filters,
};
use crate::ir::{ExprTy, JoinNode, PlanId, PlanIr, PlanNode, Slot, SubqueryKind, SubqueryRef};

type CorrelatedInInner = (PlanId, Vec<usize>, Vec<ExprId>, usize);

pub(super) fn match_in_conjunct(plan: &PlanIr, expr: ExprId) -> Option<(u32, SubqueryRef)> {
  let ExprNode::Param(slot) = plan.expr_node_li.get(expr.index())? else {
    return None;
  };
  match plan.slot_li.get(*slot as usize)? {
    Slot::Subquery(r) if r.kind == SubqueryKind::In => Some((*slot, r.clone())),
    _ => None,
  }
}

pub(super) fn lower_in_to_join(
  plan: &mut PlanIr,
  target: JoinTarget,
  sub_ref: &SubqueryRef,
  counts: &UsageCounts,
) -> Option<(PlanId, usize)> {
  let left_li = plan
    .expr_arg_li
    .get(sub_ref.left_li.start as usize..sub_ref.left_li.end as usize)?
    .to_vec();
  let key_cnt = left_li.len();
  if key_cnt == 0 {
    return None;
  }
  if key_cnt == 1 && !key_type_compatible(plan, left_li[0], sub_ref.elem_ty) {
    return None;
  }
  let non_corr = inner_subtree_clean(plan, sub_ref.plan, false);
  let (right, right_key_slot_li, corr_li, inner_w) = if non_corr {
    let width = compute_plan_width(plan, sub_ref.plan)?;
    if width != key_cnt {
      return None;
    }
    (sub_ref.plan, (0..key_cnt).collect(), Vec::new(), width)
  } else {
    lower_correlated_in_inner(plan, sub_ref, key_cnt, counts)?
  };
  let unique = non_corr && subquery_key_unique(plan, sub_ref.plan, key_cnt);
  let kind = if unique {
    JoinKind::Inner
  } else {
    JoinKind::Semi
  };
  let mut on_li = Vec::with_capacity(key_cnt.saturating_add(corr_li.len()));
  for (idx, &left) in left_li.iter().enumerate() {
    let right_slot = *right_key_slot_li.get(idx)?;
    let left_ty = plan.expr_ty(left);
    let right_ty = if key_cnt == 1 && sub_ref.elem_ty != SqlType::Unknown {
      ExprTy {
        sql_type: sub_ref.elem_ty,
        nullable: true,
      }
    } else {
      ExprTy {
        sql_type: left_ty.sql_type,
        nullable: true,
      }
    };
    let right_col = plan
      .push_expr(
        ExprNode::Column(u32::try_from(target.cur_w.checked_add(right_slot)?).ok()?),
        right_ty,
      )
      .ok()?;
    on_li.push(
      plan
        .push_expr(
          ExprNode::Binary {
            op: BinaryOp::Eq,
            left,
            right: right_col,
          },
          ExprTy {
            sql_type: SqlType::Bool,
            nullable: true,
          },
        )
        .ok()?,
    );
  }
  for pred in corr_li {
    on_li.push(remap_corr_expr(
      plan,
      pred,
      target.orig_w,
      target.cur_w,
      inner_w,
    )?);
  }
  let on = and_expr_li(plan, &on_li)?;
  let join_id = plan
    .push_node(PlanNode::Join(JoinNode {
      kind,
      left: target.left,
      right,
      on: Some(on),
    }))
    .ok()?;
  let extra_w = if kind == JoinKind::Inner { inner_w } else { 0 };
  Some((join_id, extra_w))
}

fn key_type_compatible(plan: &PlanIr, left: ExprId, elem_ty: SqlType) -> bool {
  let left_ty = plan.expr_ty(left).sql_type;
  left_ty == SqlType::Unknown || elem_ty == SqlType::Unknown || left_ty == elem_ty
}

fn lower_correlated_in_inner(
  plan: &mut PlanIr,
  sub_ref: &SubqueryRef,
  key_cnt: usize,
  counts: &UsageCounts,
) -> Option<CorrelatedInInner> {
  let mut cur = sub_ref.plan;
  let mut project_slots: Option<Vec<usize>> = None;
  loop {
    match plan.node(cur)?.clone() {
      PlanNode::Limit { .. } | PlanNode::Distinct { .. } => return None,
      PlanNode::Sort { input, .. } => cur = input,
      PlanNode::Project { input, item_li } => {
        let items = plan
          .project_item_li
          .get(item_li.start as usize..item_li.end as usize)?;
        if items.len() != key_cnt {
          return None;
        }
        let mut slots = Vec::with_capacity(key_cnt);
        for item in items {
          let ExprNode::Column(slot) = plan.expr_node_li.get(item.expr.index())? else {
            return None;
          };
          let slot = usize::try_from(*slot).ok()?;
          let mapped = match &project_slots {
            Some(prev) => *prev.get(slot)?,
            None => slot,
          };
          slots.push(mapped);
        }
        project_slots = Some(slots);
        cur = input;
      }
      _ => break,
    }
  }
  let (inner_base, local_li, corr_li) = strip_inner_filters(plan, cur)?;
  if corr_li.is_empty() || !inner_subtree_clean(plan, inner_base, true) {
    return None;
  }
  for &pred in &corr_li {
    if expr_has_subquery(plan, pred) || expr_max_outer_depth(plan, pred) != 1 {
      return None;
    }
    let Some(ExprNode::Binary {
      op: BinaryOp::Eq, ..
    }) = plan.expr_node_li.get(pred.index())
    else {
      return None;
    };
  }
  let inner_w = compute_plan_width(plan, inner_base)?;
  let right_slots = project_slots.unwrap_or_else(|| (0..key_cnt).collect());
  if right_slots.iter().any(|&slot| slot >= inner_w) {
    return None;
  }
  let clean_inner = rebuild_inner(plan, inner_base, &local_li, counts)?;
  Some((clean_inner, right_slots, corr_li, inner_w))
}

/// Whether `map` (or identity `0..key_cnt` when `None`) covers every slot in
/// `0..required_cnt`.
fn covers_all_cols(map: Option<&[usize]>, key_cnt: usize, required_cnt: usize) -> bool {
  if required_cnt == 0 {
    return false;
  }
  match map {
    None => key_cnt >= required_cnt,
    Some(slots) => {
      if slots.len() < required_cnt {
        return false;
      }
      if required_cnt <= 64 {
        let mut mask = 0_u64;
        for &slot in slots {
          if slot < required_cnt {
            mask |= 1_u64 << slot;
          }
        }
        let target = if required_cnt == 64 {
          u64::MAX
        } else {
          (1_u64 << required_cnt) - 1
        };
        return mask == target;
      }
      let mut seen = vec![false; required_cnt];
      let mut covered = 0_usize;
      for &slot in slots {
        if let Some(flag) = seen.get_mut(slot)
          && !*flag
        {
          *flag = true;
          covered += 1;
        }
      }
      covered == required_cnt
    }
  }
}

/// Whether the subquery output rows are unique on all compared key columns.
fn subquery_key_unique(plan: &PlanIr, root: PlanId, key_cnt: usize) -> bool {
  let mut cur = root;
  let mut map: Option<Vec<usize>> = None;
  for _ in 0..64 {
    match plan.node(cur) {
      Some(
        PlanNode::Filter { input, .. }
        | PlanNode::Sort { input, .. }
        | PlanNode::Limit { input, .. },
      ) => cur = *input,
      Some(PlanNode::Project { input, item_li }) => {
        let Some(items) = plan
          .project_item_li
          .get(item_li.start as usize..item_li.end as usize)
        else {
          return false;
        };
        let mut slots = Vec::with_capacity(key_cnt);
        match &map {
          None => {
            if items.len() != key_cnt {
              return false;
            }
            for item in items {
              let Some(ExprNode::Column(slot)) = plan.expr_node_li.get(item.expr.index()) else {
                return false;
              };
              let Ok(slot) = usize::try_from(*slot) else {
                return false;
              };
              slots.push(slot);
            }
          }
          Some(prev) => {
            for &out_slot in prev {
              let Some(item) = items.get(out_slot) else {
                return false;
              };
              let Some(ExprNode::Column(slot)) = plan.expr_node_li.get(item.expr.index()) else {
                return false;
              };
              let Ok(slot) = usize::try_from(*slot) else {
                return false;
              };
              slots.push(slot);
            }
          }
        }
        map = Some(slots);
        cur = *input;
      }
      Some(PlanNode::Distinct { input, on_li }) => {
        if on_li.start != on_li.end {
          return false;
        }
        let Some(distinct_w) = compute_plan_width(plan, *input) else {
          return false;
        };
        return covers_all_cols(map.as_deref(), key_cnt, distinct_w);
      }
      Some(PlanNode::Aggregate(agg)) => {
        if !agg.grouping_set_li.is_empty() {
          return false;
        }
        let group_cnt = (agg.group_li.end - agg.group_li.start) as usize;
        return covers_all_cols(map.as_deref(), key_cnt, group_cnt);
      }
      _ => return false,
    }
  }
  false
}

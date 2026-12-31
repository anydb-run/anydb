//! Predicate placement helpers for join-component reordering.

use anydb_expr::{ExprId, ExprNode};
use ihash::{HashSet, HashSetExt};

use super::LeafInfo;
use crate::{
  ir::{PlanRef, Slot},
  opt::expr_util::visit_expr,
};

pub(super) fn expr_has_subquery(plan: &PlanRef<'_>, root: ExprId) -> bool {
  let mut found = false;
  visit_expr(plan, root, &mut |_, node| {
    if let ExprNode::Param(slot) = node
      && matches!(
        plan.slot_li.get(*slot as usize),
        Some(Slot::Subquery(_) | Slot::OuterRef(_))
      )
    {
      found = true;
    }
  });
  found
}

pub(super) fn expr_must_stay_above(plan: &PlanRef<'_>, root: ExprId) -> bool {
  let mut stay = false;
  visit_expr(plan, root, &mut |_, node| {
    if stay {
      return;
    }
    match node {
      ExprNode::Param(slot) => match plan.slot_li.get(*slot as usize) {
        Some(Slot::OuterRef(_)) => stay = true,
        // Correlated subqueries read an enclosing row through `OuterRef`
        // slots, so moving them below a join would change that row. Without
        // any `OuterRef` in the plan an `IN` subquery depends only on its
        // explicit left operands and can be pushed onto their leaf.
        Some(Slot::Subquery(_)) if plan_has_outer_ref(plan) => stay = true,
        _ => {}
      },
      ExprNode::FuncCall { id: func_id, .. } if func_id.is_volatile() => stay = true,
      _ => {}
    }
  });
  stay
}

pub(super) fn build_leaf_combined_map(
  leaf_li: &[LeafInfo],
  total_width: usize,
) -> Option<Vec<u32>> {
  let mut out: Vec<u32> = (0..total_width)
    .map(|slot| u32::try_from(slot).ok())
    .collect::<Option<Vec<u32>>>()?;
  for leaf in leaf_li {
    if leaf.slot_map.is_empty() {
      continue;
    }
    for slot in 0..leaf.width {
      if let (Some(&mapped), Some(dst)) =
        (leaf.slot_map.get(slot), out.get_mut(leaf.orig_off + slot))
      {
        *dst = u32::try_from(leaf.orig_off).ok()?.checked_add(mapped)?;
      }
    }
  }
  Some(out)
}

fn plan_has_outer_ref(plan: &PlanRef<'_>) -> bool {
  plan
    .slot_li
    .iter()
    .any(|slot| matches!(slot, Slot::OuterRef(_)))
}

pub(super) fn expr_leaf_set(plan: &PlanRef<'_>, root: ExprId, leaf_li: &[LeafInfo]) -> Vec<usize> {
  let mut set: Vec<usize> = Vec::new();
  let mut stack = vec![root];
  let mut seen_slot = HashSet::new();
  while let Some(expr) = stack.pop() {
    visit_expr(plan, expr, &mut |_, node| match node {
      ExprNode::Column(slot) => {
        let pos = *slot as usize;
        if let Some(leaf_idx) = leaf_li
          .iter()
          .position(|l| pos >= l.orig_off && pos < l.orig_off + l.width)
          && !set.contains(&leaf_idx)
        {
          set.push(leaf_idx);
        }
      }
      ExprNode::Param(slot) => {
        if let Some(Slot::Subquery(reference)) = plan.slot_li.get(*slot as usize)
          && seen_slot.insert(*slot)
          && let Some(left_li) = plan.expr.arg_slice(reference.left_li.clone())
        {
          stack.extend_from_slice(left_li);
        }
      }
      _ => {}
    });
  }
  set.sort_unstable();
  set
}

//! Quantified-array normalization, plan usage counting, and post-order walk
//! for logical subquery decorrelation.

use anydb_expr::{ExprId, ExprNode, FuncId};
use anydb_spi_type::SqlType;

use super::expr::{extract_int_const, unwrap_array_subquery_slot, visit_node_exprs};
use crate::{
  ir::{ExprTy, PlanId, PlanIr, PlanNode, Slot, SubqueryKind, SubqueryRef},
  opt::expr_util::visit_expr,
};

pub(super) struct UsageCounts {
  pub(super) slot_use_cnt: Vec<u32>,
  pub(super) subplan_use_cnt: Vec<u32>,
  pub(super) parent_cnt: Vec<u32>,
  pub(super) side_root_flag: Vec<bool>,
}

impl UsageCounts {
  pub(super) fn build(plan: &PlanIr) -> Self {
    let mut slot_use_cnt = vec![0u32; plan.slot_li.len()];
    for node in &plan.expr_node_li {
      if let ExprNode::Param(slot) = node
        && let Some(cnt) = slot_use_cnt.get_mut(*slot as usize)
      {
        *cnt = cnt.saturating_add(1);
      }
    }
    let mut subplan_use_cnt = vec![0u32; plan.node_li.len()];
    for slot in &plan.slot_li {
      if let Slot::Subquery(r) = slot
        && let Some(cnt) = subplan_use_cnt.get_mut(r.plan.index())
      {
        *cnt = cnt.saturating_add(1);
      }
    }
    let mut parent_cnt = vec![0u32; plan.node_li.len()];
    for node in &plan.node_li {
      visit_children(node, |c| {
        if let Some(cnt) = parent_cnt.get_mut(c.index()) {
          *cnt = cnt.saturating_add(1);
        }
      });
    }
    let mut side_root_flag = vec![false; plan.node_li.len()];
    let mut mark = |id: PlanId| {
      if let Some(f) = side_root_flag.get_mut(id.index()) {
        *f = true;
      }
    };
    for &(u, r) in &plan.recursive_cte_li {
      mark(u);
      mark(r);
    }
    for &(d, _) in &plan.dml_cte_li {
      mark(d);
    }
    for cte in &plan.cte_li {
      mark(cte.body);
    }
    for &(c, _) in &plan.sequence_li {
      mark(c);
    }
    for &(c, _) in &plan.hierarchy_li {
      mark(c);
    }
    Self {
      slot_use_cnt,
      subplan_use_cnt,
      parent_cnt,
      side_root_flag,
    }
  }

  #[inline]
  pub(super) fn unique_subquery(&self, slot: u32, sub: PlanId) -> bool {
    self.slot_use_cnt.get(slot as usize).copied().unwrap_or(0) == 1
      && self.subplan_use_cnt.get(sub.index()).copied().unwrap_or(0) == 1
      && !self
        .side_root_flag
        .get(sub.index())
        .copied()
        .unwrap_or(true)
  }

  #[inline]
  pub(super) fn is_shared(&self, id: PlanId) -> bool {
    self.parent_cnt.get(id.index()).copied().unwrap_or(0) > 1
      || self
        .side_root_flag
        .get(id.index())
        .copied()
        .unwrap_or(false)
  }
}

pub(super) fn visit_children(node: &PlanNode, mut f: impl FnMut(PlanId)) {
  match node {
    PlanNode::Filter { input, .. }
    | PlanNode::Project { input, .. }
    | PlanNode::Sort { input, .. }
    | PlanNode::Limit { input, .. }
    | PlanNode::Distinct { input, .. }
    | PlanNode::Lateral { input, .. }
    | PlanNode::CteRef(input) => f(*input),
    PlanNode::Aggregate(a) => f(a.input),
    PlanNode::Window(w) => f(w.input),
    PlanNode::Join(j) => {
      f(j.left);
      f(j.right);
    }
    PlanNode::SetOp { left, right, .. } => {
      f(*left);
      f(*right);
    }
    _ => {}
  }
}

pub(super) fn normalize_quantified_arrays(plan: &mut PlanIr) -> bool {
  if plan.expr_node_li.is_empty() || plan.slot_li.is_empty() {
    return false;
  }
  let mut slot_use_cnt = vec![0u32; plan.slot_li.len()];
  for node in &plan.expr_node_li {
    if let ExprNode::Param(s) = node
      && let Some(cnt) = slot_use_cnt.get_mut(*s as usize)
    {
      *cnt = cnt.saturating_add(1);
    }
  }
  let mut subplan_use_cnt = vec![0u32; plan.node_li.len()];
  for slot in &plan.slot_li {
    if let Slot::Subquery(r) = slot
      && let Some(cnt) = subplan_use_cnt.get_mut(r.plan.index())
    {
      *cnt = cnt.saturating_add(1);
    }
  }
  let orig_len = plan.expr_node_li.len();
  let mut changed = false;
  for expr_idx in 0..orig_len {
    let Some(ExprNode::FuncCall { id, arg_li }) = plan.expr_node_li.get(expr_idx).cloned() else {
      continue;
    };
    let all = match id {
      FuncId::ArrayAnyOp => false,
      FuncId::ArrayAllOp => true,
      _ => continue,
    };
    let Some(args) = plan
      .expr_arg_li
      .get(arg_li.start as usize..arg_li.end as usize)
      .filter(|s| s.len() == 3)
      .map(<[ExprId]>::to_vec)
    else {
      continue;
    };
    let Some(op_code) = extract_int_const(plan, args[2]).filter(|c| (0..=13).contains(c)) else {
      continue;
    };
    let Some((sub_slot, cast_ty)) = unwrap_array_subquery_slot(plan, args[1]) else {
      continue;
    };
    let Some(Slot::Subquery(sub_ref)) = plan.slot_li.get(sub_slot as usize).cloned() else {
      continue;
    };
    if sub_ref.kind != SubqueryKind::Array
      || slot_use_cnt.get(sub_slot as usize).copied().unwrap_or(0) != 1
      || subplan_use_cnt
        .get(sub_ref.plan.index())
        .copied()
        .unwrap_or(0)
        != 1
    {
      continue;
    }
    let Ok(left_start) = u32::try_from(plan.expr_arg_li.len()) else {
      continue;
    };
    plan.expr_arg_li.push(args[0]);
    let Ok(left_end) = u32::try_from(plan.expr_arg_li.len()) else {
      continue;
    };
    let elem_ty = cast_ty.unwrap_or(sub_ref.elem_ty);
    if op_code == 1 && all {
      plan.slot_li[sub_slot as usize] = Slot::Subquery(SubqueryRef {
        plan: sub_ref.plan,
        kind: SubqueryKind::In,
        left_li: left_start..left_end,
        elem_ty,
      });
      let Ok(in_expr) = plan.push_expr(
        ExprNode::Param(sub_slot),
        ExprTy {
          sql_type: SqlType::Bool,
          nullable: true,
        },
      ) else {
        continue;
      };
      plan.expr_node_li[expr_idx] = ExprNode::Not(in_expr);
    } else {
      let kind = if op_code == 0 && !all {
        SubqueryKind::In
      } else {
        SubqueryKind::Quantified { op_code, all }
      };
      plan.slot_li[sub_slot as usize] = Slot::Subquery(SubqueryRef {
        plan: sub_ref.plan,
        kind,
        left_li: left_start..left_end,
        elem_ty,
      });
      plan.expr_node_li[expr_idx] = ExprNode::Param(sub_slot);
    }
    changed = true;
  }
  changed
}

pub(super) fn build_postorder(plan: &PlanIr, counts: &UsageCounts) -> Vec<PlanId> {
  let n = plan.node_li.len();
  let (mut state, mut order, mut stack) = (vec![0u8; n], Vec::with_capacity(n), Vec::new());
  let mut seeds = vec![plan.root];
  for cte in &plan.cte_li {
    seeds.push(cte.body);
  }
  for &(dml_root, _) in &plan.dml_cte_li {
    seeds.push(dml_root);
  }
  for seed in seeds {
    if seed.index() >= n {
      continue;
    }
    stack.push((seed, false));
    while let Some((id, done)) = stack.pop() {
      let idx = id.index();
      if idx >= n {
        continue;
      }
      if done {
        if state[idx] == 1 {
          state[idx] = 2;
          order.push(id);
        }
        continue;
      }
      if state[idx] != 0 {
        continue;
      }
      state[idx] = 1;
      stack.push((id, true));
      let Some(node) = plan.node(id) else { continue };
      if counts.side_root_flag.get(idx).copied().unwrap_or(false)
        && plan.recursive_cte_ref(id).is_some()
      {
        continue;
      }
      visit_children(node, |c| {
        if c.index() < n && state[c.index()] == 0 {
          stack.push((c, false));
        }
      });
      visit_node_exprs(plan, node, |e| {
        visit_expr(&plan.as_ref(), e, &mut |_, en| {
          if let ExprNode::Param(s) = en
            && let Some(Slot::Subquery(r)) = plan.slot_li.get(*s as usize)
            && r.plan.index() < n
            && state[r.plan.index()] == 0
          {
            stack.push((r.plan, false));
          }
        });
      });
    }
  }
  order
}

//! Logical subquery decorrelation solver over [`PlanIr`].
//!
//! Single post-order `O(V + E)` pass (`O(V)` space):
//! 1. Normalizes `ArrayAnyOp`/`ArrayAllOp` over `SubqueryKind::Array` into
//!    `In`, `NOT(In)`, or `Quantified`.
//! 2. Lowers correlated `EXISTS` / `NOT EXISTS` conjuncts in `Filter` nodes
//!    into `JoinKind::Semi` / `JoinKind::AntiSemi` joins after stripping
//!    `Limit`/`Sort`/`Project`/`Filter` wrappers so nested subqueries
//!    (`depth >= 2`) decorrelate bottom-up and enter join reordering.
//! 3. Lowers correlated scalar aggregate subqueries (`COUNT`/`SUM`/`MIN`/`MAX`/`AVG`)
//!    with equality-only correlation into `JoinKind::Left` over a grouped
//!    `Aggregate`, rewriting empty-group `COUNT` to `COALESCE(cnt, 0)`.
//! 4. Lowers [`SubqueryKind::In`] predicates into `JoinKind::Semi`, promoting
//!    key-unique grouped subqueries to `JoinKind::Inner` so join reordering sees
//!    them.

use core::ops::Range;

use anydb_base::SqlType;
use anydb_expr::{ExprId, ExprNode, FuncId};
use anydb_sql_ir::JoinKind;

mod expr;
mod in_subquery;
mod scalar_agg;

use expr::{
  and_expr_li, compute_plan_width, expr_drop_safe, expr_has_subquery, expr_max_outer_depth,
  extract_int_const, inner_subtree_clean, remap_corr_expr, rewrite_expr,
  unwrap_array_subquery_slot, visit_node_exprs,
};
use in_subquery::{lower_in_to_join, match_in_conjunct};
use scalar_agg::lower_scalar_agg;

use crate::{
  ir::{
    BoundValue, ExprTy, JoinNode, PlanId, PlanIr, PlanNode, ProjectItem, Slot, SubqueryKind,
    SubqueryRef,
  },
  opt::splitter::{conjunct_li, visit_expr},
};

/// Single-pass `O(V + E)` logical subquery decorrelation solver.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DecorrelateSolver;

impl DecorrelateSolver {
  /// Runs quantified-array normalization and apply-to-join decorrelation.
  pub fn optimize(plan: &mut PlanIr) -> bool {
    if plan.node_li.is_empty() && plan.expr_node_li.is_empty() {
      return false;
    }
    let mut changed = normalize_quantified_arrays(plan);
    changed |= decorrelate_plan_nodes(plan);
    changed
  }
}

/// Entry point invoked by the optimizer pipeline.
pub fn decorrelate_subqueries(plan: &mut PlanIr) -> bool {
  DecorrelateSolver::optimize(plan)
}

struct UsageCounts {
  slot_use_cnt: Vec<u32>,
  subplan_use_cnt: Vec<u32>,
  parent_cnt: Vec<u32>,
  side_root_flag: Vec<bool>,
}

impl UsageCounts {
  fn build(plan: &PlanIr) -> Self {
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
  fn unique_subquery(&self, slot: u32, sub: PlanId) -> bool {
    self.slot_use_cnt.get(slot as usize).copied().unwrap_or(0) == 1
      && self.subplan_use_cnt.get(sub.index()).copied().unwrap_or(0) == 1
      && !self
        .side_root_flag
        .get(sub.index())
        .copied()
        .unwrap_or(true)
  }

  #[inline]
  fn is_shared(&self, id: PlanId) -> bool {
    self.parent_cnt.get(id.index()).copied().unwrap_or(0) > 1
      || self
        .side_root_flag
        .get(id.index())
        .copied()
        .unwrap_or(false)
  }
}

fn visit_children(node: &PlanNode, mut f: impl FnMut(PlanId)) {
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

fn normalize_quantified_arrays(plan: &mut PlanIr) -> bool {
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

fn build_postorder(plan: &PlanIr, counts: &UsageCounts) -> Vec<PlanId> {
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

fn decorrelate_plan_nodes(plan: &mut PlanIr) -> bool {
  let has_sub = plan.slot_li.iter().any(|s| {
    matches!(
      s,
      Slot::Subquery(r)
        if matches!(
          r.kind,
          SubqueryKind::Exists | SubqueryKind::Scalar | SubqueryKind::In
        )
    )
  });
  if plan.node_li.is_empty() || !has_sub {
    return false;
  }
  let counts = UsageCounts::build(plan);
  let postorder = build_postorder(plan, &counts);
  let mut changed = false;
  for id in postorder {
    if counts
      .side_root_flag
      .get(id.index())
      .copied()
      .unwrap_or(false)
    {
      continue;
    }
    match plan.node(id).cloned() {
      Some(PlanNode::Filter { input, pred }) => {
        changed |= try_decorrelate_filter(plan, id, input, pred, &counts)
      }
      Some(PlanNode::Project { input, item_li }) => {
        changed |= try_decorrelate_project(plan, id, input, item_li, &counts)
      }
      _ => {}
    }
  }
  changed
}

fn try_decorrelate_filter(
  plan: &mut PlanIr,
  filter_id: PlanId,
  input: PlanId,
  pred: ExprId,
  counts: &UsageCounts,
) -> bool {
  let Some(orig_w) = compute_plan_width(plan, input) else {
    return false;
  };
  let conj_vec = conjunct_li(&plan.as_ref(), pred);
  let (mut base_li, mut sub_li) = (Vec::new(), Vec::new());
  for c in conj_vec {
    if expr_has_subquery(plan, c) || expr_max_outer_depth(plan, c) > 0 {
      sub_li.push(c);
    } else {
      base_li.push(c);
    }
  }
  if sub_li.is_empty() {
    return false;
  }
  // Keep non-subquery WHERE conjuncts (e.g. Bpchar casts) directly on input.
  let mut cur_in = if base_li.is_empty() {
    input
  } else {
    let target = if let Some(PlanNode::Filter {
      input: inner,
      pred: inner_pred,
    }) = plan.node(input).cloned()
    {
      base_li.insert(0, inner_pred);
      inner
    } else {
      input
    };
    let Some(p) = and_expr_li(plan, &base_li) else {
      return false;
    };
    let Ok(id) = plan.push_node(PlanNode::Filter {
      input: target,
      pred: p,
    }) else {
      return false;
    };
    id
  };
  let (mut cur_w, mut widened, mut changed) = (orig_w, false, false);
  let mut kept_li = Vec::with_capacity(sub_li.len());
  for conj in sub_li {
    if let Some((slot, sub_ref)) = match_in_conjunct(plan, conj)
      && counts.unique_subquery(slot, sub_ref.plan)
      && let Some((join_id, extra_w)) = lower_in_to_join(
        plan,
        JoinTarget {
          left: cur_in,
          orig_w,
          cur_w,
        },
        &sub_ref,
        counts,
      )
    {
      if let Some(e) = plan.slot_li.get_mut(slot as usize) {
        *e = Slot::Literal(BoundValue::Text(String::new()));
      }
      cur_in = join_id;
      cur_w = cur_w.saturating_add(extra_w);
      widened |= extra_w > 0;
      changed = true;
      continue;
    }
    if let Some((slot, sub_ref, kind)) = match_exists_conjunct(plan, conj)
      && counts.unique_subquery(slot, sub_ref.plan)
      && let Some(join_id) = lower_exists_to_join(
        plan,
        JoinTarget {
          left: cur_in,
          orig_w,
          cur_w,
        },
        &sub_ref,
        kind,
        counts,
      )
    {
      if let Some(e) = plan.slot_li.get_mut(slot as usize) {
        *e = Slot::Literal(BoundValue::Text(String::new()));
      }
      cur_in = join_id;
      changed = true;
      continue;
    }
    if let Some((next_in, next_w, next_conj)) =
      try_rewrite_scalar_aggs(plan, cur_in, orig_w, cur_w, conj, counts)
    {
      cur_in = next_in;
      cur_w = next_w;
      widened = true;
      kept_li.push(next_conj);
      changed = true;
      continue;
    }
    kept_li.push(conj);
  }
  if !changed {
    return false;
  }
  if kept_li.is_empty() && !widened {
    let Some(join_node) = plan.node(cur_in).cloned() else {
      return false;
    };
    let Some(slot) = plan.node_mut(filter_id) else {
      return false;
    };
    *slot = join_node;
    return true;
  }
  if !widened {
    let Some(new_pred) = and_expr_li(plan, &kept_li) else {
      return false;
    };
    let Some(slot) = plan.node_mut(filter_id) else {
      return false;
    };
    *slot = PlanNode::Filter {
      input: cur_in,
      pred: new_pred,
    };
    return true;
  }
  let inner_filter = if kept_li.is_empty() {
    cur_in
  } else {
    let Some(new_pred) = and_expr_li(plan, &kept_li) else {
      return false;
    };
    let Ok(inner_filter) = plan.push_node(PlanNode::Filter {
      input: cur_in,
      pred: new_pred,
    }) else {
      return false;
    };
    inner_filter
  };
  let Ok(item_start) = u32::try_from(plan.project_item_li.len()) else {
    return false;
  };
  for col in 0..orig_w {
    let Ok(c) = u32::try_from(col) else {
      return false;
    };
    let Ok(expr) = plan.push_expr(ExprNode::Column(c), ExprTy::UNKNOWN) else {
      return false;
    };
    plan.project_item_li.push(ProjectItem { expr, name_id: 0 });
  }
  let Ok(item_end) = u32::try_from(plan.project_item_li.len()) else {
    return false;
  };
  let Some(slot) = plan.node_mut(filter_id) else {
    return false;
  };
  *slot = PlanNode::Project {
    input: inner_filter,
    item_li: item_start..item_end,
  };
  true
}

fn try_decorrelate_project(
  plan: &mut PlanIr,
  proj_id: PlanId,
  input: PlanId,
  item_li: Range<u32>,
  counts: &UsageCounts,
) -> bool {
  if matches!(
    plan.node(input),
    Some(PlanNode::Aggregate(_) | PlanNode::Window(_))
  ) {
    return false;
  }
  let Some(orig_w) = compute_plan_width(plan, input) else {
    return false;
  };
  let Some(mut items) = plan
    .project_item_li
    .get(item_li.start as usize..item_li.end as usize)
    .map(<[_]>::to_vec)
  else {
    return false;
  };
  let (mut cur_in, mut cur_w, mut changed) = (input, orig_w, false);
  for item in &mut items {
    if let Some((next_in, next_w, next_e)) =
      try_rewrite_scalar_aggs(plan, cur_in, orig_w, cur_w, item.expr, counts)
    {
      cur_in = next_in;
      cur_w = next_w;
      item.expr = next_e;
      changed = true;
    }
  }
  if !changed {
    return false;
  }
  let Ok(start) = u32::try_from(plan.project_item_li.len()) else {
    return false;
  };
  plan.project_item_li.extend(items);
  let Ok(end) = u32::try_from(plan.project_item_li.len()) else {
    return false;
  };
  let Some(slot) = plan.node_mut(proj_id) else {
    return false;
  };
  *slot = PlanNode::Project {
    input: cur_in,
    item_li: start..end,
  };
  true
}

fn match_exists_conjunct(plan: &PlanIr, expr: ExprId) -> Option<(u32, SubqueryRef, JoinKind)> {
  let (slot, kind) = match plan.expr_node_li.get(expr.index())? {
    ExprNode::Param(s) => (*s, JoinKind::Semi),
    ExprNode::Not(inner) => match plan.expr_node_li.get(inner.index())? {
      ExprNode::Param(s) => (*s, JoinKind::AntiSemi),
      _ => return None,
    },
    _ => return None,
  };
  match plan.slot_li.get(slot as usize)? {
    Slot::Subquery(r) if r.kind == SubqueryKind::Exists => Some((slot, r.clone(), kind)),
    _ => None,
  }
}

struct JoinTarget {
  left: PlanId,
  orig_w: usize,
  cur_w: usize,
}

type StrippedFilters = (PlanId, Vec<ExprId>, Vec<ExprId>);

fn lower_exists_to_join(
  plan: &mut PlanIr,
  target: JoinTarget,
  sub_ref: &SubqueryRef,
  join_kind: JoinKind,
  counts: &UsageCounts,
) -> Option<PlanId> {
  let JoinTarget {
    left,
    orig_w,
    cur_w,
  } = target;
  let mut cur = sub_ref.plan;
  loop {
    match plan.node(cur)?.clone() {
      PlanNode::Limit {
        input,
        limit,
        offset,
        ties,
      } => {
        if offset.is_some() || ties.is_some() {
          return None;
        }
        if let Some(e) = limit
          && !extract_int_const(plan, e).is_some_and(|v| v > 0)
        {
          return None;
        }
        cur = input;
      }
      PlanNode::Sort { input, .. } => cur = input,
      _ => break,
    }
  }
  if let PlanNode::Project { input, item_li } = plan.node(cur)?.clone() {
    for item in plan
      .project_item_li
      .get(item_li.start as usize..item_li.end as usize)?
    {
      if plan
        .expr_set_returning_li
        .get(item.expr.index())
        .copied()
        .unwrap_or(false)
        || expr_max_outer_depth(plan, item.expr) > 0
        || expr_has_subquery(plan, item.expr)
        || !expr_drop_safe(plan, item.expr)
      {
        return None;
      }
    }
    cur = input;
  }
  let (inner_base, local_li, corr_li) = strip_inner_filters(plan, cur)?;
  if corr_li.is_empty() || !inner_subtree_clean(plan, inner_base, true) {
    return None;
  }
  for &p in &corr_li {
    if expr_has_subquery(plan, p) || expr_max_outer_depth(plan, p) != 1 {
      return None;
    }
  }
  let inner_w = compute_plan_width(plan, inner_base)?;
  let clean_inner = rebuild_inner(plan, inner_base, &local_li, counts)?;
  let mut remapped = Vec::with_capacity(corr_li.len());
  for p in corr_li {
    remapped.push(remap_corr_expr(plan, p, orig_w, cur_w, inner_w)?);
  }
  let on = and_expr_li(plan, &remapped)?;
  plan
    .push_node(PlanNode::Join(JoinNode {
      kind: join_kind,
      left,
      right: clean_inner,
      on: Some(on),
    }))
    .ok()
}

fn try_rewrite_scalar_aggs(
  plan: &mut PlanIr,
  mut cur_in: PlanId,
  orig_w: usize,
  mut cur_w: usize,
  root_expr: ExprId,
  counts: &UsageCounts,
) -> Option<(PlanId, usize, ExprId)> {
  let mut cands: Vec<(u32, SubqueryRef)> = Vec::new();
  visit_expr(&plan.as_ref(), root_expr, &mut |_, en| {
    if let ExprNode::Param(slot) = en
      && let Some(Slot::Subquery(r)) = plan.slot_li.get(*slot as usize)
      && r.kind == SubqueryKind::Scalar
      && counts.unique_subquery(*slot, r.plan)
      && !cands.iter().any(|(s, _)| s == slot)
    {
      cands.push((*slot, r.clone()));
    }
  });
  let mut repl_li = Vec::new();
  for (slot, sub_ref) in cands {
    if let Some((next_in, next_w, repl)) =
      lower_scalar_agg(plan, cur_in, orig_w, cur_w, &sub_ref, counts)
    {
      cur_in = next_in;
      cur_w = next_w;
      repl_li.push((slot, repl));
    }
  }
  if repl_li.is_empty() {
    return None;
  }
  let new_e = rewrite_expr(plan, root_expr, &|_, en, _| match en {
    ExprNode::Param(s) => repl_li.iter().find(|&&(k, _)| k == *s).map(|&(_, v)| v),
    _ => None,
  })?;
  for &(slot, _) in &repl_li {
    if let Some(e) = plan.slot_li.get_mut(slot as usize) {
      *e = Slot::Literal(BoundValue::Text(String::new()));
    }
  }
  Some((cur_in, cur_w, new_e))
}

fn strip_inner_filters(plan: &PlanIr, start: PlanId) -> Option<StrippedFilters> {
  let (mut cur, mut raw_li) = (start, Vec::new());
  while let Some(PlanNode::Filter { input, pred }) = plan.node(cur) {
    raw_li.push(*pred);
    cur = *input;
  }
  match plan.node(cur)? {
    PlanNode::Scan(s) => raw_li.extend(s.filter),
    PlanNode::IndexScan(s) => raw_li.extend(s.filter),
    _ => {}
  }
  let (mut local_li, mut corr_li) = (Vec::new(), Vec::new());
  for pred in raw_li {
    for conj in conjunct_li(&plan.as_ref(), pred) {
      if expr_max_outer_depth(plan, conj) > 0 {
        corr_li.push(conj);
      } else {
        local_li.push(conj);
      }
    }
  }
  Some((cur, local_li, corr_li))
}

fn rebuild_inner(
  plan: &mut PlanIr,
  base: PlanId,
  local_li: &[ExprId],
  counts: &UsageCounts,
) -> Option<PlanId> {
  let local_filter = (!local_li.is_empty())
    .then(|| and_expr_li(plan, local_li))
    .flatten();
  if !local_li.is_empty() && local_filter.is_none() {
    return None;
  }
  let shared = counts.is_shared(base);
  match plan.node(base)?.clone() {
    PlanNode::Scan(mut s) => {
      if s.filter == local_filter {
        return Some(base);
      }
      s.filter = local_filter;
      if shared {
        plan.push_node(PlanNode::Scan(s)).ok()
      } else {
        *plan.node_mut(base)? = PlanNode::Scan(s);
        Some(base)
      }
    }
    PlanNode::IndexScan(mut s) => {
      if s.filter == local_filter {
        return Some(base);
      }
      s.filter = local_filter;
      if shared {
        plan.push_node(PlanNode::IndexScan(s)).ok()
      } else {
        *plan.node_mut(base)? = PlanNode::IndexScan(s);
        Some(base)
      }
    }
    _ => match local_filter {
      Some(pred) => plan.push_node(PlanNode::Filter { input: base, pred }).ok(),
      None => Some(base),
    },
  }
}

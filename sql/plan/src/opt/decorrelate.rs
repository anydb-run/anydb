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

use core::ops::Range;

use anydb_base::SqlType;
use anydb_expr::{BinaryOp, ExprId, ExprNode, FuncId};
use anydb_sql_ir::JoinKind;

use crate::{
  ir::{
    AggFunc, AggregateNode, BoundValue, ExprTy, JoinNode, PlanId, PlanIr, PlanNode, ProjectItem,
    Slot, SubqueryKind, SubqueryRef,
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
    for &(u, r) in &plan.recursive_cte_li { mark(u); mark(r); }
    for &(d, _) in &plan.dml_cte_li { mark(d); }
    for cte in &plan.cte_li { mark(cte.body); }
    for &(c, _) in &plan.sequence_li { mark(c); }
    for &(c, _) in &plan.hierarchy_li { mark(c); }
    Self { slot_use_cnt, subplan_use_cnt, parent_cnt, side_root_flag }
  }

  #[inline]
  fn unique_subquery(&self, slot: u32, sub: PlanId) -> bool {
    self.slot_use_cnt.get(slot as usize).copied().unwrap_or(0) == 1
      && self.subplan_use_cnt.get(sub.index()).copied().unwrap_or(0) == 1
      && !self.side_root_flag.get(sub.index()).copied().unwrap_or(true)
  }

  #[inline]
  fn is_shared(&self, id: PlanId) -> bool {
    self.parent_cnt.get(id.index()).copied().unwrap_or(0) > 1
      || self.side_root_flag.get(id.index()).copied().unwrap_or(false)
  }
}

fn visit_children(node: &PlanNode, mut f: impl FnMut(PlanId)) {
  match node {
    PlanNode::Filter { input, .. } | PlanNode::Project { input, .. }
    | PlanNode::Sort { input, .. } | PlanNode::Limit { input, .. }
    | PlanNode::Distinct { input, .. } | PlanNode::Lateral { input, .. }
    | PlanNode::CteRef(input) => f(*input),
    PlanNode::Aggregate(a) => f(a.input),
    PlanNode::Window(w) => f(w.input),
    PlanNode::Join(j) => { f(j.left); f(j.right); }
    PlanNode::SetOp { left, right, .. } => { f(*left); f(*right); }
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
    let all = match id { FuncId::ArrayAnyOp => false, FuncId::ArrayAllOp => true, _ => continue };
    let Some(args) = plan.expr_arg_li.get(arg_li.start as usize..arg_li.end as usize)
      .filter(|s| s.len() == 3).map(<[ExprId]>::to_vec) else { continue };
    let Some(op_code) = extract_int_const(plan, args[2]).filter(|c| (0..=13).contains(c)) else { continue };
    let Some((sub_slot, cast_ty)) = unwrap_array_subquery_slot(plan, args[1]) else { continue };
    let Some(Slot::Subquery(sub_ref)) = plan.slot_li.get(sub_slot as usize).cloned() else { continue };
    if sub_ref.kind != SubqueryKind::Array
      || slot_use_cnt.get(sub_slot as usize).copied().unwrap_or(0) != 1
      || subplan_use_cnt.get(sub_ref.plan.index()).copied().unwrap_or(0) != 1
    {
      continue;
    }
    let Ok(left_start) = u32::try_from(plan.expr_arg_li.len()) else { continue };
    plan.expr_arg_li.push(args[0]);
    let Ok(left_end) = u32::try_from(plan.expr_arg_li.len()) else { continue };
    let elem_ty = cast_ty.unwrap_or(sub_ref.elem_ty);
    if op_code == 1 && all {
      plan.slot_li[sub_slot as usize] = Slot::Subquery(SubqueryRef {
        plan: sub_ref.plan, kind: SubqueryKind::In, left_li: left_start..left_end, elem_ty,
      });
      let Ok(in_expr) = plan.push_expr(
        ExprNode::Param(sub_slot), ExprTy { sql_type: SqlType::Bool, nullable: true },
      ) else { continue };
      plan.expr_node_li[expr_idx] = ExprNode::Not(in_expr);
    } else {
      let kind = if op_code == 0 && !all { SubqueryKind::In } else { SubqueryKind::Quantified { op_code, all } };
      plan.slot_li[sub_slot as usize] = Slot::Subquery(SubqueryRef {
        plan: sub_ref.plan, kind, left_li: left_start..left_end, elem_ty,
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
  for cte in &plan.cte_li { seeds.push(cte.body); }
  for &(dml_root, _) in &plan.dml_cte_li { seeds.push(dml_root); }
  for seed in seeds {
    if seed.index() >= n { continue; }
    stack.push((seed, false));
    while let Some((id, done)) = stack.pop() {
      let idx = id.index();
      if idx >= n { continue; }
      if done {
        if state[idx] == 1 { state[idx] = 2; order.push(id); }
        continue;
      }
      if state[idx] != 0 { continue; }
      state[idx] = 1;
      stack.push((id, true));
      let Some(node) = plan.node(id) else { continue };
      if counts.side_root_flag.get(idx).copied().unwrap_or(false) && plan.recursive_cte_ref(id).is_some() {
        continue;
      }
      visit_children(node, |c| if c.index() < n && state[c.index()] == 0 { stack.push((c, false)); });
      visit_node_exprs(plan, node, |e| {
        visit_expr(&plan.as_ref(), e, &mut |_, en| {
          if let ExprNode::Param(s) = en
            && let Some(Slot::Subquery(r)) = plan.slot_li.get(*s as usize)
            && r.plan.index() < n && state[r.plan.index()] == 0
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
    matches!(s, Slot::Subquery(r) if matches!(r.kind, SubqueryKind::Exists | SubqueryKind::Scalar))
  });
  if plan.node_li.is_empty() || !has_sub { return false; }
  let counts = UsageCounts::build(plan);
  let postorder = build_postorder(plan, &counts);
  let mut changed = false;
  for id in postorder {
    if counts.side_root_flag.get(id.index()).copied().unwrap_or(false) { continue; }
    match plan.node(id).cloned() {
      Some(PlanNode::Filter { input, pred }) => changed |= try_decorrelate_filter(plan, id, input, pred, &counts),
      Some(PlanNode::Project { input, item_li }) => changed |= try_decorrelate_project(plan, id, input, item_li, &counts),
      _ => {}
    }
  }
  changed
}

fn try_decorrelate_filter(
  plan: &mut PlanIr, filter_id: PlanId, input: PlanId, pred: ExprId, counts: &UsageCounts,
) -> bool {
  let Some(orig_w) = compute_plan_width(plan, input) else { return false };
  let conj_vec = conjunct_li(&plan.as_ref(), pred);
  let (mut base_li, mut sub_li) = (Vec::new(), Vec::new());
  for c in conj_vec {
    if expr_has_subquery(plan, c) || expr_max_outer_depth(plan, c) > 0 { sub_li.push(c); } else { base_li.push(c); }
  }
  if sub_li.is_empty() { return false; }
  // Keep non-subquery WHERE conjuncts (e.g. Bpchar casts) directly on input.
  let mut cur_in = if base_li.is_empty() { input } else {
    let target = if let Some(PlanNode::Filter { input: inner, pred: inner_pred }) = plan.node(input).cloned() {
      base_li.insert(0, inner_pred); inner
    } else { input };
    let Some(p) = and_expr_li(plan, &base_li) else { return false };
    let Ok(id) = plan.push_node(PlanNode::Filter { input: target, pred: p }) else { return false };
    id
  };
  let (mut cur_w, mut widened, mut changed) = (orig_w, false, false);
  let mut kept_li = Vec::with_capacity(sub_li.len());
  for conj in sub_li {
    if let Some((slot, sub_ref, kind)) = match_exists_conjunct(plan, conj)
      && counts.unique_subquery(slot, sub_ref.plan)
      && let Some(join_id) = lower_exists_to_join(plan, JoinTarget { left: cur_in, orig_w, cur_w }, &sub_ref, kind, counts)
    {
      if let Some(e) = plan.slot_li.get_mut(slot as usize) { *e = Slot::Literal(BoundValue::Text(String::new())); }
      cur_in = join_id; changed = true; continue;
    }
    if let Some((next_in, next_w, next_conj)) = try_rewrite_scalar_aggs(plan, cur_in, orig_w, cur_w, conj, counts) {
      cur_in = next_in; cur_w = next_w; widened = true;
      kept_li.push(next_conj); changed = true; continue;
    }
    kept_li.push(conj);
  }
  if !changed { return false; }
  if kept_li.is_empty() && !widened {
    let Some(join_node) = plan.node(cur_in).cloned() else { return false };
    let Some(slot) = plan.node_mut(filter_id) else { return false };
    *slot = join_node;
    return true;
  }
  let Some(new_pred) = and_expr_li(plan, &kept_li) else { return false };
  if !widened {
    let Some(slot) = plan.node_mut(filter_id) else { return false };
    *slot = PlanNode::Filter { input: cur_in, pred: new_pred };
    return true;
  }
  let Ok(inner_filter) = plan.push_node(PlanNode::Filter { input: cur_in, pred: new_pred }) else { return false };
  let Ok(item_start) = u32::try_from(plan.project_item_li.len()) else { return false };
  for col in 0..orig_w {
    let Ok(c) = u32::try_from(col) else { return false };
    let Ok(expr) = plan.push_expr(ExprNode::Column(c), ExprTy::UNKNOWN) else { return false };
    plan.project_item_li.push(ProjectItem { expr, name_id: 0 });
  }
  let Ok(item_end) = u32::try_from(plan.project_item_li.len()) else { return false };
  let Some(slot) = plan.node_mut(filter_id) else { return false };
  *slot = PlanNode::Project { input: inner_filter, item_li: item_start..item_end };
  true
}

fn try_decorrelate_project(
  plan: &mut PlanIr, proj_id: PlanId, input: PlanId, item_li: Range<u32>, counts: &UsageCounts,
) -> bool {
  if matches!(plan.node(input), Some(PlanNode::Aggregate(_) | PlanNode::Window(_))) { return false; }
  let Some(orig_w) = compute_plan_width(plan, input) else { return false };
  let Some(mut items) = plan.project_item_li.get(item_li.start as usize..item_li.end as usize).map(<[_]>::to_vec)
  else { return false };
  let (mut cur_in, mut cur_w, mut changed) = (input, orig_w, false);
  for item in &mut items {
    if let Some((next_in, next_w, next_e)) = try_rewrite_scalar_aggs(plan, cur_in, orig_w, cur_w, item.expr, counts) {
      cur_in = next_in; cur_w = next_w; item.expr = next_e; changed = true;
    }
  }
  if !changed { return false; }
  let Ok(start) = u32::try_from(plan.project_item_li.len()) else { return false };
  plan.project_item_li.extend(items);
  let Ok(end) = u32::try_from(plan.project_item_li.len()) else { return false };
  let Some(slot) = plan.node_mut(proj_id) else { return false };
  *slot = PlanNode::Project { input: cur_in, item_li: start..end };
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
  plan: &mut PlanIr, target: JoinTarget, sub_ref: &SubqueryRef, join_kind: JoinKind, counts: &UsageCounts,
) -> Option<PlanId> {
  let JoinTarget { left, orig_w, cur_w } = target;
  let mut cur = sub_ref.plan;
  loop {
    match plan.node(cur)?.clone() {
      PlanNode::Limit { input, limit, offset, ties } => {
        if offset.is_some() || ties.is_some() { return None; }
        if let Some(e) = limit && !extract_int_const(plan, e).is_some_and(|v| v > 0) { return None; }
        cur = input;
      }
      PlanNode::Sort { input, .. } => cur = input,
      _ => break,
    }
  }
  if let PlanNode::Project { input, item_li } = plan.node(cur)?.clone() {
    for item in plan.project_item_li.get(item_li.start as usize..item_li.end as usize)? {
      if plan.expr_set_returning_li.get(item.expr.index()).copied().unwrap_or(false)
        || expr_max_outer_depth(plan, item.expr) > 0
        || expr_has_subquery(plan, item.expr)
        || !expr_drop_safe(plan, item.expr)
      { return None; }
    }
    cur = input;
  }
  let (inner_base, local_li, corr_li) = strip_inner_filters(plan, cur)?;
  if corr_li.is_empty() || !inner_subtree_clean(plan, inner_base, true) { return None; }
  for &p in &corr_li {
    if expr_has_subquery(plan, p) || expr_max_outer_depth(plan, p) != 1 { return None; }
  }
  let inner_w = compute_plan_width(plan, inner_base)?;
  let clean_inner = rebuild_inner(plan, inner_base, &local_li, counts)?;
  let mut remapped = Vec::with_capacity(corr_li.len());
  for p in corr_li { remapped.push(remap_corr_expr(plan, p, orig_w, cur_w, inner_w)?); }
  let on = and_expr_li(plan, &remapped)?;
  plan.push_node(PlanNode::Join(JoinNode { kind: join_kind, left, right: clean_inner, on: Some(on) })).ok()
}

fn try_rewrite_scalar_aggs(
  plan: &mut PlanIr, mut cur_in: PlanId, orig_w: usize, mut cur_w: usize,
  root_expr: ExprId, counts: &UsageCounts,
) -> Option<(PlanId, usize, ExprId)> {
  let mut cands: Vec<(u32, SubqueryRef)> = Vec::new();
  visit_expr(&plan.as_ref(), root_expr, &mut |_, en| {
    if let ExprNode::Param(slot) = en
      && let Some(Slot::Subquery(r)) = plan.slot_li.get(*slot as usize)
      && r.kind == SubqueryKind::Scalar && counts.unique_subquery(*slot, r.plan)
      && !cands.iter().any(|(s, _)| s == slot)
    {
      cands.push((*slot, r.clone()));
    }
  });
  let mut repl_li = Vec::new();
  for (slot, sub_ref) in cands {
    if let Some((next_in, next_w, repl)) = lower_scalar_agg(plan, cur_in, orig_w, cur_w, &sub_ref, counts) {
      cur_in = next_in; cur_w = next_w; repl_li.push((slot, repl));
    }
  }
  if repl_li.is_empty() { return None; }
  let new_e = rewrite_expr(plan, root_expr, &|_, en, _| match en {
    ExprNode::Param(s) => repl_li.iter().find(|&&(k, _)| k == *s).map(|&(_, v)| v),
    _ => None,
  })?;
  for &(slot, _) in &repl_li {
    if let Some(e) = plan.slot_li.get_mut(slot as usize) { *e = Slot::Literal(BoundValue::Text(String::new())); }
  }
  Some((cur_in, cur_w, new_e))
}

fn lower_scalar_agg(
  plan: &mut PlanIr, left: PlanId, orig_w: usize, cur_w: usize,
  sub_ref: &SubqueryRef, counts: &UsageCounts,
) -> Option<(PlanId, usize, ExprId)> {
  let mut cur = sub_ref.plan;
  let proj_target = if let PlanNode::Project { input, item_li } = plan.node(cur)?.clone() {
    let [single] = plan.project_item_li.get(item_li.start as usize..item_li.end as usize)? else { return None };
    cur = input; Some(single.expr)
  } else { None };
  let PlanNode::Aggregate(agg) = plan.node(cur)?.clone() else { return None };
  if !agg.group_li.is_empty() || agg.having.is_some() || !agg.grouping_set_li.is_empty() { return None; }
  let agg_refs = plan.agg_ref_li.get(agg.agg_li.start as usize..agg.agg_li.end as usize)?.to_vec();
  if agg_refs.is_empty() { return None; }
  for &item_idx in &agg_refs {
    let item = plan.agg_item_li.get(item_idx as usize)?;
    for opt in [item.arg, item.delim, item.filter] {
      if let Some(e) = opt && (expr_max_outer_depth(plan, e) > 0 || expr_has_subquery(plan, e)) { return None; }
    }
  }
  let agg_pos = match proj_target {
    None if agg_refs.len() == 1 => 0,
    Some(e) => match plan.expr_node_li.get(e.index())? {
      ExprNode::Param(s) => match plan.slot_li.get(*s as usize)? {
        Slot::Aggregate(idx) => agg_refs.iter().position(|&r| r == *idx)?,
        _ => return None,
      },
      ExprNode::Column(c) => usize::try_from(*c).ok().filter(|&p| p < agg_refs.len())?,
      _ => return None,
    },
    None => return None,
  };
  let target_func = plan.agg_item_li.get(agg_refs[agg_pos] as usize)?.func;
  if !matches!(target_func, AggFunc::Count | AggFunc::Sum | AggFunc::Min | AggFunc::Max | AggFunc::Avg) {
    return None;
  }
  let (inner_base, local_li, corr_li) = strip_inner_filters(plan, agg.input)?;
  if corr_li.is_empty() || !inner_subtree_clean(plan, inner_base, true) { return None; }
  let inner_w = compute_plan_width(plan, inner_base)?;
  let (mut group_exprs, mut group_slots, mut eq_pairs) = (Vec::new(), Vec::new(), Vec::new());
  for pred in corr_li {
    if expr_has_subquery(plan, pred) || expr_max_outer_depth(plan, pred) != 1 { return None; }
    let Some(ExprNode::Binary { op: BinaryOp::Eq, left: lhs, right: rhs }) =
      plan.expr_node_li.get(pred.index()).cloned() else { return None };
    let (inner_e, outer_e) = match (expr_max_outer_depth(plan, lhs) > 0, expr_max_outer_depth(plan, rhs) > 0) {
      (false, true) => (lhs, rhs),
      (true, false) => (rhs, lhs),
      _ => return None,
    };
    let Some(ExprNode::Column(slot)) = plan.expr_node_li.get(inner_e.index()) else { return None };
    let slot = *slot;
    if slot as usize >= inner_w { return None; }
    let g_idx = group_slots.iter().position(|&s| s == slot).unwrap_or_else(|| {
      group_slots.push(slot); group_exprs.push(inner_e); group_slots.len() - 1
    });
    eq_pairs.push((g_idx, outer_e));
  }
  let clean_inner = rebuild_inner(plan, inner_base, &local_li, counts)?;
  let group_len = group_exprs.len();
  let g_start = u32::try_from(plan.expr_ref_li.len()).ok()?;
  plan.expr_ref_li.extend(group_exprs);
  let g_end = u32::try_from(plan.expr_ref_li.len()).ok()?;
  let new_agg = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: clean_inner, group_li: g_start..g_end, agg_li: agg.agg_li, having: None, grouping_set_li: Vec::new(),
  }))).ok()?;
  let mut on_li = Vec::with_capacity(eq_pairs.len());
  for (g_idx, outer_e) in eq_pairs {
    let rem_outer = remap_corr_expr(plan, outer_e, orig_w, cur_w, 0)?;
    let r_col = plan.push_expr(ExprNode::Column(u32::try_from(cur_w + g_idx).ok()?), plan.expr_ty(rem_outer)).ok()?;
    on_li.push(plan.push_expr(
      ExprNode::Binary { op: BinaryOp::Eq, left: rem_outer, right: r_col },
      ExprTy { sql_type: SqlType::Bool, nullable: true },
    ).ok()?);
  }
  let on = and_expr_li(plan, &on_li)?;
  let join_id = plan.push_node(PlanNode::Join(JoinNode { kind: JoinKind::Left, left, right: new_agg, on: Some(on) })).ok()?;
  let agg_slot = u32::try_from(cur_w + group_len + agg_pos).ok()?;
  let col_ty = if target_func == AggFunc::Count {
    ExprTy { sql_type: SqlType::Int8, nullable: true }
  } else { ExprTy::UNKNOWN };
  let col_expr = plan.push_expr(ExprNode::Column(agg_slot), col_ty).ok()?;
  let repl = if target_func == AggFunc::Count {
    let zero = plan.push_expr(ExprNode::Int8(0), ExprTy { sql_type: SqlType::Int8, nullable: false }).ok()?;
    let start = u32::try_from(plan.expr_arg_li.len()).ok()?;
    plan.expr_arg_li.push(col_expr);
    plan.expr_arg_li.push(zero);
    let end = u32::try_from(plan.expr_arg_li.len()).ok()?;
    plan.push_expr(ExprNode::Coalesce(start..end), ExprTy { sql_type: SqlType::Int8, nullable: false }).ok()?
  } else { col_expr };
  Some((join_id, cur_w + group_len + agg_refs.len(), repl))
}

fn strip_inner_filters(plan: &PlanIr, start: PlanId) -> Option<StrippedFilters> {
  let (mut cur, mut raw_li) = (start, Vec::new());
  while let Some(PlanNode::Filter { input, pred }) = plan.node(cur) { raw_li.push(*pred); cur = *input; }
  match plan.node(cur)? {
    PlanNode::Scan(s) => raw_li.extend(s.filter),
    PlanNode::IndexScan(s) => raw_li.extend(s.filter),
    _ => {}
  }
  let (mut local_li, mut corr_li) = (Vec::new(), Vec::new());
  for pred in raw_li {
    for conj in conjunct_li(&plan.as_ref(), pred) {
      if expr_max_outer_depth(plan, conj) > 0 { corr_li.push(conj); } else { local_li.push(conj); }
    }
  }
  Some((cur, local_li, corr_li))
}

fn rebuild_inner(plan: &mut PlanIr, base: PlanId, local_li: &[ExprId], counts: &UsageCounts) -> Option<PlanId> {
  let local_filter = (!local_li.is_empty()).then(|| and_expr_li(plan, local_li)).flatten();
  if !local_li.is_empty() && local_filter.is_none() { return None; }
  let shared = counts.is_shared(base);
  match plan.node(base)?.clone() {
    PlanNode::Scan(mut s) => {
      if s.filter == local_filter { return Some(base); }
      s.filter = local_filter;
      if shared { plan.push_node(PlanNode::Scan(s)).ok() } else { *plan.node_mut(base)? = PlanNode::Scan(s); Some(base) }
    }
    PlanNode::IndexScan(mut s) => {
      if s.filter == local_filter { return Some(base); }
      s.filter = local_filter;
      if shared { plan.push_node(PlanNode::IndexScan(s)).ok() } else { *plan.node_mut(base)? = PlanNode::IndexScan(s); Some(base) }
    }
    _ => match local_filter {
      Some(pred) => plan.push_node(PlanNode::Filter { input: base, pred }).ok(),
      None => Some(base),
    },
  }
}

fn remap_corr_expr(plan: &mut PlanIr, root: ExprId, orig_w: usize, cur_w: usize, inner_w: usize) -> Option<ExprId> {
  let node = plan.expr_node_li.get(root.index())?.clone();
  let ty = plan.expr_ty(root);
  match node {
    ExprNode::Column(c) if (c as usize) < inner_w => {
      plan.push_expr(ExprNode::Column(u32::try_from(cur_w + c as usize).ok()?), ty).ok()
    }
    ExprNode::Column(_) => None,
    ExprNode::Param(s) => match plan.slot_li.get(s as usize)? {
      Slot::OuterRef(o) if o.depth == 1 && (o.col_slot as usize) < orig_w => {
        plan.push_expr(ExprNode::Column(o.col_slot), ty).ok()
      }
      Slot::Literal(_) | Slot::Param(_) => Some(root),
      _ => None,
    },
    ExprNode::Case { .. } | ExprNode::SqlUdf(_) => None,
    _ => rewrite_expr_children(plan, root, &mut |p, child| remap_corr_expr(p, child, orig_w, cur_w, inner_w)),
  }
}

fn rewrite_expr(
  plan: &mut PlanIr, root: ExprId, leaf: &impl Fn(&mut PlanIr, &ExprNode, ExprId) -> Option<ExprId>,
) -> Option<ExprId> {
  let node = plan.expr_node_li.get(root.index())?.clone();
  if let Some(replaced) = leaf(plan, &node, root) { return Some(replaced); }
  rewrite_expr_children(plan, root, &mut |p, child| rewrite_expr(p, child, leaf))
}

fn rewrite_expr_children(
  plan: &mut PlanIr, root: ExprId, f: &mut impl FnMut(&mut PlanIr, ExprId) -> Option<ExprId>,
) -> Option<ExprId> {
  let node = plan.expr_node_li.get(root.index())?.clone();
  let ty = plan.expr_ty(root);
  match node {
    ExprNode::Unary { op, arg } => {
      let na = f(plan, arg)?;
      if na == arg { Some(root) } else { plan.push_expr(ExprNode::Unary { op, arg: na }, ty).ok() }
    }
    ExprNode::Not(a) => {
      let na = f(plan, a)?;
      if na == a { Some(root) } else { plan.push_expr(ExprNode::Not(na), ty).ok() }
    }
    ExprNode::Cast { arg, to, type_mod } => {
      let na = f(plan, arg)?;
      if na == arg { Some(root) } else { plan.push_expr(ExprNode::Cast { arg: na, to, type_mod }, ty).ok() }
    }
    ExprNode::Binary { op, left, right } => {
      let (nl, nr) = (f(plan, left)?, f(plan, right)?);
      if nl == left && nr == right { Some(root) } else { plan.push_expr(ExprNode::Binary { op, left: nl, right: nr }, ty).ok() }
    }
    ExprNode::And(l, r) => {
      let (nl, nr) = (f(plan, l)?, f(plan, r)?);
      if nl == l && nr == r { Some(root) } else { plan.push_expr(ExprNode::And(nl, nr), ty).ok() }
    }
    ExprNode::Or(l, r) => {
      let (nl, nr) = (f(plan, l)?, f(plan, r)?);
      if nl == l && nr == r { Some(root) } else { plan.push_expr(ExprNode::Or(nl, nr), ty).ok() }
    }
    ExprNode::IsDistinct { left, right, negated } => {
      let (nl, nr) = (f(plan, left)?, f(plan, right)?);
      if nl == left && nr == right { Some(root) } else { plan.push_expr(ExprNode::IsDistinct { left: nl, right: nr, negated }, ty).ok() }
    }
    ExprNode::NullIf(l, r) => {
      let (nl, nr) = (f(plan, l)?, f(plan, r)?);
      if nl == l && nr == r { Some(root) } else { plan.push_expr(ExprNode::NullIf(nl, nr), ty).ok() }
    }
    ExprNode::Coalesce(r) => rewrite_range(plan, root, r, f, ExprNode::Coalesce, ty),
    ExprNode::FuncCall { id, arg_li } => rewrite_range(plan, root, arg_li, f, |nr| ExprNode::FuncCall { id, arg_li: nr }, ty),
    _ => Some(root),
  }
}

fn rewrite_range(
  plan: &mut PlanIr, root: ExprId, range: Range<u32>,
  f: &mut impl FnMut(&mut PlanIr, ExprId) -> Option<ExprId>,
  wrap: impl FnOnce(Range<u32>) -> ExprNode, ty: ExprTy,
) -> Option<ExprId> {
  let args = plan.expr_arg_li.get(range.start as usize..range.end as usize)?.to_vec();
  let (mut mapped, mut dirty) = (Vec::with_capacity(args.len()), false);
  for a in args { let na = f(plan, a)?; dirty |= na != a; mapped.push(na); }
  if !dirty { return Some(root); }
  let start = u32::try_from(plan.expr_arg_li.len()).ok()?;
  plan.expr_arg_li.extend(mapped);
  let end = u32::try_from(plan.expr_arg_li.len()).ok()?;
  plan.push_expr(wrap(start..end), ty).ok()
}

fn inner_subtree_clean(plan: &PlanIr, root: PlanId, skip_root_scan_filter: bool) -> bool {
  let (mut stack, mut seen) = (vec![root], vec![false; plan.node_li.len()]);
  while let Some(id) = stack.pop() {
    let Some(flag) = seen.get_mut(id.index()) else { return false };
    if *flag { continue; }
    *flag = true;
    let Some(node) = plan.node(id) else { return false };
    if matches!(node, PlanNode::Lateral { .. } | PlanNode::CteRef(_) | PlanNode::Insert(_)
      | PlanNode::Update(_) | PlanNode::Delete(_) | PlanNode::Merge(_)
      | PlanNode::Copy(_) | PlanNode::Ddl(_) | PlanNode::Explain(_))
    { return false; }
    let skip_filter = skip_root_scan_filter
      && id == root
      && matches!(node, PlanNode::Scan(_) | PlanNode::IndexScan(_));
    if !skip_filter {
      let mut dirty = false;
      visit_node_exprs(plan, node, |e| dirty |= expr_max_outer_depth(plan, e) > 0);
      if dirty { return false; }
    }
    visit_children(node, |c| stack.push(c));
  }
  true
}

fn compute_plan_width(plan: &PlanIr, root: PlanId) -> Option<usize> {
  fn walk(plan: &PlanIr, id: PlanId, depth: &mut usize) -> Option<usize> {
    if *depth > 128 { return None; }
    *depth += 1;
    let out = match plan.node(id)? {
      PlanNode::SingleRow => Some(0),
      PlanNode::Scan(s) => Some((s.col_li.end - s.col_li.start) as usize + s.sys_col_li.len()),
      PlanNode::IndexScan(s) => Some((s.col_li.end - s.col_li.start) as usize + s.sys_col_li.len()),
      PlanNode::Values(v) => Some(v.col_len as usize),
      PlanNode::TableFunc(t) => Some(t.col_len as usize),
      PlanNode::ViewScan(v) => Some(v.col_len as usize),
      PlanNode::SysViewScan(v) => Some(v.col_len as usize),
      PlanNode::Filter { input, .. } | PlanNode::Sort { input, .. }
      | PlanNode::Limit { input, .. } | PlanNode::Distinct { input, .. }
      | PlanNode::Lateral { input, .. } | PlanNode::CteRef(input) => walk(plan, *input, depth),
      PlanNode::Project { item_li, .. } => Some((item_li.end - item_li.start) as usize),
      PlanNode::Aggregate(a) => Some((a.group_li.end - a.group_li.start + a.agg_li.end - a.agg_li.start) as usize),
      PlanNode::Window(w) => Some(w.input_col_len as usize + (w.window_li.end - w.window_li.start) as usize),
      PlanNode::Join(j) => {
        let lw = walk(plan, j.left, depth)?;
        match j.kind {
          JoinKind::Semi | JoinKind::AntiSemi => Some(lw),
          JoinKind::LeftOuterSemi | JoinKind::AntiLeftOuterSemi => Some(lw + 1),
          _ => Some(lw + walk(plan, j.right, depth)?),
        }
      }
      PlanNode::SetOp { left, .. } => walk(plan, *left, depth),
      _ => None,
    };
    *depth -= 1;
    out
  }
  walk(plan, root, &mut 0)
}

fn and_expr_li(plan: &mut PlanIr, expr_li: &[ExprId]) -> Option<ExprId> {
  let mut iter = expr_li.iter().copied();
  let mut acc = iter.next()?;
  for expr in iter {
    let ty = ExprTy { sql_type: SqlType::Bool, nullable: plan.expr_ty(acc).nullable || plan.expr_ty(expr).nullable };
    acc = plan.push_expr(ExprNode::And(acc, expr), ty).ok()?;
  }
  Some(acc)
}

fn expr_drop_safe(plan: &PlanIr, root: ExprId) -> bool {
  let mut ok = true;
  visit_expr(&plan.as_ref(), root, &mut |_, node| match node {
    ExprNode::Column(_) | ExprNode::Null | ExprNode::Bool(_) | ExprNode::Int1(_)
    | ExprNode::Uint1(_) | ExprNode::Int2(_) | ExprNode::Uint2(_) | ExprNode::Int4(_)
    | ExprNode::Uint4(_) | ExprNode::Int8(_) | ExprNode::Uint8(_) | ExprNode::Int128(_)
    | ExprNode::Uint128(_) | ExprNode::Float4(_) | ExprNode::Float8(_) | ExprNode::Text(_)
    | ExprNode::Bytea(_) | ExprNode::Uuid(_) | ExprNode::Cast { .. } | ExprNode::Not(_) => {}
    ExprNode::Param(s) => ok &= matches!(plan.slot_li.get(*s as usize), Some(Slot::Literal(_) | Slot::Param(_))),
    _ => ok = false,
  });
  ok
}

fn expr_max_outer_depth(plan: &PlanIr, root: ExprId) -> u16 {
  let mut depth = 0u16;
  visit_expr(&plan.as_ref(), root, &mut |_, node| {
    if let ExprNode::Param(s) = node && let Some(Slot::OuterRef(o)) = plan.slot_li.get(*s as usize) {
      depth = depth.max(o.depth);
    }
  });
  depth
}

fn expr_has_subquery(plan: &PlanIr, root: ExprId) -> bool {
  let mut found = false;
  visit_expr(&plan.as_ref(), root, &mut |_, node| {
    if let ExprNode::Param(s) = node && matches!(plan.slot_li.get(*s as usize), Some(Slot::Subquery(_))) {
      found = true;
    }
  });
  found
}

fn visit_node_exprs(plan: &PlanIr, node: &PlanNode, mut f: impl FnMut(ExprId)) {
  match node {
    PlanNode::Scan(s) => { if let Some(e) = s.filter { f(e); } }
    PlanNode::IndexScan(s) => { if let Some(e) = s.filter { f(e); } }
    PlanNode::Filter { pred, .. } => f(*pred),
    PlanNode::Project { item_li, .. } => {
      if let Some(s) = plan.project_item_li.get(item_li.start as usize..item_li.end as usize) {
        for item in s { f(item.expr); }
      }
    }
    PlanNode::Join(j) => { if let Some(on) = j.on { f(on); } }
    PlanNode::Aggregate(a) => {
      if let Some(s) = plan.expr_ref_li.get(a.group_li.start as usize..a.group_li.end as usize) {
        for &e in s { f(e); }
      }
      if let Some(refs) = plan.agg_ref_li.get(a.agg_li.start as usize..a.agg_li.end as usize) {
        for &idx in refs {
          if let Some(item) = plan.agg_item_li.get(idx as usize) {
            for e in [item.arg, item.delim, item.filter].into_iter().flatten() { f(e); }
          }
        }
      }
      if let Some(h) = a.having { f(h); }
    }
    PlanNode::Sort { key_li, .. } => if let Some(s) = plan.sort_key_li.get(key_li.start as usize..key_li.end as usize) { for k in s { f(k.expr); } },
    PlanNode::Limit { limit, offset, .. } => for e in [limit, offset].into_iter().flatten() { f(*e); },
    PlanNode::Distinct { on_li, .. } => if let Some(s) = plan.expr_ref_li.get(on_li.start as usize..on_li.end as usize) { for &e in s { f(e); } },
    PlanNode::Window(w) => { if let Some(q) = w.qualify { f(q); } }
    _ => {}
  }
}

fn extract_int_const(plan: &PlanIr, expr: ExprId) -> Option<i32> {
  match plan.expr_node_li.get(expr.index())? {
    ExprNode::Int4(v) => Some(*v),
    ExprNode::Int1(v) => Some(i32::from(*v)),
    ExprNode::Int2(v) => Some(i32::from(*v)),
    ExprNode::Int8(v) => i32::try_from(*v).ok(),
    _ => None,
  }
}

fn unwrap_array_subquery_slot(plan: &PlanIr, mut expr: ExprId) -> Option<(u32, Option<SqlType>)> {
  let mut cast_elem_ty = None;
  loop {
    match plan.expr_node_li.get(expr.index())? {
      ExprNode::Param(slot) => return Some((*slot, cast_elem_ty)),
      ExprNode::Cast { arg, to, .. } => {
        if cast_elem_ty.is_none() { cast_elem_ty = to.array_element(); }
        expr = *arg;
      }
      _ => return None,
    }
  }
}

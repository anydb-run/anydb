//! Top-down column pruning over bound [`PlanIr`] trees.
//!
//! Computes live input columns backward from the statement root and shrinks
//! base-table [`ScanNode::col_li`](crate::ScanNode::col_li) projections (including zero-column `COUNT(*)`
//! scans) while allocating remapped expression nodes rather than mutating
//! existing [`ExprId`] slots in place.

use anydb_base::{ColId, TableId};
use anydb_expr::ExprId;

use crate::ir::{ExprTy, PlanId, PlanIr, PlanNode, StmtKind, SubqueryKind};

mod expr;
mod rewrite;

use expr::{collect_subquery_roots, mark_expr_col, or_bit, range_len, range_usize, rows_from_expr};
use rewrite::rewrite_pruned;

use super::{
  expr_util::collect_reachable_subquery_li, reorder::outer_remap::remap_outer_ref_in_plan_opt,
};

/// Prunes unused columns top-down across `plan`, shrinking reachable scan projections.
///
/// Returns `true` when at least one base-table scan narrowed its column list.
///
/// The rewrite stages its node replacements and rolls back pool appends, so the
/// plan is mutated in place without a defensive clone and a failed remap still
/// leaves the caller with the original plan.
pub fn prune_columns(plan: &mut PlanIr) -> bool {
  prune_columns_inner(
    plan,
    PruneConfig {
      narrow_filters: false,
      col_ty: None,
    },
  )
}

/// Resolves the static type of one base-table column.
pub type ColumnTyLookup<'a> = &'a dyn Fn(TableId, ColId) -> Option<ExprTy>;

/// Prunes unused columns and narrows `Filter` outputs to the columns their
/// parent still reads.
///
/// The join reorder pass can push a join condition below the join, after the
/// binder-time prune already ran. Re-running this pass with `col_ty` trims the
/// predicate-only columns from the new inner filter so join operators do not
/// carry them through their hash tables.
pub fn prune_columns_narrow_filters(plan: &mut PlanIr, col_ty: ColumnTyLookup<'_>) -> bool {
  prune_columns_inner(
    plan,
    PruneConfig {
      narrow_filters: true,
      col_ty: Some(col_ty),
    },
  )
}

/// Options carried through one prune invocation.
pub(super) struct PruneConfig<'a> {
  /// Whether to narrow `Filter` outputs with an inserted projection.
  pub(super) narrow_filters: bool,
  /// Static type lookup for base-table columns.
  pub(super) col_ty: Option<ColumnTyLookup<'a>>,
}

fn prune_columns_inner(plan: &mut PlanIr, config: PruneConfig<'_>) -> bool {
  if plan.stmt_kind != StmtKind::Select || plan.node_li.is_empty() {
    return false;
  }
  let root = plan.root;
  if root.index() >= plan.node_li.len() {
    return false;
  }
  let mut sub_root_li: Vec<(PlanId, bool)> = Vec::new();
  for (sub_plan, kind) in collect_reachable_subquery_li(&plan.as_ref()) {
    if sub_plan == root {
      continue;
    }
    let keep_root_output = !matches!(kind, SubqueryKind::Exists);
    if let Some(entry) = sub_root_li
      .iter_mut()
      .find(|(plan_id, _)| *plan_id == sub_plan)
    {
      entry.1 |= keep_root_output;
    } else {
      sub_root_li.push((sub_plan, keep_root_output));
    }
  }
  let mut changed = false;
  let node_cnt = plan.node_li.len();
  let mut opaque_width = vec![None; node_cnt];
  let mut body_li = Vec::new();
  for cte in &plan.cte_li {
    if !cte.materialized {
      continue;
    }
    if cte.body.index() < node_cnt {
      opaque_width[cte.body.index()] = Some(cte.out_ty.len());
    }
    body_li.push(cte.body);
  }
  // Only the main query tree may insert narrowing projections. Subquery and
  // CTE trees keep their existing node shapes so correlated subquery fast
  // paths still recognize their filter-over-scan pattern.
  let nested_config = PruneConfig {
    narrow_filters: false,
    col_ty: config.col_ty,
  };
  for body in body_li {
    changed |= prune_plan_root(plan, body, true, &opaque_width, &nested_config);
  }
  for (sub_root, keep_root_output) in sub_root_li {
    changed |= prune_plan_root(
      plan,
      sub_root,
      keep_root_output,
      &opaque_width,
      &nested_config,
    );
  }
  changed |= prune_plan_root(plan, root, true, &opaque_width, &config);
  changed
}

/// Shared options for pruning one plan tree.
pub(super) struct PruneOpts<'a> {
  /// Whether the tree root keeps its full output layout.
  pub(super) keep_root_output: bool,
  /// Output widths of opaque roots, such as materialized CTE bodies.
  pub(super) opaque_width: &'a [Option<usize>],
  /// Whether to narrow `Filter` outputs with an inserted projection.
  pub(super) narrow_filters: bool,
  /// Static type lookup for base-table columns.
  pub(super) col_ty: Option<ColumnTyLookup<'a>>,
}

/// Prunes one plan tree rooted at `root`.
///
/// A scalar or set subquery keeps its output layout. An `EXISTS` subquery
/// discards the selected columns, so only columns needed by filters survive.
fn prune_plan_root(
  plan: &mut PlanIr,
  root: PlanId,
  keep_root_output: bool,
  opaque_width: &[Option<usize>],
  config: &PruneConfig<'_>,
) -> bool {
  if root.index() >= plan.node_li.len() {
    return false;
  }
  let node_cnt = plan.node_li.len();
  let opts = PruneOpts {
    keep_root_output,
    opaque_width,
    narrow_filters: config.narrow_filters,
    col_ty: config.col_ty,
  };
  let Some((postorder, orig_width)) = collect_prunable_tree(plan, root, node_cnt, opaque_width)
  else {
    return false;
  };
  let Some(req) = propagate_required(plan, root, &postorder, &orig_width, &opts) else {
    return false;
  };

  let any_shrunk = postorder.iter().any(|&id| {
    let kept = req[id.index()].iter().filter(|&&used| used).count();
    if kept >= orig_width[id.index()] {
      return false;
    }
    matches!(plan.node(id), Some(PlanNode::Scan(_)))
      || (opts.narrow_filters && matches!(plan.node(id), Some(PlanNode::Filter { .. })))
  });
  if !any_shrunk {
    return false;
  }

  let Some(map_li) = rewrite_pruned(plan, root, &postorder, &orig_width, &req, &opts) else {
    return false;
  };
  remap_tree_subqueries(plan, &postorder, &map_li);
  true
}

/// Remaps `OuterRef` slots inside subqueries evaluated by a rewritten tree.
fn remap_tree_subqueries(plan: &mut PlanIr, postorder: &[PlanId], map_li: &[Vec<Option<u32>>]) {
  let mut seen: Vec<PlanId> = Vec::new();
  for &id in postorder {
    let Some(node) = plan.node(id).cloned() else {
      continue;
    };
    let roots = node_expr_site_li(plan, id, &node);
    for (expr_reg, site_id) in roots {
      let mut sub_roots = Vec::new();
      collect_subquery_roots(plan, expr_reg, &mut sub_roots);
      for sub_root in sub_roots {
        if seen.contains(&sub_root) {
          continue;
        }
        seen.push(sub_root);
        let Some(site_map) = map_li.get(site_id.index()) else {
          continue;
        };
        remap_outer_ref_in_plan_opt(plan, sub_root, 1, site_map);
      }
    }
  }
}

/// Lists expression roots of one node together with the row-map node that
/// describes the slots they evaluate against.
fn node_expr_site_li(plan: &PlanIr, id: PlanId, node: &PlanNode) -> Vec<(ExprId, PlanId)> {
  let mut out = Vec::new();
  match node {
    PlanNode::Scan(scan) => {
      if let Some(filter) = scan.filter {
        out.push((filter, id));
      }
    }
    PlanNode::Filter { input, pred } => out.push((*pred, *input)),
    PlanNode::Project { input, item_li } => {
      if let Some(items) = plan.project_item_li.get(range_usize(item_li.clone())) {
        out.extend(items.iter().map(|item| (item.expr, *input)));
      }
    }
    PlanNode::Join(join) => {
      if let Some(on) = join.on {
        out.push((on, id));
      }
    }
    PlanNode::Aggregate(agg) => {
      if let Some(groups) = plan.expr_ref_li.get(range_usize(agg.group_li.clone())) {
        out.extend(groups.iter().map(|&expr| (expr, agg.input)));
      }
      if let Some(ref_li) = plan.agg_ref_li.get(range_usize(agg.agg_li.clone())) {
        for &agg_idx in ref_li {
          let Some(item) = plan.agg_item_li.get(agg_idx as usize) else {
            continue;
          };
          for expr in [item.arg, item.delim, item.filter].into_iter().flatten() {
            out.push((expr, agg.input));
          }
          if let Some(keys) = plan.sort_key_li.get(range_usize(item.order_li.clone())) {
            out.extend(keys.iter().map(|key| (key.expr, agg.input)));
          }
        }
      }
      if let Some(having) = agg.having {
        out.push((having, id));
      }
    }
    PlanNode::Sort { input, key_li } => {
      if let Some(keys) = plan.sort_key_li.get(range_usize(key_li.clone())) {
        out.extend(keys.iter().map(|key| (key.expr, *input)));
      }
    }
    PlanNode::Limit {
      input,
      limit,
      offset,
      ties,
    } => {
      if let Some(limit) = limit {
        out.push((*limit, *input));
      }
      if let Some(offset) = offset {
        out.push((*offset, *input));
      }
      if let Some(ties) = ties
        && let Some(keys) = plan.sort_key_li.get(range_usize(ties.clone()))
      {
        out.extend(keys.iter().map(|key| (key.expr, *input)));
      }
    }
    PlanNode::Distinct { input, on_li } => {
      if let Some(exprs) = plan.expr_ref_li.get(range_usize(on_li.clone())) {
        out.extend(exprs.iter().map(|&expr| (expr, *input)));
      }
    }
    _ => {}
  }
  out
}

type PrunableTree = (Vec<PlanId>, Vec<usize>);

/// Validates that the reachable plan forms a prunable single-consumer tree,
/// returning a post-order traversal and each node's original output width.
fn collect_prunable_tree(
  plan: &PlanIr,
  root: PlanId,
  node_cnt: usize,
  opaque_width: &[Option<usize>],
) -> Option<PrunableTree> {
  let mut parent_cnt = vec![0u32; node_cnt];
  let mut postorder = Vec::with_capacity(node_cnt);
  let mut visited = vec![false; node_cnt];
  let mut stack: Vec<(PlanId, bool)> = vec![(root, false)];

  while let Some((id, ready)) = stack.pop() {
    let idx = id.index();
    if idx >= node_cnt {
      return None;
    }
    if ready {
      if !visited[idx] {
        visited[idx] = true;
        postorder.push(id);
      }
      continue;
    }
    if visited[idx] {
      return None;
    }
    if id != root && opaque_width.get(idx).copied().flatten().is_some() {
      visited[idx] = true;
      postorder.push(id);
      continue;
    }
    stack.push((id, true));
    match plan.node(id)? {
      PlanNode::SingleRow => {}
      PlanNode::Scan(_) => {
        if plan.is_rls_scan(id) || plan.index_merge_of(id).is_some() {
          return None;
        }
      }
      PlanNode::Filter { input, .. }
      | PlanNode::Project { input, .. }
      | PlanNode::Sort { input, .. }
      | PlanNode::Limit { input, .. }
      | PlanNode::Distinct { input, .. } => {
        push_child(*input, node_cnt, &mut parent_cnt, &mut stack)?;
      }
      PlanNode::Aggregate(agg) => {
        push_child(agg.input, node_cnt, &mut parent_cnt, &mut stack)?;
      }
      PlanNode::Join(join) => {
        push_child(join.left, node_cnt, &mut parent_cnt, &mut stack)?;
        push_child(join.right, node_cnt, &mut parent_cnt, &mut stack)?;
      }
      _ => return None,
    }
  }

  let mut orig_width = vec![0usize; node_cnt];
  for &id in &postorder {
    if id != root
      && let Some(width) = opaque_width.get(id.index()).copied().flatten()
    {
      orig_width[id.index()] = width;
      continue;
    }
    orig_width[id.index()] = match plan.node(id)? {
      PlanNode::SingleRow => 0,
      PlanNode::Scan(scan) => range_len(scan.col_li.clone()) + scan.sys_col_li.len(),
      PlanNode::Filter { input, .. }
      | PlanNode::Limit { input, .. }
      | PlanNode::Sort { input, .. }
      | PlanNode::Distinct { input, .. } => orig_width[input.index()],
      PlanNode::Project { item_li, .. } => range_len(item_li.clone()),
      PlanNode::Aggregate(agg) => range_len(agg.group_li.clone()) + range_len(agg.agg_li.clone()),
      PlanNode::Join(join) => {
        if join.kind.emits_left_only() || join.kind.is_outer_semi() {
          return None;
        }
        orig_width[join.left.index()] + orig_width[join.right.index()]
      }
      _ => return None,
    };
  }
  Some((postorder, orig_width))
}

fn push_child(
  child: PlanId,
  node_cnt: usize,
  parent_cnt: &mut [u32],
  stack: &mut Vec<(PlanId, bool)>,
) -> Option<()> {
  let idx = child.index();
  if idx >= node_cnt {
    return None;
  }
  parent_cnt[idx] = parent_cnt[idx].saturating_add(1);
  if parent_cnt[idx] > 1 {
    return None;
  }
  stack.push((child, false));
  Some(())
}

/// Propagates required column bitsets top-down from `root`.
fn propagate_required(
  plan: &PlanIr,
  root: PlanId,
  postorder: &[PlanId],
  orig_width: &[usize],
  opts: &PruneOpts<'_>,
) -> Option<Vec<Vec<bool>>> {
  let mut req: Vec<Vec<bool>> = orig_width.iter().map(|&w| vec![false; w]).collect();
  if root.index() >= plan.node_li.len() {
    return None;
  }
  if opts.keep_root_output {
    req[root.index()].fill(true);
  }

  for &id in postorder.iter().rev() {
    if id != root
      && opts
        .opaque_width
        .get(id.index())
        .copied()
        .flatten()
        .is_some()
    {
      continue;
    }
    let cur_req = req[id.index()].clone();
    match plan.node(id)? {
      PlanNode::SingleRow => {}
      PlanNode::Scan(scan) => {
        if let Some(filter) = scan.filter {
          mark_expr_col(plan, filter, &mut req[id.index()])?;
        }
      }
      PlanNode::Limit { input, ties, .. } => {
        let target = &mut req[input.index()];
        or_bit(target, &cur_req)?;
        if let Some(range) = ties {
          let key_slice = plan.sort_key_li.get(range_usize(range.clone()))?;
          for key in key_slice {
            mark_expr_col(plan, key.expr, target)?;
          }
        }
      }
      PlanNode::Sort { input, key_li } => {
        let target = &mut req[input.index()];
        or_bit(target, &cur_req)?;
        let key_slice = plan.sort_key_li.get(range_usize(key_li.clone()))?;
        for key in key_slice {
          mark_expr_col(plan, key.expr, target)?;
        }
      }
      PlanNode::Distinct { input, on_li } => {
        let target = &mut req[input.index()];
        if on_li.is_empty() {
          target.fill(true);
        } else {
          or_bit(target, &cur_req)?;
          let slice = plan.expr_ref_li.get(range_usize(on_li.clone()))?;
          for &expr in slice {
            mark_expr_col(plan, expr, target)?;
          }
        }
      }
      PlanNode::Filter { input, pred } => {
        let target = &mut req[input.index()];
        or_bit(target, &cur_req)?;
        mark_expr_col(plan, *pred, target)?;
      }
      PlanNode::Project { input, item_li } => {
        let slice = plan.project_item_li.get(range_usize(item_li.clone()))?;
        let target = &mut req[input.index()];
        for (slot, item) in slice.iter().enumerate() {
          if (id == root && opts.keep_root_output)
            || cur_req.get(slot).copied().unwrap_or(false)
            || rows_from_expr(plan, item.expr)
          {
            mark_expr_col(plan, item.expr, target)?;
          }
        }
      }
      PlanNode::Aggregate(agg) => {
        let target = &mut req[agg.input.index()];
        let group_slice = plan.expr_ref_li.get(range_usize(agg.group_li.clone()))?;
        for &expr in group_slice {
          mark_expr_col(plan, expr, target)?;
        }
        let agg_ref_slice = plan.agg_ref_li.get(range_usize(agg.agg_li.clone()))?;
        for &agg_idx in agg_ref_slice {
          let item = plan.agg_item_li.get(agg_idx as usize)?;
          if let Some(arg) = item.arg {
            mark_expr_col(plan, arg, target)?;
          }
          if let Some(delim) = item.delim {
            mark_expr_col(plan, delim, target)?;
          }
          if let Some(filter) = item.filter {
            mark_expr_col(plan, filter, target)?;
          }
          let key_slice = plan.sort_key_li.get(range_usize(item.order_li.clone()))?;
          for key in key_slice {
            mark_expr_col(plan, key.expr, target)?;
          }
        }
        // `having` addresses the aggregate output row, so its column slots
        // stay within this node's own requirement bitset and never touch the
        // input below.
        if let Some(having) = agg.having {
          mark_expr_col(plan, having, &mut req[id.index()])?;
        }
      }
      PlanNode::Join(join) => {
        let mut combined = cur_req;
        if let Some(on) = join.on {
          mark_expr_col(plan, on, &mut combined)?;
        }
        let left_w = orig_width[join.left.index()];
        let (left_bit_li, right_bit_li) = combined.split_at(left_w);
        or_bit(&mut req[join.left.index()], left_bit_li)?;
        or_bit(&mut req[join.right.index()], right_bit_li)?;
      }
      _ => return None,
    }
  }
  Some(req)
}

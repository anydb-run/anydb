//! Join-component flattening, edge extraction and `JoinPlan` materialization.

use anydb_base::SqlType;
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_sql_ir::JoinKind;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use super::{
  ReorderContext, SubtreeOut,
  cost::{ColSource, EdgeEstimate, col_source_li, estimate_subtree_row_cnt},
  node_width, optimize_expr_subquery_li, optimize_subtree,
  remap::{ExprRemapper, and_conjunct_li},
  selectivity::{
    SlotEdgeInput, combine_join_selectivity, derive_transitive_eq_li,
    estimate_join_edge_from_slots, unwrap_col_slot,
  },
};
use crate::{
  catalog::StatsCatalogSpi,
  ir::{JoinNode, PlanId, PlanIr, PlanNode, PlanRef, Slot},
  opt::{
    join::{JoinEdge, JoinKindPlan, JoinPlan, RelStat, reorder},
    splitter::{conjunct_li, visit_expr},
  },
};

struct LeafInfo {
  root: PlanId,
  width: usize,
  orig_off: usize,
  slot_map: Vec<u32>,
}

struct PredEntry {
  expr: ExprId,
  leaf_set: Vec<usize>,
  placed: bool,
  derived: bool,
}

struct MaterializedNode {
  plan_id: PlanId,
  leaf_li: Vec<usize>,
  width: usize,
  offset_li: Vec<(usize, usize)>,
}

struct FlattenCollector<'a> {
  leaf_id_li: &'a mut Vec<PlanId>,
  raw_pred_li: &'a mut Vec<ExprId>,
  stay_pred_li: &'a mut Vec<ExprId>,
}

/// Whether `id` starts a `Filter`-chain over an `Inner`/`Cross` join tree.
pub(super) fn is_component_entry(plan: &PlanIr, mut id: PlanId, ctx: &ReorderContext<'_>) -> bool {
  let mut saw_join = false;
  loop {
    if ctx.parent_cnt.get(id.index()).copied().unwrap_or(0) > 1
      || ctx.dml_cte_set.contains(&id)
      || plan.sequence_of(id).is_some()
      || plan.hierarchy_of(id).is_some()
    {
      return false;
    }
    match plan.node(id) {
      Some(PlanNode::Filter { input, .. }) => {
        id = *input;
      }
      Some(PlanNode::Join(join)) if is_flattenable_join(plan, join, ctx) => {
        saw_join = true;
        break;
      }
      _ => break,
    }
  }
  saw_join
}

fn is_flattenable_join(plan: &PlanIr, join: &JoinNode, ctx: &ReorderContext<'_>) -> bool {
  if !matches!(join.kind, JoinKind::Inner | JoinKind::Cross) {
    return false;
  }
  if matches!(plan.node(join.left), Some(PlanNode::Lateral { .. }))
    || matches!(plan.node(join.right), Some(PlanNode::Lateral { .. }))
  {
    return false;
  }
  if ctx.dml_cte_set.contains(&join.left) || ctx.dml_cte_set.contains(&join.right) {
    return false;
  }
  true
}

/// Flattens an inner/cross join component (plus enclosing non-correlated filters),
/// reorders it via `opt::reorder`, and remaps all component predicates.
pub(super) fn reorder_component(
  plan: &mut PlanIr,
  entry_id: PlanId,
  ctx: &mut ReorderContext<'_>,
) -> Option<SubtreeOut> {
  let mut raw_pred_li: Vec<ExprId> = Vec::new();
  let mut stay_pred_li: Vec<ExprId> = Vec::new();

  let mut cur = entry_id;
  while let Some(PlanNode::Filter { input, pred }) = plan.node(cur).cloned() {
    split_filter_pred(plan, pred, &mut raw_pred_li, &mut stay_pred_li);
    cur = input;
  }

  let mut leaf_id_li: Vec<PlanId> = Vec::new();
  let mut collector = FlattenCollector {
    leaf_id_li: &mut leaf_id_li,
    raw_pred_li: &mut raw_pred_li,
    stay_pred_li: &mut stay_pred_li,
  };
  flatten_join_tree(plan, cur, ctx, 0, &mut collector)?;
  if leaf_id_li.len() < 2 {
    return None;
  }
  // Bail out if any leaf width cannot be determined statically.
  if leaf_id_li
    .iter()
    .any(|&lid| node_width(&plan.as_ref(), lid).is_none())
  {
    return None;
  }

  // Optimize any subqueries inside `raw_pred_li` and `stay_pred_li`.
  for &expr in raw_pred_li.iter().chain(stay_pred_li.iter()) {
    optimize_expr_subquery_li(plan, expr, ctx);
  }

  let mut leaf_li: Vec<LeafInfo> = Vec::with_capacity(leaf_id_li.len());
  let mut orig_total_width = 0usize;
  let mut any_leaf_remapped = false;
  for leaf_id in leaf_id_li {
    let out = optimize_subtree(plan, leaf_id, true, ctx);
    let width = out.width?;
    if !out.slot_map.is_empty() {
      any_leaf_remapped = true;
    }
    leaf_li.push(LeafInfo {
      root: out.root,
      width,
      orig_off: orig_total_width,
      slot_map: out.slot_map,
    });
    orig_total_width += width;
  }

  // If any opaque leaf (e.g. an outer join whose inner child reordered)
  // shifted its internal columns, normalize `raw_pred_li` to that layout
  // before partitioning predicates across leaves.
  if any_leaf_remapped {
    let leaf_combined = build_leaf_combined_map(&leaf_li, orig_total_width);
    let mut remapper = ExprRemapper::default();
    let mut remapped_outer = HashSet::new();
    for expr in &mut raw_pred_li {
      *expr = remapper.remap(
        plan,
        *expr,
        &leaf_combined,
        &ctx.sub_root_map,
        &mut remapped_outer,
      )?;
    }
  }

  let mut leaf_filter_li: Vec<Vec<ExprId>> = vec![Vec::new(); leaf_li.len()];
  let mut const_pred_li: Vec<ExprId> = Vec::new();
  let mut join_pred_li: Vec<PredEntry> = Vec::new();

  {
    let plan_ref = plan.as_ref();
    for &expr in &raw_pred_li {
      let leaf_set = expr_leaf_set(&plan_ref, expr, &leaf_li);
      match leaf_set.as_slice() {
        [] => const_pred_li.push(expr),
        [single] => leaf_filter_li[*single].push(expr),
        _ => join_pred_li.push(PredEntry {
          expr,
          leaf_set,
          placed: false,
          derived: false,
        }),
      }
    }
  }

  // Push single-leaf predicates onto each leaf before estimating leaf rows.
  let mut materialized_leaf_li: Vec<PlanId> = Vec::with_capacity(leaf_li.len());
  for (idx, leaf) in leaf_li.iter().enumerate() {
    let pred_li = &leaf_filter_li[idx];
    if pred_li.is_empty() {
      materialized_leaf_li.push(leaf.root);
      continue;
    }
    let mut local_map: Vec<u32> = vec![0; orig_total_width];
    for slot in 0..leaf.width {
      if let Some(target) = local_map.get_mut(leaf.orig_off + slot) {
        *target = u32::try_from(slot).ok()?;
      }
    }
    let mut remapped_li = Vec::with_capacity(pred_li.len());
    let mut remapper = ExprRemapper::default();
    let mut remapped_outer = HashSet::new();
    for &expr in pred_li {
      remapped_li.push(remapper.remap(
        plan,
        expr,
        &local_map,
        &ctx.sub_root_map,
        &mut remapped_outer,
      )?);
    }
    let pred = and_conjunct_li(plan, &remapped_li)?;
    let leaf_id = attach_leaf_filter(plan, leaf.root, pred)?;
    materialized_leaf_li.push(leaf_id);
  }

  let leaf_pk_slot_li: Vec<Option<usize>> = {
    let plan_ref = plan.as_ref();
    materialized_leaf_li
      .iter()
      .map(|&root| leaf_pk_slot(&plan_ref, root))
      .collect()
  };

  // Compute source provenance and cardinalities for each materialized leaf.
  let mut rel_li: Vec<RelStat> = Vec::with_capacity(leaf_li.len());
  let mut leaf_src_li: Vec<Vec<ColSource>> = Vec::with_capacity(leaf_li.len());
  {
    let plan_ref = plan.as_ref();
    let mut src_memo = HashMap::new();
    for &leaf_root in &materialized_leaf_li {
      let row_cnt = estimate_subtree_row_cnt(&plan_ref, leaf_root, ctx.stats);
      rel_li.push(RelStat::new(row_cnt, row_cnt.max(1.0) as u64, false));
      leaf_src_li.push(col_source_li(&plan_ref, leaf_root, &mut src_memo));
    }
  }

  // Derive missing transitive equi-join equalities across equivalence classes
  // so star-schema dimensions can join before probing a large fact table.
  let leaf_span_li: Vec<(usize, usize)> = leaf_li
    .iter()
    .map(|l| (l.orig_off, l.orig_off + l.width))
    .collect();
  let raw_pair_li: Vec<(ExprId, usize, usize)> = join_pred_li
    .iter()
    .filter(|e| e.leaf_set.len() == 2)
    .map(|e| (e.expr, e.leaf_set[0], e.leaf_set[1]))
    .collect();
  let transitive = derive_transitive_eq_li(plan, &leaf_span_li, &raw_pair_li);
  for (expr, a, b) in transitive.derived_li {
    join_pred_li.push(PredEntry {
      expr,
      leaf_set: vec![a, b],
      placed: false,
      derived: true,
    });
  }
  let slot_class_map = transitive.slot_class_map;

  // Extract one aggregated `JoinEdge` per relation pair so composite equality
  // keys are estimated from their full column set instead of being multiplied.
  let mut edge_li: Vec<JoinEdge> = Vec::new();
  {
    let plan_ref = plan.as_ref();
    let mut pair_li: Vec<(usize, usize)> = Vec::new();
    let mut pair_pred_li: Vec<Vec<ExprId>> = Vec::new();
    for entry in &join_pred_li {
      if entry.leaf_set.len() != 2 {
        continue;
      }
      let a = entry.leaf_set[0];
      let b = entry.leaf_set[1];
      let group = pair_li.iter().position(|&pair| pair == (a, b));
      let group = match group {
        Some(group) => group,
        None => {
          pair_li.push((a, b));
          pair_pred_li.push(Vec::new());
          pair_pred_li.len() - 1
        }
      };
      pair_pred_li[group].push(entry.expr);
    }
    for ((a, b), pred_li) in pair_li.into_iter().zip(pair_pred_li) {
      let left_off = leaf_li[a].orig_off;
      let left_w = leaf_li[a].width;
      let right_off = leaf_li[b].orig_off;
      let right_w = leaf_li[b].width;
      let mut pair_map: Vec<u32> = vec![0; orig_total_width];
      for slot in 0..left_w {
        pair_map[left_off + slot] = u32::try_from(slot).ok()?;
      }
      for slot in 0..right_w {
        pair_map[right_off + slot] = u32::try_from(left_w + slot).ok()?;
      }
      let est_li: Vec<EdgeEstimate> = pred_li
        .iter()
        .map(|&expr| {
          evaluate_edge_with_map(
            &plan_ref,
            expr,
            &pair_map,
            &leaf_src_li[a],
            &leaf_src_li[b],
            ctx.stats,
          )
        })
        .collect();
      let selectivity =
        combine_join_selectivity(ctx.stats, &est_li, &leaf_src_li[a], &leaf_src_li[b]);
      let first_equi = est_li.iter().find(|est| est.equi);
      let equi = first_equi.is_some();
      let key_type = first_equi.map_or(SqlType::Int8, |est| est.key_type);
      let key_nullable = est_li.iter().any(|est| est.equi && est.key_nullable);
      let key_col_cnt =
        u16::try_from(est_li.iter().filter(|est| est.equi).count()).unwrap_or(u16::MAX);
      let mut edge = if equi {
        JoinEdge::new_multi(a, b, selectivity, key_type, key_col_cnt)
      } else {
        JoinEdge::new_typed(a, b, selectivity, false, key_type)
      };
      edge.key_nullable = key_nullable;
      let a_start = leaf_li[a].orig_off;
      let a_end = a_start + leaf_li[a].width;
      let b_start = leaf_li[b].orig_off;
      let b_end = b_start + leaf_li[b].width;
      for &expr in &pred_li {
        if let Some(ExprNode::Binary {
          op: BinaryOp::Eq,
          left,
          right,
        }) = plan_ref.expr.node(expr)
          && let (Some(left_slot), Some(right_slot)) = (
            direct_column_slot(&plan_ref, *left),
            direct_column_slot(&plan_ref, *right),
          )
        {
          let (a_slot, b_slot) = if (a_start..a_end).contains(&left_slot)
            && (b_start..b_end).contains(&right_slot)
          {
            (Some(left_slot - a_start), Some(right_slot - b_start))
          } else if (a_start..a_end).contains(&right_slot) && (b_start..b_end).contains(&left_slot)
          {
            (Some(right_slot - a_start), Some(left_slot - b_start))
          } else {
            (None, None)
          };
          if let Some(&bit) =
            slot_class_map.get(&(left_slot as u32, plan_ref.expr_ty(*left).sql_type))
          {
            edge.eq_mask |= bit;
          }
          if a_slot.is_some_and(|slot| leaf_pk_slot_li[a] == Some(slot)) {
            edge.pk_lookup_left = true;
          }
          if b_slot.is_some_and(|slot| leaf_pk_slot_li[b] == Some(slot)) {
            edge.pk_lookup_right = true;
          }
        }
      }
      edge_li.push(edge);
    }
  }

  let join_plan = reorder(&rel_li, &edge_li)?;
  let mut mat = MaterializeCtx {
    materialized_leaf_li: &materialized_leaf_li,
    leaf_li: &leaf_li,
    orig_total_width,
    join_pred_li: &mut join_pred_li,
  };
  let root_mat = materialize_join_plan(plan, &join_plan, &mut mat, ctx)?;

  // Construct final component permutation `orig_slot -> new_slot`.
  let mut comp_map: Vec<u32> = vec![0; orig_total_width];
  for (leaf_idx, new_off) in &root_mat.offset_li {
    let leaf = &leaf_li[*leaf_idx];
    for slot in 0..leaf.width {
      let inner_new = if leaf.slot_map.is_empty() {
        slot
      } else {
        leaf.slot_map[slot] as usize
      };
      if let Some(dst) = comp_map.get_mut(leaf.orig_off + slot) {
        *dst = u32::try_from(new_off + inner_new).ok()?;
      }
    }
  }

  let mut cur_root = root_mat.plan_id;
  if !const_pred_li.is_empty() {
    let pred = and_conjunct_li(plan, &const_pred_li)?;
    cur_root = plan
      .push_node(PlanNode::Filter {
        input: cur_root,
        pred,
      })
      .ok()?;
  }
  if !stay_pred_li.is_empty() {
    let mut remapped_stay = Vec::with_capacity(stay_pred_li.len());
    let mut remapper = ExprRemapper::default();
    let mut remapped_outer = HashSet::new();
    for expr in stay_pred_li {
      remapped_stay.push(remapper.remap(
        plan,
        expr,
        &comp_map,
        &ctx.sub_root_map,
        &mut remapped_outer,
      )?);
    }
    let pred = and_conjunct_li(plan, &remapped_stay)?;
    cur_root = plan
      .push_node(PlanNode::Filter {
        input: cur_root,
        pred,
      })
      .ok()?;
  }

  ctx.changed = true;
  Some(SubtreeOut {
    root: cur_root,
    width: Some(orig_total_width),
    slot_map: comp_map,
  })
}

fn flatten_join_tree(
  plan: &mut PlanIr,
  id: PlanId,
  ctx: &ReorderContext<'_>,
  base_off: usize,
  out: &mut FlattenCollector<'_>,
) -> Option<()> {
  let flattenable_node = ctx.parent_cnt.get(id.index()).copied().unwrap_or(0) <= 1
    && !ctx.dml_cte_set.contains(&id)
    && plan.sequence_of(id).is_none()
    && plan.hierarchy_of(id).is_none();
  if flattenable_node && let Some(PlanNode::Filter { input, pred }) = plan.node(id).cloned() {
    let width = node_width(&plan.as_ref(), input)?;
    let pred = shift_to_component(plan, pred, base_off, width)?;
    let mut raw_li = Vec::new();
    let mut stay_li = Vec::new();
    split_filter_pred(plan, pred, &mut raw_li, &mut stay_li);
    if stay_li.is_empty() {
      out.raw_pred_li.extend(raw_li);
      return flatten_join_tree(plan, input, ctx, base_off, out);
    }
  }
  let join = if flattenable_node
    && let Some(PlanNode::Join(join)) = plan.node(id)
    && is_flattenable_join(plan, join, ctx)
  {
    Some((join.left, join.right, join.on))
  } else {
    None
  };
  if let Some((left, right, on)) = join {
    let left_w = node_width(&plan.as_ref(), left)?;
    let right_w = node_width(&plan.as_ref(), right)?;
    if let Some(on) = on {
      // Inner join predicates are relative to their subtree slots; shift
      // them into the flattened component coordinate space.
      let total_w = left_w.checked_add(right_w)?;
      let on = shift_to_component(plan, on, base_off, total_w)?;
      split_filter_pred(plan, on, out.raw_pred_li, out.stay_pred_li);
    }
    flatten_join_tree(plan, left, ctx, base_off, out)?;
    let right_base = base_off.checked_add(left_w)?;
    flatten_join_tree(plan, right, ctx, right_base, out)?;
    return Some(());
  }
  out.leaf_id_li.push(id);
  Some(())
}

/// Shifts one expression's column slots by `base_off` into component space.
fn shift_to_component(
  plan: &mut PlanIr,
  expr: ExprId,
  base_off: usize,
  width: usize,
) -> Option<ExprId> {
  if base_off == 0 {
    return Some(expr);
  }
  let mut col_map = Vec::with_capacity(width);
  for slot in 0..width {
    col_map.push(u32::try_from(slot.checked_add(base_off)?).ok()?);
  }
  let empty_sub = HashMap::new();
  let mut remapper = ExprRemapper::default();
  let mut remapped_outer = HashSet::new();
  remapper.remap(plan, expr, &col_map, &empty_sub, &mut remapped_outer)
}

fn split_filter_pred(
  plan: &PlanIr,
  pred: ExprId,
  raw_pred_li: &mut Vec<ExprId>,
  stay_pred_li: &mut Vec<ExprId>,
) {
  let plan_ref = plan.as_ref();
  for conj in conjunct_li(&plan_ref, pred) {
    if expr_must_stay_above(&plan_ref, conj) {
      stay_pred_li.push(conj);
    } else {
      raw_pred_li.push(conj);
    }
  }
}

/// Returns the leading primary-key output slot of a bare scan leaf.
fn leaf_pk_slot(plan: &PlanRef<'_>, root: PlanId) -> Option<usize> {
  match plan.node(root)? {
    PlanNode::Scan(scan) => scan.key_slot.map(|slot| slot as usize),
    PlanNode::Filter { input, .. } => leaf_pk_slot(plan, *input),
    _ => None,
  }
}

fn direct_column_slot(plan: &PlanRef<'_>, expr: ExprId) -> Option<usize> {
  match plan.expr.node(expr)? {
    ExprNode::Column(slot) => Some(*slot as usize),
    _ => None,
  }
}

fn expr_has_subquery(plan: &PlanRef<'_>, root: ExprId) -> bool {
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

fn attach_leaf_filter(plan: &mut PlanIr, root: PlanId, pred: ExprId) -> Option<PlanId> {
  let existing = {
    let plan_ref = plan.as_ref();
    match plan_ref.node(root)? {
      PlanNode::Scan(scan) => scan.filter,
      PlanNode::IndexScan(scan) => scan.filter,
      _ => None,
    }
  };
  let can_fuse = match plan.node(root)? {
    PlanNode::Scan(_) | PlanNode::IndexScan(_) => {
      !expr_has_subquery(&plan.as_ref(), pred)
        && existing.is_none_or(|old| !expr_has_subquery(&plan.as_ref(), old))
        && !plan.as_ref().is_rls_scan(root)
    }
    _ => false,
  };
  if can_fuse {
    let combined = match existing {
      None => Some(pred),
      Some(old) => and_conjunct_li(plan, &[old, pred]),
    }?;
    match plan.node_mut(root)? {
      PlanNode::Scan(scan) => scan.filter = Some(combined),
      PlanNode::IndexScan(scan) => scan.filter = Some(combined),
      _ => return None,
    }
    return Some(root);
  }
  plan.push_node(PlanNode::Filter { input: root, pred }).ok()
}

fn expr_must_stay_above(plan: &PlanRef<'_>, root: ExprId) -> bool {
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

fn build_leaf_combined_map(leaf_li: &[LeafInfo], total_width: usize) -> Vec<u32> {
  let mut out: Vec<u32> = (0..total_width)
    .map(|s| u32::try_from(s).unwrap_or(u32::MAX))
    .collect();
  for leaf in leaf_li {
    if leaf.slot_map.is_empty() {
      continue;
    }
    for slot in 0..leaf.width {
      if let (Some(&mapped), Some(dst)) =
        (leaf.slot_map.get(slot), out.get_mut(leaf.orig_off + slot))
      {
        *dst = u32::try_from(leaf.orig_off).unwrap_or(u32::MAX) + mapped;
      }
    }
  }
  out
}

fn plan_has_outer_ref(plan: &PlanRef<'_>) -> bool {
  plan
    .slot_li
    .iter()
    .any(|slot| matches!(slot, Slot::OuterRef(_)))
}

fn expr_leaf_set(plan: &PlanRef<'_>, root: ExprId, leaf_li: &[LeafInfo]) -> Vec<usize> {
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

fn evaluate_edge_with_map(
  plan: &PlanRef<'_>,
  expr: ExprId,
  pair_map: &[u32],
  left_src_li: &[ColSource],
  right_src_li: &[ColSource],
  stats: &dyn StatsCatalogSpi,
) -> EdgeEstimate {
  let default_est = EdgeEstimate {
    equi: false,
    selectivity: 0.33,
    key_type: SqlType::Int8,
    key_nullable: false,
    left_key: None,
    right_key: None,
  };
  let Some(ExprNode::Binary {
    op: BinaryOp::Eq,
    left,
    right,
  }) = plan.expr.node(expr)
  else {
    return default_est;
  };
  let (Some((old_l, l_ty)), Some((old_r, r_ty))) =
    (unwrap_col_slot(plan, *left), unwrap_col_slot(plan, *right))
  else {
    return default_est;
  };
  let Some(&l_slot) = pair_map.get(old_l) else {
    return default_est;
  };
  let Some(&r_slot) = pair_map.get(old_r) else {
    return default_est;
  };
  let key_nullable = plan.expr_ty(*left).nullable || plan.expr_ty(*right).nullable;
  estimate_join_edge_from_slots(SlotEdgeInput {
    key_nullable,
    l_slot: l_slot as usize,
    l_ty,
    r_slot: r_slot as usize,
    r_ty,
    left_src_li,
    right_src_li,
    stats,
  })
}

struct MaterializeCtx<'a> {
  materialized_leaf_li: &'a [PlanId],
  leaf_li: &'a [LeafInfo],
  orig_total_width: usize,
  join_pred_li: &'a mut [PredEntry],
}

fn materialize_join_plan(
  plan: &mut PlanIr,
  jp: &JoinPlan,
  mat: &mut MaterializeCtx<'_>,
  ctx: &mut ReorderContext<'_>,
) -> Option<MaterializedNode> {
  if let Some(leaf_idx) = jp.rel {
    let plan_id = *mat.materialized_leaf_li.get(leaf_idx)?;
    let width = mat.leaf_li.get(leaf_idx)?.width;
    return Some(MaterializedNode {
      plan_id,
      leaf_li: vec![leaf_idx],
      width,
      offset_li: vec![(leaf_idx, 0)],
    });
  }
  let (Some(build_jp), Some(probe_jp)) = (&jp.left, &jp.right) else {
    return None;
  };
  // `JoinPlan` puts the smaller build input on `left` and probe on `right`,
  // while `HashJoinExec` builds on `JoinNode.right` and probes from `left`.
  let probe = materialize_join_plan(plan, probe_jp, mat, ctx)?;
  let build = materialize_join_plan(plan, build_jp, mat, ctx)?;

  let mut combined_leaf_li = Vec::with_capacity(probe.leaf_li.len() + build.leaf_li.len());
  combined_leaf_li.extend_from_slice(&probe.leaf_li);
  combined_leaf_li.extend_from_slice(&build.leaf_li);

  let mut offset_li = Vec::with_capacity(probe.offset_li.len() + build.offset_li.len());
  offset_li.extend_from_slice(&probe.offset_li);
  for &(leaf_idx, off) in &build.offset_li {
    offset_li.push((leaf_idx, probe.width + off));
  }

  let mut local_map: Vec<u32> = vec![0; mat.orig_total_width];
  for &(leaf_idx, new_off) in &offset_li {
    let leaf = &mat.leaf_li[leaf_idx];
    for slot in 0..leaf.width {
      if let Some(dst) = local_map.get_mut(leaf.orig_off + slot) {
        *dst = u32::try_from(new_off + slot).ok()?;
      }
    }
  }

  let mut on_li: Vec<ExprId> = Vec::new();
  let mut derived_li: Vec<ExprId> = Vec::new();
  let mut has_real_equi = false;
  let mut remapper = ExprRemapper::default();
  let mut remapped_outer = HashSet::new();
  for entry in mat.join_pred_li.iter_mut() {
    if entry.placed
      || !entry
        .leaf_set
        .iter()
        .all(|leaf_idx| combined_leaf_li.contains(leaf_idx))
    {
      continue;
    }
    entry.placed = true;
    if entry.derived {
      derived_li.push(entry.expr);
      continue;
    }
    has_real_equi |= matches!(
      plan.expr_ir().node(entry.expr),
      Some(ExprNode::Binary {
        op: BinaryOp::Eq,
        ..
      })
    );
    on_li.push(remapper.remap(
      plan,
      entry.expr,
      &local_map,
      &ctx.sub_root_map,
      &mut remapped_outer,
    )?);
  }
  if !has_real_equi {
    for expr in derived_li {
      on_li.push(remapper.remap(
        plan,
        expr,
        &local_map,
        &ctx.sub_root_map,
        &mut remapped_outer,
      )?);
    }
  }

  let on = if on_li.is_empty() {
    None
  } else {
    Some(and_conjunct_li(plan, &on_li)?)
  };
  let kind = if on.is_some() {
    JoinKind::Inner
  } else {
    JoinKind::Cross
  };
  let join_id = plan
    .push_node(PlanNode::Join(JoinNode {
      kind,
      left: probe.plan_id,
      right: build.plan_id,
      on,
    }))
    .ok()?;
  let phys_kind = if on.is_some() && jp.kind != JoinKindPlan::NestedLoopJoin {
    jp.kind
  } else if on.is_some() {
    JoinKindPlan::HashJoin
  } else {
    JoinKindPlan::NestedLoopJoin
  };
  ctx.join_kind_li.insert(join_id, phys_kind);
  if jp.use_index_join {
    ctx.index_join_li.insert(join_id);
  }
  if let Some(hint) = jp.runtime_filter.clone() {
    ctx.runtime_filter_li.insert(join_id, hint);
  }

  Some(MaterializedNode {
    plan_id: join_id,
    leaf_li: combined_leaf_li,
    width: probe.width + build.width,
    offset_li,
  })
}

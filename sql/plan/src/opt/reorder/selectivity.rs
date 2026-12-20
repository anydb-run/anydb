//! Single-relation filter and join-edge selectivity estimators.

use anydb_base::{ColId, Datum, SqlType, TableId, strinc};
use anydb_expr::{BinaryOp, ExprId, ExprNode, FuncId};
use anydb_index::{IndexKeyBuf, encode_key_col_into};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use super::cost::{ColSource, EdgeEstimate};
use crate::{
  catalog::StatsCatalogSpi,
  ir::{BoundValue, ExprTy, PlanId, PlanIr, PlanNode, PlanRef, Slot},
  opt::{pipeline::DEFAULT_POINT_SELECTIVITY, splitter::conjunct_li, stat::ColumnStat},
};

pub(super) fn estimate_pred_selectivity(
  plan: &PlanRef<'_>,
  expr: ExprId,
  src_li: &[ColSource],
  stats: &dyn StatsCatalogSpi,
) -> f64 {
  let Some(node) = plan.expr.node(expr) else {
    return 0.33;
  };
  match node {
    ExprNode::Bool(true) => 1.0,
    ExprNode::Bool(false) => 1e-9,
    ExprNode::And(left, right) => {
      let l = estimate_pred_selectivity(plan, *left, src_li, stats);
      let r = estimate_pred_selectivity(plan, *right, src_li, stats);
      (l * r).clamp(1e-9, 1.0)
    }
    ExprNode::Or(left, right) => {
      let l = estimate_pred_selectivity(plan, *left, src_li, stats);
      let r = estimate_pred_selectivity(plan, *right, src_li, stats);
      (l + r - l * r).clamp(1e-9, 1.0)
    }
    ExprNode::Not(inner) => {
      (1.0 - estimate_pred_selectivity(plan, *inner, src_li, stats)).clamp(1e-9, 1.0)
    }
    ExprNode::Binary { op, left, right } => {
      estimate_binary_selectivity(plan, *op, *left, *right, src_li, stats)
    }
    _ => 0.33,
  }
}

fn estimate_binary_selectivity(
  plan: &PlanRef<'_>,
  op: BinaryOp,
  left: ExprId,
  right: ExprId,
  src_li: &[ColSource],
  stats: &dyn StatsCatalogSpi,
) -> f64 {
  let (col_slot, val_expr, flipped) = if let Some((slot, _)) = unwrap_col_slot(plan, left) {
    (slot, right, false)
  } else if let Some((slot, _)) = unwrap_col_slot(plan, right) {
    (slot, left, true)
  } else {
    return 0.33;
  };
  let eff_op = if flipped { flip_cmp(op) } else { op };
  let Some(col_stat) = src_li
    .get(col_slot)
    .copied()
    .flatten()
    .and_then(|(table_id, col_id)| stats.col_stat(table_id, col_id))
  else {
    return match eff_op {
      BinaryOp::Eq => DEFAULT_POINT_SELECTIVITY,
      BinaryOp::Like | BinaryOp::LikeInsensitive => estimate_like_fallback(plan, val_expr),
      _ => 0.33,
    };
  };
  match eff_op {
    BinaryOp::Eq => estimate_eq_const_sel(plan, col_stat, val_expr),
    BinaryOp::Ne => (1.0 - estimate_eq_const_sel(plan, col_stat, val_expr)).clamp(1e-9, 1.0),
    BinaryOp::Like | BinaryOp::LikeInsensitive => estimate_like_sel(
      plan,
      col_stat,
      val_expr,
      eff_op == BinaryOp::LikeInsensitive,
    ),
    BinaryOp::Lt | BinaryOp::Le => match const_f64(plan, val_expr) {
      Some(high) => col_stat
        .selectivity_range(None, Some(high))
        .clamp(1e-9, 1.0),
      None => 0.33,
    },
    BinaryOp::Gt | BinaryOp::Ge => match const_f64(plan, val_expr) {
      Some(low) => col_stat.selectivity_range(Some(low), None).clamp(1e-9, 1.0),
      None => 0.33,
    },
    _ => 0.25,
  }
}

/// PostgreSQL fallback selectivity for a pattern without usable prefix bounds.
const DEFAULT_MATCH_SELECTIVITY: f64 = 0.005;

fn estimate_like_fallback(plan: &PlanRef<'_>, val_expr: ExprId) -> f64 {
  match const_text(plan, val_expr) {
    Some(pattern) if !pattern.contains(['%', '_']) => DEFAULT_POINT_SELECTIVITY,
    _ => DEFAULT_MATCH_SELECTIVITY,
  }
}

/// Estimates a `LIKE` / `ILIKE` predicate from a constant pattern.
///
/// A fixed prefix narrower than the whole pattern uses the column's
/// memcomparable byte histogram; a leading wildcard, non-constant pattern, or
/// un-encodable bound falls back to PostgreSQL's `DEFAULT_MATCH_SEL` instead
/// of a coarse constant, so wildcard filters still drive join ordering.
fn estimate_like_sel(
  plan: &PlanRef<'_>,
  col_stat: &ColumnStat,
  val_expr: ExprId,
  case_insensitive: bool,
) -> f64 {
  let non_null = (1.0 - col_stat.null_frac).clamp(0.0, 1.0);
  let Some(pattern) = const_text(plan, val_expr) else {
    return (DEFAULT_MATCH_SELECTIVITY * non_null).clamp(1e-9, 1.0);
  };
  if !pattern.contains(['%', '_']) {
    return estimate_eq_const_sel(plan, col_stat, val_expr);
  }
  if !case_insensitive
    && !pattern.contains('\\')
    && let Some(end) = pattern.find(['%', '_'])
    && end > 0
  {
    let prefix = &pattern[..end];
    let mut lo_buf = IndexKeyBuf::new();
    if encode_key_col_into(Datum::Text(prefix), &mut lo_buf).is_ok()
      && let Some(next) = strinc(prefix.as_bytes())
    {
      let mut hi_buf = IndexKeyBuf::new();
      if encode_key_col_into(Datum::Bytea(&next), &mut hi_buf).is_ok() {
        let sel =
          col_stat.selectivity_range_bytes(Some(lo_buf.as_slice()), Some(hi_buf.as_slice()));
        if sel > 0.0 {
          return (sel * non_null).clamp(1e-9, 1.0);
        }
      }
    }
  }
  (DEFAULT_MATCH_SELECTIVITY * non_null).clamp(1e-9, 1.0)
}

fn estimate_eq_const_sel(plan: &PlanRef<'_>, col_stat: &ColumnStat, val_expr: ExprId) -> f64 {
  let non_null = (1.0 - col_stat.null_frac).clamp(0.0, 1.0);
  if let Some(top_n) = &col_stat.top_n
    && let Some(key) = const_mcv_key(plan, val_expr)
    && let Some(sel) = top_n.selectivity_eq(&key)
  {
    return (sel * non_null).clamp(1e-9, 1.0);
  }
  if let Some(val) = const_f64(plan, val_expr)
    && col_stat.sketch.is_some()
  {
    return col_stat.selectivity_eq(val).clamp(1e-9, 1.0);
  }
  if col_stat.ndv > 0 {
    return ((1.0 / col_stat.ndv as f64) * non_null).clamp(1e-9, 1.0);
  }
  DEFAULT_POINT_SELECTIVITY
}

fn const_text(plan: &PlanRef<'_>, mut expr: ExprId) -> Option<String> {
  loop {
    match plan.expr.node(expr)? {
      ExprNode::Cast { arg, .. } => expr = *arg,
      ExprNode::FuncCall {
        id: FuncId::Rtrim,
        arg_li,
      } => match plan.expr.arg_slice(arg_li.clone())? {
        [only] => expr = *only,
        _ => return None,
      },
      _ => break,
    }
  }
  match plan.expr.node(expr)? {
    ExprNode::Text(text) => Some((*text).to_string()),
    ExprNode::Param(slot) => match plan.slot_li.get(*slot as usize)? {
      Slot::Literal(BoundValue::Text(text)) => Some(text.clone()),
      _ => None,
    },
    _ => None,
  }
}

const BOOL_TY: ExprTy = ExprTy {
  sql_type: SqlType::Bool,
  nullable: true,
};

const MAX_CLOSURE_LEAF: usize = 8;

type EqClass = (Vec<(usize, u32, ExprTy)>, HashSet<(usize, usize)>);

/// Result of transitive equality closure over two-relation equi-join edges.
pub(super) struct TransitiveEqOut {
  /// Synthesized missing `(expr_id, leaf_a, leaf_b)` equalities.
  pub(super) derived_li: Vec<(ExprId, usize, usize)>,
  /// Equivalence-class bitmask per participating `(slot, sql_type)`.
  pub(super) slot_class_map: HashMap<(u32, SqlType), u64>,
}

/// Derives missing pairwise equi-join equalities from equivalence classes of
/// direct same-type column equalities so star schemas (such as TPC-H Q9) can
/// join selective dimensions before probing the large fact table.
pub(super) fn derive_transitive_eq_li(
  plan: &mut PlanIr,
  leaf_span_li: &[(usize, usize)],
  pair_pred_li: &[(ExprId, usize, usize)],
) -> TransitiveEqOut {
  let empty = TransitiveEqOut {
    derived_li: Vec::new(),
    slot_class_map: HashMap::new(),
  };
  if leaf_span_li.len() < 3 || pair_pred_li.len() < 2 {
    return empty;
  }
  let mut slot_to_node: HashMap<(u32, SqlType), usize> = HashMap::new();
  let mut node_li: Vec<(usize, u32, ExprTy)> = Vec::new();
  let mut parent: Vec<usize> = Vec::new();
  let mut raw_edge_li: Vec<(usize, usize, usize)> = Vec::new();

  {
    let plan_ref = plan.as_ref();
    for &(expr, leaf_a, leaf_b) in pair_pred_li {
      let Some(ExprNode::Binary {
        op: BinaryOp::Eq,
        left,
        right,
      }) = plan_ref.expr.node(expr)
      else {
        continue;
      };
      let (Some(ExprNode::Column(ls)), Some(ExprNode::Column(rs))) =
        (plan_ref.expr.node(*left), plan_ref.expr.node(*right))
      else {
        continue;
      };
      let l_ty = plan_ref.expr_ty(*left);
      let r_ty = plan_ref.expr_ty(*right);
      if l_ty.sql_type == SqlType::Unknown || l_ty.sql_type != r_ty.sql_type {
        continue;
      }
      let Some(l_leaf) = slot_leaf_idx(leaf_span_li, *ls as usize) else {
        continue;
      };
      let Some(r_leaf) = slot_leaf_idx(leaf_span_li, *rs as usize) else {
        continue;
      };
      if l_leaf == r_leaf || (l_leaf.min(r_leaf), l_leaf.max(r_leaf)) != (leaf_a, leaf_b) {
        continue;
      }
      let li = register_eq_node(&mut slot_to_node, &mut node_li, &mut parent, l_leaf, *ls, l_ty);
      let ri = register_eq_node(&mut slot_to_node, &mut node_li, &mut parent, r_leaf, *rs, r_ty);
      union_eq(&mut parent, li, ri);
      raw_edge_li.push((li, leaf_a, leaf_b));
    }
  }

  let mut class_map: HashMap<usize, EqClass> = HashMap::new();
  for (idx, &info) in node_li.iter().enumerate() {
    let root = find_eq(&mut parent, idx);
    let entry = class_map.entry(root).or_default();
    if !entry.0.iter().any(|&(leaf, _, _)| leaf == info.0) {
      entry.0.push(info);
    }
  }
  for (node_idx, leaf_a, leaf_b) in raw_edge_li {
    let root = find_eq(&mut parent, node_idx);
    if let Some(entry) = class_map.get_mut(&root) {
      entry.1.insert((leaf_a, leaf_b));
    }
  }

  let mut derived_li: Vec<(ExprId, usize, usize)> = Vec::new();
  let mut class_bit_map: HashMap<usize, u64> = HashMap::new();
  let mut next_bit = 0u32;
  let mut root_li: Vec<usize> = class_map.keys().copied().collect();
  root_li.sort_unstable();
  for root in root_li {
    let Some((mut rep_li, existing_set)) = class_map.remove(&root) else {
      continue;
    };
    if rep_li.len() < 3 || rep_li.len() > MAX_CLOSURE_LEAF {
      continue;
    }
    if next_bit < u64::BITS {
      class_bit_map.insert(root, 1u64 << next_bit);
      next_bit = next_bit.saturating_add(1);
    }
    rep_li.sort_unstable_by_key(|&(leaf, _, _)| leaf);
    for (i, &(la, slot_a, ty_a)) in rep_li.iter().enumerate() {
      for &(lb, slot_b, ty_b) in &rep_li[i + 1..] {
        if existing_set.contains(&(la, lb)) {
          continue;
        }
        let Ok(left) = plan.push_expr(ExprNode::Column(slot_a), ty_a) else {
          continue;
        };
        let Ok(right) = plan.push_expr(ExprNode::Column(slot_b), ty_b) else {
          continue;
        };
        let Ok(eq) = plan.push_expr(
          ExprNode::Binary {
            op: BinaryOp::Eq,
            left,
            right,
          },
          BOOL_TY,
        ) else {
          continue;
        };
        derived_li.push((eq, la, lb));
      }
    }
  }
  let mut slot_class_map: HashMap<(u32, SqlType), u64> = HashMap::new();
  for (key, node_idx) in slot_to_node {
    let root = find_eq(&mut parent, node_idx);
    if let Some(&bit) = class_bit_map.get(&root) {
      slot_class_map.insert(key, bit);
    }
  }
  TransitiveEqOut {
    derived_li,
    slot_class_map,
  }
}

fn slot_leaf_idx(leaf_span_li: &[(usize, usize)], slot: usize) -> Option<usize> {
  leaf_span_li
    .iter()
    .position(|&(start, end)| slot >= start && slot < end)
}

fn register_eq_node(
  map: &mut HashMap<(u32, SqlType), usize>,
  node_li: &mut Vec<(usize, u32, ExprTy)>,
  parent: &mut Vec<usize>,
  leaf: usize,
  slot: u32,
  ty: ExprTy,
) -> usize {
  if let Some(&idx) = map.get(&(slot, ty.sql_type)) {
    return idx;
  }
  let idx = node_li.len();
  node_li.push((leaf, slot, ty));
  parent.push(idx);
  map.insert((slot, ty.sql_type), idx);
  idx
}

fn find_eq(parent: &mut [usize], mut x: usize) -> usize {
  while parent[x] != x {
    parent[x] = parent[parent[x]];
    x = parent[x];
  }
  x
}

fn union_eq(parent: &mut [usize], a: usize, b: usize) {
  let ra = find_eq(parent, a);
  let rb = find_eq(parent, b);
  if ra != rb {
    parent[rb] = ra;
  }
}

/// Resolved slot endpoints for [`estimate_join_edge_from_slots`].
pub(super) struct SlotEdgeInput<'a> {
  pub(super) key_nullable: bool,
  pub(super) l_slot: usize,
  pub(super) l_ty: SqlType,
  pub(super) r_slot: usize,
  pub(super) r_ty: SqlType,
  pub(super) left_src_li: &'a [ColSource],
  pub(super) right_src_li: &'a [ColSource],
  pub(super) stats: &'a dyn StatsCatalogSpi,
}

/// Estimates join selectivity and key metadata from already-resolved slots.
pub(super) fn estimate_join_edge_from_slots(input: SlotEdgeInput<'_>) -> EdgeEstimate {
  let SlotEdgeInput {
    key_nullable,
    l_slot,
    l_ty,
    r_slot,
    r_ty,
    left_src_li,
    right_src_li,
    stats,
  } = input;
  let left_width = left_src_li.len();
  let (l_src, r_src) = match (l_slot < left_width, r_slot < left_width) {
    (true, false) => (
      left_src_li.get(l_slot).copied().flatten(),
      right_src_li.get(r_slot - left_width).copied().flatten(),
    ),
    (false, true) => (
      left_src_li.get(r_slot).copied().flatten(),
      right_src_li.get(l_slot - left_width).copied().flatten(),
    ),
    _ => (None, None),
  };
  let ndv_l = l_src.and_then(|(tid, cid)| effective_ndv(stats, tid, cid));
  let ndv_r = r_src.and_then(|(tid, cid)| effective_ndv(stats, tid, cid));
  let selectivity = match (ndv_l, ndv_r) {
    (Some(a), Some(b)) => (1.0 / a.max(b).max(1) as f64).clamp(1e-9, 1.0),
    (Some(n), None) | (None, Some(n)) => (1.0 / n.max(1) as f64).clamp(1e-9, 1.0),
    (None, None) => DEFAULT_POINT_SELECTIVITY,
  };
  let key_type = if l_ty == SqlType::Unknown { r_ty } else { l_ty };
  EdgeEstimate {
    equi: true,
    selectivity,
    key_type,
    key_nullable,
    left_key: l_src,
    right_key: r_src,
  }
}

/// Estimates join selectivity and key metadata for a 2-side join predicate.
pub(super) fn estimate_join_edge(
  plan: &PlanRef<'_>,
  expr: ExprId,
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
  let (Some((l_slot, l_ty)), Some((r_slot, r_ty))) =
    (unwrap_col_slot(plan, *left), unwrap_col_slot(plan, *right))
  else {
    return default_est;
  };
  let key_nullable = plan.expr_ty(*left).nullable || plan.expr_ty(*right).nullable;
  estimate_join_edge_from_slots(SlotEdgeInput {
    key_nullable,
    l_slot,
    l_ty,
    r_slot,
    r_ty,
    left_src_li,
    right_src_li,
    stats,
  })
}

/// Estimates combined selectivity of a `Join.on` expression.
pub(super) fn estimate_join_on_selectivity(
  plan: &PlanRef<'_>,
  on: ExprId,
  left_src_li: &[ColSource],
  right_src_li: &[ColSource],
  stats: &dyn StatsCatalogSpi,
) -> f64 {
  let left_width = left_src_li.len();
  let mut est_li = Vec::new();
  let mut combined_src_li: Option<Vec<ColSource>> = None;
  for conj in conjunct_li(plan, on) {
    let mut uses_left = false;
    let mut uses_right = false;
    scan_expr_sides(plan, conj, left_width, &mut uses_left, &mut uses_right);
    let est = match (uses_left, uses_right) {
      (true, true) => estimate_join_edge(plan, conj, left_src_li, right_src_li, stats),
      (true, false) => non_join_estimate(estimate_pred_selectivity(
        plan,
        conj,
        left_src_li,
        stats,
      )),
      (false, true) => {
        let combined = combined_src_li.get_or_insert_with(|| {
          let mut combined = Vec::with_capacity(left_width + right_src_li.len());
          combined.extend_from_slice(left_src_li);
          combined.extend_from_slice(right_src_li);
          combined
        });
        non_join_estimate(estimate_pred_selectivity(plan, conj, combined, stats))
      }
      (false, false) => {
        let sel = if matches!(plan.expr.node(conj), Some(ExprNode::Bool(false))) {
          1e-9
        } else {
          1.0
        };
        non_join_estimate(sel)
      }
    };
    est_li.push(est);
  }
  combine_join_selectivity(stats, &est_li, left_src_li, right_src_li)
}

fn non_join_estimate(selectivity: f64) -> EdgeEstimate {
  EdgeEstimate {
    equi: false,
    selectivity,
    key_type: SqlType::Int8,
    key_nullable: false,
    left_key: None,
    right_key: None,
  }
}

/// Combines the estimates of one relation pair, applying the primary/unique
/// key row-bound when equality predicates cover every column of a unique key
/// on any input table and deduplicating redundant transitive equi-edges.
pub(super) fn combine_join_selectivity(
  stats: &dyn StatsCatalogSpi,
  est_li: &[EdgeEstimate],
  _left_src_li: &[ColSource],
  _right_src_li: &[ColSource],
) -> f64 {
  let mut left_by_tbl: HashMap<TableId, Vec<ColId>> = HashMap::new();
  let mut right_by_tbl: HashMap<TableId, Vec<ColId>> = HashMap::new();
  for est in est_li.iter().filter(|est| est.equi) {
    if let Some((tid, col_id)) = est.left_key {
      left_by_tbl.entry(tid).or_default().push(col_id);
    }
    if let Some((tid, col_id)) = est.right_key {
      right_by_tbl.entry(tid).or_default().push(col_id);
    }
  }
  let mut covered_left: HashSet<(TableId, ColId)> = HashSet::new();
  let mut covered_right: HashSet<(TableId, ColId)> = HashSet::new();
  let mut constraint: Option<f64> = None;
  for (by_tbl, covered) in [
    (&left_by_tbl, &mut covered_left),
    (&right_by_tbl, &mut covered_right),
  ] {
    for (&tid, col_li) in by_tbl {
      let mut col_set = HashSet::new();
      if let Some(sel) = unique_key_bound(stats, tid, col_li, &mut col_set) {
        constraint = Some(constraint.map_or(sel, |old| old.min(sel)));
        for col_id in col_set {
          covered.insert((tid, col_id));
        }
      }
    }
  }
  // Propagate unique-key coverage to partner keys so transitive copies
  // sharing an already-covered column are not multiplied a second time.
  for est in est_li.iter().filter(|est| est.equi) {
    let hit_l = est.left_key.is_some_and(|k| covered_left.contains(&k));
    let hit_r = est.right_key.is_some_and(|k| covered_right.contains(&k));
    if hit_l && let Some(rk) = est.right_key {
      covered_right.insert(rk);
    }
    if hit_r && let Some(lk) = est.left_key {
      covered_left.insert(lk);
    }
  }
  let mut rest = 1.0_f64;
  let mut best_left: HashMap<(TableId, ColId), f64> = HashMap::new();
  let mut best_right: HashMap<(TableId, ColId), f64> = HashMap::new();
  let mut equi_extra_li: Vec<&EdgeEstimate> = Vec::new();
  for est in est_li {
    if !est.equi {
      rest *= est.selectivity.clamp(1e-9, 1.0);
      continue;
    }
    let covered = est.left_key.is_some_and(|k| covered_left.contains(&k))
      || est.right_key.is_some_and(|k| covered_right.contains(&k));
    if covered {
      continue;
    }
    let sel = est.selectivity.clamp(1e-9, 1.0);
    if est.left_key.is_none() && est.right_key.is_none() {
      rest *= sel;
      continue;
    }
    if let Some(lk) = est.left_key {
      let entry = best_left.entry(lk).or_insert(sel);
      *entry = (*entry).min(sel);
    }
    if let Some(rk) = est.right_key {
      let entry = best_right.entry(rk).or_insert(sel);
      *entry = (*entry).min(sel);
    }
    equi_extra_li.push(est);
  }
  let mut used_left: HashSet<(TableId, ColId)> = HashSet::new();
  let mut used_right: HashSet<(TableId, ColId)> = HashSet::new();
  for est in equi_extra_li {
    let dup_l = est.left_key.is_some_and(|k| used_left.contains(&k));
    let dup_r = est.right_key.is_some_and(|k| used_right.contains(&k));
    if dup_l || dup_r {
      continue;
    }
    let mut sel = est.selectivity.clamp(1e-9, 1.0);
    if let Some(lk) = est.left_key {
      used_left.insert(lk);
      sel = sel.min(best_left.get(&lk).copied().unwrap_or(sel));
    }
    if let Some(rk) = est.right_key {
      used_right.insert(rk);
      sel = sel.min(best_right.get(&rk).copied().unwrap_or(sel));
    }
    rest *= sel;
  }
  (constraint.unwrap_or(1.0) * rest).clamp(1e-9, 1.0)
}

fn unique_key_bound(
  stats: &dyn StatsCatalogSpi,
  table_id: TableId,
  join_col_li: &[ColId],
  covered: &mut HashSet<ColId>,
) -> Option<f64> {
  if join_col_li.is_empty() || stats.table_stat(table_id).is_none() {
    return None;
  }
  let rows = stats.table_row_cnt(table_id).max(1.0);
  let mut bound: Option<f64> = None;
  for key in stats.unique_key_li(table_id) {
    if key.len() < 2 || !key.iter().all(|col_id| join_col_li.contains(col_id)) {
      continue;
    }
    covered.extend(key.iter().copied());
    let sel = (1.0 / rows).clamp(1e-9, 1.0);
    bound = Some(bound.map_or(sel, |old: f64| old.min(sel)));
  }
  bound
}

fn scan_expr_sides(
  plan: &PlanRef<'_>,
  root: ExprId,
  left_width: usize,
  uses_left: &mut bool,
  uses_right: &mut bool,
) {
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    let Some(node) = plan.expr.node(id) else {
      continue;
    };
    match node {
      ExprNode::Column(slot) => {
        if (*slot as usize) < left_width {
          *uses_left = true;
        } else {
          *uses_right = true;
        }
      }
      ExprNode::Unary { arg, .. } | ExprNode::Not(arg) | ExprNode::Cast { arg, .. } => {
        stack.push(*arg);
      }
      ExprNode::Binary { left, right, .. }
      | ExprNode::And(left, right)
      | ExprNode::Or(left, right)
      | ExprNode::IsDistinct { left, right, .. }
      | ExprNode::NullIf(left, right) => {
        stack.push(*left);
        stack.push(*right);
      }
      ExprNode::Case { when_li, default } => {
        stack.push(*default);
        if let Some(slice) = plan.expr.arg_slice(when_li.clone()) {
          stack.extend_from_slice(slice);
        }
      }
      ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
        if let Some(slice) = plan.expr.arg_slice(range.clone()) {
          stack.extend_from_slice(slice);
        }
      }
      ExprNode::Param(slot) => {
        if let Some(Slot::Subquery(sub)) = plan.slot_li.get(*slot as usize)
          && let Some(slice) = plan.expr.arg_slice(sub.left_li.clone())
        {
          stack.extend_from_slice(slice);
        }
      }
      _ => {}
    }
  }
}

pub(super) fn effective_ndv(stats: &dyn StatsCatalogSpi, table_id: TableId, col_id: ColId) -> Option<u64> {
  let col_stat = stats.col_stat(table_id, col_id)?;
  let row_cap = stats
    .table_stat(table_id)
    .map_or(u64::MAX, |t| t.row_cnt.max(1));
  Some(col_stat.ndv.max(1).min(row_cap))
}

pub(super) fn unwrap_col_slot(plan: &PlanRef<'_>, mut expr: ExprId) -> Option<(usize, SqlType)> {
  while let Some(node) = plan.expr.node(expr) {
    match node {
      ExprNode::Column(slot) => return Some((*slot as usize, plan.expr_ty(expr).sql_type)),
      ExprNode::Cast { arg, .. } => expr = *arg,
      _ => return None,
    }
  }
  None
}

const fn flip_cmp(op: BinaryOp) -> BinaryOp {
  match op {
    BinaryOp::Lt => BinaryOp::Gt,
    BinaryOp::Le => BinaryOp::Ge,
    BinaryOp::Gt => BinaryOp::Lt,
    BinaryOp::Ge => BinaryOp::Le,
    other => other,
  }
}

pub(super) fn const_f64(plan: &PlanRef<'_>, mut expr: ExprId) -> Option<f64> {
  while let Some(ExprNode::Cast { arg, .. }) = plan.expr.node(expr) {
    expr = *arg;
  }
  match plan.expr.node(expr)? {
    ExprNode::Int1(v) => Some(f64::from(*v)),
    ExprNode::Uint1(v) => Some(f64::from(*v)),
    ExprNode::Int2(v) => Some(f64::from(*v)),
    ExprNode::Uint2(v) => Some(f64::from(*v)),
    ExprNode::Int4(v) => Some(f64::from(*v)),
    ExprNode::Uint4(v) => Some(f64::from(*v)),
    ExprNode::Int8(v) => Some(*v as f64),
    ExprNode::Uint8(v) => Some(*v as f64),
    ExprNode::Float4(v) => Some(f64::from(*v)),
    ExprNode::Float8(v) => Some(*v),
    ExprNode::Param(slot) => match plan.slot_li.get(*slot as usize)? {
      Slot::Literal(BoundValue::Numeric(text)) => text.trim().parse::<f64>().ok(),
      _ => None,
    },
    _ => None,
  }
}

fn const_mcv_key(plan: &PlanRef<'_>, mut expr: ExprId) -> Option<Vec<u8>> {
  while let Some(ExprNode::Cast { arg, .. }) = plan.expr.node(expr) {
    expr = *arg;
  }
  match plan.expr.node(expr)? {
    ExprNode::Text(s) => Some(s.as_bytes().to_vec()),
    ExprNode::Int1(v) => Some(v.to_string().into_bytes()),
    ExprNode::Uint1(v) => Some(v.to_string().into_bytes()),
    ExprNode::Int2(v) => Some(v.to_string().into_bytes()),
    ExprNode::Uint2(v) => Some(v.to_string().into_bytes()),
    ExprNode::Int4(v) => Some(v.to_string().into_bytes()),
    ExprNode::Uint4(v) => Some(v.to_string().into_bytes()),
    ExprNode::Int8(v) => Some(v.to_string().into_bytes()),
    ExprNode::Uint8(v) => Some(v.to_string().into_bytes()),
    ExprNode::Param(slot) => match plan.slot_li.get(*slot as usize)? {
      Slot::Literal(val) => Some(val.text().into_bytes()),
      _ => None,
    },
    _ => None,
  }
}

pub(super) fn plan_child_li(node: &PlanNode) -> Vec<PlanId> {
  match node {
    PlanNode::Filter { input, .. }
    | PlanNode::Project { input, .. }
    | PlanNode::Limit { input, .. }
    | PlanNode::Distinct { input, .. }
    | PlanNode::Sort { input, .. }
    | PlanNode::Lateral { input, .. }
    | PlanNode::CteRef(input) => vec![*input],
    PlanNode::Aggregate(agg) => vec![agg.input],
    PlanNode::Window(win) => vec![win.input],
    PlanNode::Join(join) => vec![join.left, join.right],
    PlanNode::SetOp { left, right, .. } => vec![*left, *right],
    _ => Vec::new(),
  }
}

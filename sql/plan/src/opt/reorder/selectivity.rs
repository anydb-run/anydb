//! Single-relation filter and join-edge selectivity estimators.

use core::str::FromStr;

use anydb_base::{ColId, Datum, OwnedDatum, SqlDecimal, SqlType, TableId, strinc};
use anydb_expr::{BinaryOp, EvalCtx, ExprId, ExprNode, FuncId, UnaryOp, cast_datum, datum_to_text};
use anydb_index::{IndexKeyBuf, encode_key_col_into};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use super::cost::{ColSource, EdgeEstimate};
use crate::{
  catalog::StatsCatalogSpi,
  ir::{BoundValue, ExprTy, PlanId, PlanIr, PlanNode, PlanRef, Slot},
  opt::{
    pipeline::DEFAULT_POINT_SELECTIVITY,
    splitter::{conjunct_li, visit_expr},
    stat::ColumnStat,
  },
};

/// Maximum number of conjuncts weighted by TiDB-style exponential backoff.
const MAX_EXP_BACKOFF_COLS: usize = 4;

pub(super) fn estimate_pred_selectivity(
  plan: &PlanRef<'_>,
  expr: ExprId,
  src_li: &[ColSource],
  stats: &dyn StatsCatalogSpi,
) -> f64 {
  match plan.expr.node(expr) {
    Some(ExprNode::Bool(true)) => 1.0,
    Some(ExprNode::Bool(false)) => 1e-9,
    Some(ExprNode::And(..)) => exponential_backoff(
      conjunct_li(plan, expr)
        .into_iter()
        .map(|conj| estimate_pred_selectivity(plan, conj, src_li, stats))
        .collect(),
    ),
    Some(ExprNode::Or(left, right)) => {
      let l = estimate_pred_selectivity(plan, *left, src_li, stats);
      let r = estimate_pred_selectivity(plan, *right, src_li, stats);
      (l + r - l * r).clamp(1e-9, 1.0)
    }
    Some(ExprNode::Not(inner)) => {
      (1.0 - estimate_pred_selectivity(plan, *inner, src_li, stats)).clamp(1e-9, 1.0)
    }
    Some(ExprNode::Binary { op, left, right }) => {
      estimate_binary_selectivity(plan, *op, *left, *right, src_li, stats)
    }
    _ => 0.33,
  }
}

/// Combines conjunct selectivities with TiDB's exponential backoff:
/// `s_0 * s_1^(1/2) * s_2^(1/4) * s_3^(1/8)` after sorting ascending.
fn exponential_backoff(mut sel_li: Vec<f64>) -> f64 {
  if sel_li.is_empty() {
    return 1.0;
  }
  sel_li.sort_unstable_by(f64::total_cmp);
  let mut acc = sel_li[0].clamp(1e-9, 1.0);
  for (idx, &raw) in sel_li.iter().enumerate().take(MAX_EXP_BACKOFF_COLS).skip(1) {
    let val = (0..idx).fold(raw.clamp(1e-9, 1.0), |v, _| v.sqrt());
    acc *= val;
  }
  acc.clamp(1e-9, 1.0)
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
    BinaryOp::Lt | BinaryOp::Le => estimate_range_const_sel(plan, col_stat, val_expr, true),
    BinaryOp::Gt | BinaryOp::Ge => estimate_range_const_sel(plan, col_stat, val_expr, false),
    _ => 0.25,
  }
}

fn estimate_range_const_sel(
  plan: &PlanRef<'_>,
  col_stat: &ColumnStat,
  val_expr: ExprId,
  is_upper: bool,
) -> f64 {
  if col_stat.byte_histogram.is_some()
    && let Some(key) = const_mcv_key(plan, val_expr, col_stat.kind)
  {
    let (lo, hi) = if is_upper { (None, Some(key.as_slice())) } else { (Some(key.as_slice()), None) };
    return col_stat.selectivity_range_bytes(lo, hi).clamp(1e-9, 1.0);
  }
  if col_stat.histogram.is_some()
    && let Some(val) = const_f64(plan, val_expr)
  {
    let (lo, hi) = if is_upper { (None, Some(val)) } else { (Some(val), None) };
    return col_stat.selectivity_range(lo, hi).clamp(1e-9, 1.0);
  }
  0.33
}

/// Fallback selectivity for a pattern without usable prefix bounds.
///
/// Calibrated to 0.05 (5%) instead of PostgreSQL's 0.005 so leading-wildcard
/// filters such as TPC-H Q9's `p_name LIKE '%green%'` are not underestimated
/// by ~10x during multi-way join ordering.
const DEFAULT_MATCH_SELECTIVITY: f64 = 0.05;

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
/// un-encodable bound falls back to [`DEFAULT_MATCH_SELECTIVITY`].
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
  if let Some(key) = const_mcv_key(plan, val_expr, col_stat.kind) {
    if let Some(top_n) = &col_stat.top_n
      && let Some(sel) = top_n.selectivity_eq(&key)
    {
      return (sel * non_null).clamp(1e-9, 1.0);
    }
    if col_stat.byte_histogram.is_some() {
      return col_stat.selectivity_eq_bytes(&key).clamp(1e-9, 1.0);
    }
  }
  // Legacy `PST0` stats from `catalog/stat.rs` carry plain-text MCVs without a byte histogram.
  if col_stat.byte_histogram.is_none()
    && let Some(top_n) = &col_stat.top_n
    && let Some(raw) = const_owned_datum(plan, val_expr)
      .and_then(|(d, _)| datum_to_text(d.as_datum()))
      .map(String::into_bytes)
    && let Some(sel) = top_n.selectivity_eq(&raw)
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
      let Some(ExprNode::Binary { op: BinaryOp::Eq, left, right }) = plan_ref.expr.node(expr)
      else {
        continue;
      };
      let (Some(ExprNode::Column(ls)), Some(ExprNode::Column(rs))) =
        (plan_ref.expr.node(*left), plan_ref.expr.node(*right))
      else {
        continue;
      };
      let (l_ty, r_ty) = (plan_ref.expr_ty(*left), plan_ref.expr_ty(*right));
      if l_ty.sql_type == SqlType::Unknown || l_ty.sql_type != r_ty.sql_type {
        continue;
      }
      let (Some(l_leaf), Some(r_leaf)) = (
        slot_leaf_idx(leaf_span_li, *ls as usize),
        slot_leaf_idx(leaf_span_li, *rs as usize),
      ) else {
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
    let entry = class_map.entry(find_eq(&mut parent, idx)).or_default();
    if !entry.0.iter().any(|&(leaf, _, _)| leaf == info.0) {
      entry.0.push(info);
    }
  }
  for (node_idx, leaf_a, leaf_b) in raw_edge_li {
    if let Some(entry) = class_map.get_mut(&find_eq(&mut parent, node_idx)) {
      entry.1.insert((leaf_a, leaf_b));
    }
  }

  let mut derived_li: Vec<(ExprId, usize, usize)> = Vec::new();
  let mut class_bit_map: HashMap<usize, u64> = HashMap::new();
  let mut next_bit = 0u32;
  let mut root_li: Vec<usize> = class_map.keys().copied().collect();
  root_li.sort_unstable();
  for root in root_li {
    let Some((mut rep_li, existing_set)) = class_map.remove(&root) else { continue };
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
        let (Ok(left), Ok(right)) = (
          plan.push_expr(ExprNode::Column(slot_a), ty_a),
          plan.push_expr(ExprNode::Column(slot_b), ty_b),
        ) else {
          continue;
        };
        if let Ok(eq) = plan.push_expr(ExprNode::Binary { op: BinaryOp::Eq, left, right }, BOOL_TY) {
          derived_li.push((eq, la, lb));
        }
      }
    }
  }
  let mut slot_class_map: HashMap<(u32, SqlType), u64> = HashMap::new();
  for (key, node_idx) in slot_to_node {
    if let Some(&bit) = class_bit_map.get(&find_eq(&mut parent, node_idx)) {
      slot_class_map.insert(key, bit);
    }
  }
  TransitiveEqOut { derived_li, slot_class_map }
}

fn slot_leaf_idx(leaf_span_li: &[(usize, usize)], slot: usize) -> Option<usize> {
  leaf_span_li.iter().position(|&(start, end)| slot >= start && slot < end)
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
  let SlotEdgeInput { key_nullable, l_slot, l_ty, r_slot, r_ty, left_src_li, right_src_li, stats } =
    input;
  let lw = left_src_li.len();
  let (l_src, r_src) = match (l_slot < lw, r_slot < lw) {
    (true, false) => (left_src_li.get(l_slot).copied().flatten(), right_src_li.get(r_slot - lw).copied().flatten()),
    (false, true) => (left_src_li.get(r_slot).copied().flatten(), right_src_li.get(l_slot - lw).copied().flatten()),
    _ => (None, None),
  };
  let ndv_l = l_src.and_then(|(tid, cid)| effective_ndv(stats, tid, cid));
  let ndv_r = r_src.and_then(|(tid, cid)| effective_ndv(stats, tid, cid));
  let selectivity = match (ndv_l, ndv_r) {
    (Some(a), Some(b)) => (1.0 / a.max(b).max(1) as f64).clamp(1e-9, 1.0),
    (Some(n), None) | (None, Some(n)) => (1.0 / n.max(1) as f64).clamp(1e-9, 1.0),
    (None, None) => DEFAULT_POINT_SELECTIVITY,
  };
  EdgeEstimate {
    equi: true,
    selectivity,
    key_type: if l_ty == SqlType::Unknown { r_ty } else { l_ty },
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
  let Some(ExprNode::Binary { op: BinaryOp::Eq, left, right }) = plan.expr.node(expr) else {
    return non_join_estimate(0.33);
  };
  let (Some((l_slot, l_ty)), Some((r_slot, r_ty))) =
    (unwrap_col_slot(plan, *left), unwrap_col_slot(plan, *right))
  else {
    return non_join_estimate(0.33);
  };
  let key_nullable = plan.expr_ty(*left).nullable || plan.expr_ty(*right).nullable;
  estimate_join_edge_from_slots(SlotEdgeInput {
    key_nullable, l_slot, l_ty, r_slot, r_ty, left_src_li, right_src_li, stats,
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
    let (mut uses_left, mut uses_right) = (false, false);
    scan_expr_sides(plan, conj, left_width, &mut uses_left, &mut uses_right);
    let est = match (uses_left, uses_right) {
      (true, true) => estimate_join_edge(plan, conj, left_src_li, right_src_li, stats),
      (true, false) => non_join_estimate(estimate_pred_selectivity(plan, conj, left_src_li, stats)),
      (false, true) => {
        let combined = combined_src_li.get_or_insert_with(|| {
          let mut combined = Vec::with_capacity(left_width + right_src_li.len());
          combined.extend_from_slice(left_src_li);
          combined.extend_from_slice(right_src_li);
          combined
        });
        non_join_estimate(estimate_pred_selectivity(plan, conj, combined, stats))
      }
      (false, false) => non_join_estimate(if matches!(plan.expr.node(conj), Some(ExprNode::Bool(false))) { 1e-9 } else { 1.0 }),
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
  let (mut left_by_tbl, mut right_by_tbl) =
    (HashMap::<TableId, Vec<ColId>>::new(), HashMap::<TableId, Vec<ColId>>::new());
  for est in est_li.iter().filter(|est| est.equi) {
    if let Some((tid, col_id)) = est.left_key { left_by_tbl.entry(tid).or_default().push(col_id); }
    if let Some((tid, col_id)) = est.right_key { right_by_tbl.entry(tid).or_default().push(col_id); }
  }
  let (mut covered_left, mut covered_right) = (HashSet::new(), HashSet::new());
  let mut constraint: Option<f64> = None;
  for (by_tbl, covered) in [(&left_by_tbl, &mut covered_left), (&right_by_tbl, &mut covered_right)] {
    for (&tid, col_li) in by_tbl {
      let mut col_set = HashSet::new();
      if let Some(sel) = unique_key_bound(stats, tid, col_li, &mut col_set) {
        constraint = Some(constraint.map_or(sel, |old| old.min(sel)));
        covered.extend(col_set.into_iter().map(|col_id| (tid, col_id)));
      }
    }
  }
  // Propagate unique-key coverage to partner keys so transitive copies
  // sharing an already-covered column are not multiplied a second time.
  for est in est_li.iter().filter(|est| est.equi) {
    if est.left_key.is_some_and(|k| covered_left.contains(&k))
      && let Some(rk) = est.right_key
    {
      covered_right.insert(rk);
    }
    if est.right_key.is_some_and(|k| covered_right.contains(&k))
      && let Some(lk) = est.left_key
    {
      covered_left.insert(lk);
    }
  }
  let (mut rest, mut best_left, mut best_right) =
    (1.0_f64, HashMap::<(TableId, ColId), f64>::new(), HashMap::<(TableId, ColId), f64>::new());
  let mut equi_extra_li: Vec<&EdgeEstimate> = Vec::new();
  for est in est_li {
    let sel = est.selectivity.clamp(1e-9, 1.0);
    if !est.equi {
      rest *= sel;
      continue;
    }
    if est.left_key.is_some_and(|k| covered_left.contains(&k))
      || est.right_key.is_some_and(|k| covered_right.contains(&k))
    {
      continue;
    }
    if est.left_key.is_none() && est.right_key.is_none() {
      rest *= sel;
      continue;
    }
    if let Some(lk) = est.left_key { best_left.entry(lk).and_modify(|v| *v = (*v).min(sel)).or_insert(sel); }
    if let Some(rk) = est.right_key { best_right.entry(rk).and_modify(|v| *v = (*v).min(sel)).or_insert(sel); }
    equi_extra_li.push(est);
  }
  let (mut used_left, mut used_right) = (HashSet::new(), HashSet::new());
  for est in equi_extra_li {
    if est.left_key.is_some_and(|k| used_left.contains(&k))
      || est.right_key.is_some_and(|k| used_right.contains(&k))
    {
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
  while let Some(expr) = stack.pop() {
    visit_expr(plan, expr, &mut |_, node| match node {
      ExprNode::Column(slot) => {
        if (*slot as usize) < left_width {
          *uses_left = true;
        } else {
          *uses_right = true;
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
    });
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

fn cast_to_ty(datum: OwnedDatum, from_ty: SqlType, to_ty: SqlType) -> Option<OwnedDatum> {
  let is_text = |t: SqlType| matches!(t, SqlType::Text | SqlType::Varchar | SqlType::Char | SqlType::Bpchar | SqlType::Name);
  if to_ty == SqlType::Unknown || from_ty == to_ty || (is_text(from_ty) && is_text(to_ty)) {
    return Some(datum);
  }
  if to_ty == SqlType::TimestampTz && from_ty != SqlType::TimestampTz {
    return None;
  }
  Some(OwnedDatum::from(cast_datum(datum.as_datum(), to_ty, &EvalCtx::new(&[], &[])).ok()?))
}

pub(super) fn const_f64(plan: &PlanRef<'_>, expr: ExprId) -> Option<f64> {
  match const_owned_datum(plan, expr)?.0 {
    OwnedDatum::Int1(v) => Some(f64::from(v)),
    OwnedDatum::Uint1(v) => Some(f64::from(v)),
    OwnedDatum::Int2(v) => Some(f64::from(v)),
    OwnedDatum::Uint2(v) => Some(f64::from(v)),
    OwnedDatum::Int4(v) => Some(f64::from(v)),
    OwnedDatum::Uint4(v) => Some(f64::from(v)),
    OwnedDatum::Int8(v) => Some(v as f64),
    OwnedDatum::Uint8(v) => Some(v as f64),
    OwnedDatum::Float4(v) => Some(f64::from(v)),
    OwnedDatum::Float8(v) => Some(v),
    OwnedDatum::Numeric(v) => v.to_string().trim().parse::<f64>().ok(),
    _ => None,
  }
}

fn const_owned_datum(plan: &PlanRef<'_>, expr: ExprId) -> Option<(OwnedDatum, SqlType)> {
  match plan.expr.node(expr)? {
    ExprNode::Bool(v) => Some((OwnedDatum::Bool(*v), SqlType::Bool)),
    ExprNode::Int1(v) => Some((OwnedDatum::Int1(*v), SqlType::Int1)),
    ExprNode::Uint1(v) => Some((OwnedDatum::Uint1(*v), SqlType::Uint1)),
    ExprNode::Int2(v) => Some((OwnedDatum::Int2(*v), SqlType::Int2)),
    ExprNode::Uint2(v) => Some((OwnedDatum::Uint2(*v), SqlType::Uint2)),
    ExprNode::Int4(v) => Some((OwnedDatum::Int4(*v), SqlType::Int4)),
    ExprNode::Uint4(v) => Some((OwnedDatum::Uint4(*v), SqlType::Uint4)),
    ExprNode::Int8(v) => Some((OwnedDatum::Int8(*v), SqlType::Int8)),
    ExprNode::Uint8(v) => Some((OwnedDatum::Uint8(*v), SqlType::Uint8)),
    ExprNode::Int128(v) => Some((OwnedDatum::Int128(*v), SqlType::Int128)),
    ExprNode::Uint128(v) => Some((OwnedDatum::Uint128(*v), SqlType::Uint128)),
    ExprNode::Float4(v) => Some((OwnedDatum::Float4(*v), SqlType::Float4)),
    ExprNode::Float8(v) => Some((OwnedDatum::Float8(*v), SqlType::Float8)),
    ExprNode::Text(s) => Some((OwnedDatum::Text((*s).into()), SqlType::Text)),
    ExprNode::Bytea(b) => Some((OwnedDatum::Bytea((*b).into()), SqlType::Bytea)),
    // `encode_key_col_into` encodes `Datum::Uuid` identically to its 16 raw bytes.
    ExprNode::Uuid(u) => Some((OwnedDatum::Bytea(u.as_slice().into()), SqlType::Uuid)),
    ExprNode::Unary { op: UnaryOp::Neg, arg } => {
      let (inner, ty) = const_owned_datum(plan, *arg)?;
      let neg = match inner {
        OwnedDatum::Int1(v) => OwnedDatum::Int1(v.checked_neg()?),
        OwnedDatum::Int2(v) => OwnedDatum::Int2(v.checked_neg()?),
        OwnedDatum::Int4(v) => OwnedDatum::Int4(v.checked_neg()?),
        OwnedDatum::Int8(v) => OwnedDatum::Int8(v.checked_neg()?),
        OwnedDatum::Int128(v) => OwnedDatum::Int128(v.get().checked_neg()?.into()),
        OwnedDatum::Float4(v) => OwnedDatum::Float4(-v),
        OwnedDatum::Float8(v) => OwnedDatum::Float8(-v),
        OwnedDatum::Numeric(v) => OwnedDatum::Numeric(v.neg_val()),
        _ => return None,
      };
      Some((neg, ty))
    }
    ExprNode::Cast { arg, to, .. } => {
      let (inner, inner_ty) = const_owned_datum(plan, *arg)?;
      Some((cast_to_ty(inner, inner_ty, *to)?, *to))
    }
    ExprNode::Param(slot) => match plan.slot_li.get(*slot as usize)? {
      Slot::Literal(BoundValue::Text(s)) => Some((OwnedDatum::Text(s.clone().into()), SqlType::Text)),
      Slot::Literal(BoundValue::Bytea(b)) => Some((OwnedDatum::Bytea(b.clone().into()), SqlType::Bytea)),
      Slot::Literal(BoundValue::Numeric(s)) => {
        Some((OwnedDatum::Numeric(SqlDecimal::from_str(s.trim()).ok()?), SqlType::Numeric))
      }
      Slot::Literal(BoundValue::Date(day)) => Some((OwnedDatum::Date(*day), SqlType::Date)),
      Slot::Literal(BoundValue::Timestamp(micro)) => {
        Some((OwnedDatum::timestamp_micros(*micro)?, SqlType::Timestamp))
      }
      _ => None,
    },
    _ => None,
  }
}

/// Encodes a constant expression into the memcomparable byte format produced by
/// `encode_key_col_into` so `TopN` and `ByteHistogram` lookups match `ANALYZE`.
fn const_mcv_key(plan: &PlanRef<'_>, expr: ExprId, col_ty: SqlType) -> Option<IndexKeyBuf> {
  let (datum, src_ty) = const_owned_datum(plan, expr)?;
  let target = cast_to_ty(datum, src_ty, col_ty)?;
  let mut buf = IndexKeyBuf::new();
  encode_key_col_into(target.as_datum(), &mut buf).ok()?;
  Some(buf)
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

//! Single-relation filter and join-edge selectivity estimators.

use core::cmp::Ordering;

use anydb_base::{ColId, Datum, SqlType, TableId, strinc};
use anydb_expr::{BinaryOp, ExprId, ExprNode, datum_to_text};
use anydb_index::{IndexKeyBuf, encode_key_col_into};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use super::cost::{ColSource, EdgeEstimate, estimate_subtree_row_cnt};
pub(super) use super::{
  eq_closure::derive_transitive_eq_li,
  sel_const::{
    compare_const_expr, const_col_f64, const_f64, const_mcv_key, const_owned_datum, const_text,
    effective_ndv, unwrap_col_slot, unwrap_filter_col_slot,
  },
};
use crate::{
  catalog::StatsCatalogSpi,
  ir::{PlanId, PlanNode, PlanRef, Slot, SubqueryKind, SubqueryRef},
  opt::{
    pipeline::DEFAULT_POINT_SELECTIVITY,
    splitter::{conjunct_li, visit_expr},
    stat::ColumnStat,
  },
};

/// Maximum number of conjuncts weighted by TiDB-style exponential backoff.
const MAX_EXP_BACKOFF_COLS: usize = 4;

/// Fallback selectivity for a closed two-sided range `[lo, hi]` without histograms.
const DEFAULT_CLOSED_RANGE_SELECTIVITY: f64 = 0.10;

pub(super) fn estimate_pred_selectivity(
  plan: &PlanRef<'_>,
  expr: ExprId,
  src_li: &[ColSource],
  stats: &dyn StatsCatalogSpi,
) -> f64 {
  match plan.expr.node(expr) {
    Some(ExprNode::Bool(true)) => 1.0,
    Some(ExprNode::Bool(false)) => 1e-9,
    Some(ExprNode::And(..)) => estimate_and_selectivity(plan, expr, src_li, stats),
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
    Some(ExprNode::Param(slot)) => match plan.slot_li.get(*slot as usize) {
      Some(Slot::Subquery(sub)) => estimate_subquery_selectivity(plan, sub, src_li, stats),
      _ => 0.33,
    },
    _ => 0.33,
  }
}

fn estimate_subquery_selectivity(
  plan: &PlanRef<'_>,
  sub: &SubqueryRef,
  src_li: &[ColSource],
  stats: &dyn StatsCatalogSpi,
) -> f64 {
  if !matches!(
    sub.kind,
    SubqueryKind::In | SubqueryKind::RowIn | SubqueryKind::Quantified { .. }
  ) {
    return 0.33;
  }
  let Some(left_li) = plan.expr.arg_slice(sub.left_li.clone()) else {
    return DEFAULT_POINT_SELECTIVITY;
  };
  let Some(&first) = left_li.first() else {
    return DEFAULT_POINT_SELECTIVITY;
  };
  let inner_rows = estimate_subtree_row_cnt(plan, sub.plan, stats).max(1.0);
  let Some((slot, _)) = unwrap_filter_col_slot(plan, first) else {
    return DEFAULT_POINT_SELECTIVITY;
  };
  let Some(ndv) =
    col_stat_for_slot(src_li, slot, stats).and_then(|stat| (stat.ndv > 0).then_some(stat.ndv))
  else {
    return DEFAULT_POINT_SELECTIVITY;
  };
  let mut sel = (inner_rows / ndv as f64).clamp(1e-9, 1.0);
  for _ in left_li.iter().skip(1) {
    sel *= DEFAULT_POINT_SELECTIVITY;
  }
  sel.clamp(1e-9, 1.0)
}

struct ColRangeBound {
  col_ty: SqlType,
  lower: Option<(ExprId, bool)>,
  upper: Option<(ExprId, bool)>,
}

/// Evaluates a conjunction, merging same-column constant range bounds into a
/// single closed-range histogram lookup before applying exponential backoff.
fn estimate_and_selectivity(
  plan: &PlanRef<'_>,
  expr: ExprId,
  src_li: &[ColSource],
  stats: &dyn StatsCatalogSpi,
) -> f64 {
  let mut sel_li: Vec<f64> = Vec::new();
  let mut bound_li: Vec<(usize, ColRangeBound)> = Vec::new();
  for conj in conjunct_li(plan, expr) {
    if let Some((col_slot, col_ty, eff_op, val_expr)) = extract_const_range_bound(plan, conj) {
      let eff_ty = col_stat_for_slot(src_li, col_slot, stats).map_or(col_ty, |stat| stat.kind);
      let is_lower = matches!(eff_op, BinaryOp::Gt | BinaryOp::Ge);
      let inclusive = matches!(eff_op, BinaryOp::Ge | BinaryOp::Le);
      let entry = match bound_li.iter_mut().find(|(slot, _)| *slot == col_slot) {
        Some((_, entry)) => entry,
        None => {
          bound_li.push((
            col_slot,
            ColRangeBound {
              col_ty: eff_ty,
              lower: None,
              upper: None,
            },
          ));
          match bound_li.last_mut() {
            Some((_, entry)) => entry,
            None => continue,
          }
        }
      };
      let slot_opt = if is_lower {
        &mut entry.lower
      } else {
        &mut entry.upper
      };
      if let Some((prev_expr, prev_inc)) = *slot_opt {
        match compare_const_expr(plan, entry.col_ty, val_expr, prev_expr) {
          Some(Ordering::Greater) if is_lower => *slot_opt = Some((val_expr, inclusive)),
          Some(Ordering::Less) if !is_lower => *slot_opt = Some((val_expr, inclusive)),
          Some(Ordering::Equal) => *slot_opt = Some((prev_expr, prev_inc && inclusive)),
          Some(_) => {}
          None => sel_li.push(estimate_pred_selectivity(plan, conj, src_li, stats)),
        }
      } else {
        *slot_opt = Some((val_expr, inclusive));
      }
      continue;
    }
    sel_li.push(estimate_pred_selectivity(plan, conj, src_li, stats));
  }
  for (col_slot, bound) in bound_li {
    let col_stat = col_stat_for_slot(src_li, col_slot, stats);
    let sel = match (bound.lower, bound.upper) {
      (Some(lo), Some(hi)) => estimate_closed_range_sel(plan, col_stat, bound.col_ty, lo, hi),
      (Some((lo, _)), None) => {
        col_stat.map_or(0.33, |stat| estimate_range_const_sel(plan, stat, lo, false))
      }
      (None, Some((hi, _))) => {
        col_stat.map_or(0.33, |stat| estimate_range_const_sel(plan, stat, hi, true))
      }
      (None, None) => 1.0,
    };
    sel_li.push(sel);
  }
  exponential_backoff(sel_li)
}

fn col_stat_for_slot<'a>(
  src_li: &[ColSource],
  col_slot: usize,
  stats: &'a dyn StatsCatalogSpi,
) -> Option<&'a ColumnStat> {
  src_li
    .get(col_slot)
    .copied()
    .flatten()
    .and_then(|(table_id, col_id)| stats.col_stat(table_id, col_id))
}

fn extract_const_range_bound(
  plan: &PlanRef<'_>,
  expr: ExprId,
) -> Option<(usize, SqlType, BinaryOp, ExprId)> {
  let ExprNode::Binary { op, left, right } = plan.expr.node(expr)? else {
    return None;
  };
  let (col_slot, col_ty, val_expr, flipped) =
    if let Some((slot, ty)) = unwrap_filter_col_slot(plan, *left) {
      (slot, ty, *right, false)
    } else if let Some((slot, ty)) = unwrap_filter_col_slot(plan, *right) {
      (slot, ty, *left, true)
    } else {
      return None;
    };
  let eff_op = if flipped { flip_cmp(*op) } else { *op };
  if !matches!(
    eff_op,
    BinaryOp::Lt | BinaryOp::Le | BinaryOp::Gt | BinaryOp::Ge
  ) {
    return None;
  }
  if unwrap_filter_col_slot(plan, val_expr).is_some() || const_owned_datum(plan, val_expr).is_none()
  {
    return None;
  }
  Some((col_slot, col_ty, eff_op, val_expr))
}

fn estimate_closed_range_sel(
  plan: &PlanRef<'_>,
  col_stat: Option<&ColumnStat>,
  col_ty: SqlType,
  lo: (ExprId, bool),
  hi: (ExprId, bool),
) -> f64 {
  let (lo, lo_inc) = lo;
  let (hi, hi_inc) = hi;
  if let Some(ord) = compare_const_expr(plan, col_ty, lo, hi) {
    match ord {
      Ordering::Greater => return 1e-9,
      Ordering::Equal if !(lo_inc && hi_inc) => return 1e-9,
      Ordering::Equal => {
        return col_stat.map_or(DEFAULT_POINT_SELECTIVITY, |stat| {
          estimate_eq_const_sel(plan, stat, lo)
        });
      }
      Ordering::Less => {}
    }
  }
  let Some(col_stat) = col_stat else {
    return DEFAULT_CLOSED_RANGE_SELECTIVITY;
  };
  if col_stat.byte_histogram.is_some()
    && let (Some(lo_key), Some(hi_key)) = (
      const_mcv_key(plan, lo, col_stat.kind),
      const_mcv_key(plan, hi, col_stat.kind),
    )
  {
    return col_stat
      .selectivity_range_bytes(Some(lo_key.as_slice()), Some(hi_key.as_slice()))
      .clamp(1e-9, 1.0);
  }
  if col_stat.histogram.is_some()
    && let (Some(lo_val), Some(hi_val)) = (
      const_col_f64(plan, lo, col_stat.kind),
      const_col_f64(plan, hi, col_stat.kind),
    )
  {
    return col_stat
      .selectivity_range(Some(lo_val), Some(hi_val))
      .clamp(1e-9, 1.0);
  }
  let non_null = (1.0 - col_stat.null_frac).clamp(0.0, 1.0);
  (DEFAULT_CLOSED_RANGE_SELECTIVITY * non_null).clamp(1e-9, 1.0)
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
  let (col_slot, val_expr, flipped) = if let Some((slot, _)) = unwrap_filter_col_slot(plan, left) {
    (slot, right, false)
  } else if let Some((slot, _)) = unwrap_filter_col_slot(plan, right) {
    (slot, left, true)
  } else {
    return 0.33;
  };
  let eff_op = if flipped { flip_cmp(op) } else { op };
  let Some(col_stat) = col_stat_for_slot(src_li, col_slot, stats) else {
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
    let (lo, hi) = if is_upper {
      (None, Some(key.as_slice()))
    } else {
      (Some(key.as_slice()), None)
    };
    return col_stat.selectivity_range_bytes(lo, hi).clamp(1e-9, 1.0);
  }
  if col_stat.histogram.is_some()
    && let Some(val) = const_col_f64(plan, val_expr, col_stat.kind)
  {
    let (lo, hi) = if is_upper {
      (None, Some(val))
    } else {
      (Some(val), None)
    };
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
  {
    if let Some(sel) = top_n.selectivity_eq(&raw) {
      return (sel * non_null).clamp(1e-9, 1.0);
    }
    if col_stat.kind == SqlType::Bpchar && top_n.total > 0 {
      let trimmed = raw.trim_ascii_end();
      let cnt: u64 = top_n
        .item_li
        .iter()
        .filter(|(item, _)| item.trim_ascii_end() == trimmed)
        .map(|(_, c)| *c)
        .sum();
      if cnt > 0 {
        return ((cnt as f64 / top_n.total as f64) * non_null).clamp(1e-9, 1.0);
      }
    }
  }
  if let Some(val) = const_col_f64(plan, val_expr, col_stat.kind)
    && col_stat.sketch.is_some()
  {
    return col_stat.selectivity_eq(val).clamp(1e-9, 1.0);
  }
  if col_stat.ndv > 0 {
    return ((1.0 / col_stat.ndv as f64) * non_null).clamp(1e-9, 1.0);
  }
  DEFAULT_POINT_SELECTIVITY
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
  let lw = left_src_li.len();
  let (l_src, r_src) = match (l_slot < lw, r_slot < lw) {
    (true, false) => (
      left_src_li.get(l_slot).copied().flatten(),
      right_src_li.get(r_slot - lw).copied().flatten(),
    ),
    (false, true) => (
      left_src_li.get(r_slot).copied().flatten(),
      right_src_li.get(l_slot - lw).copied().flatten(),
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
  let Some(ExprNode::Binary {
    op: BinaryOp::Eq,
    left,
    right,
  }) = plan.expr.node(expr)
  else {
    return non_join_estimate(0.33);
  };
  let (Some((l_slot, l_ty)), Some((r_slot, r_ty))) = (
    unwrap_filter_col_slot(plan, *left),
    unwrap_filter_col_slot(plan, *right),
  ) else {
    return non_join_estimate(0.33);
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
      (false, false) => non_join_estimate(
        if matches!(plan.expr.node(conj), Some(ExprNode::Bool(false))) {
          1e-9
        } else {
          1.0
        },
      ),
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
  let (mut left_by_tbl, mut right_by_tbl) = (
    HashMap::<TableId, Vec<ColId>>::new(),
    HashMap::<TableId, Vec<ColId>>::new(),
  );
  for est in est_li.iter().filter(|est| est.equi) {
    if let Some((tid, col_id)) = est.left_key {
      left_by_tbl.entry(tid).or_default().push(col_id);
    }
    if let Some((tid, col_id)) = est.right_key {
      right_by_tbl.entry(tid).or_default().push(col_id);
    }
  }
  let (mut covered_left, mut covered_right) = (HashSet::new(), HashSet::new());
  let mut constraint: Option<f64> = None;
  for (by_tbl, covered) in [
    (&left_by_tbl, &mut covered_left),
    (&right_by_tbl, &mut covered_right),
  ] {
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
  let (mut rest, mut best_left, mut best_right) = (
    1.0_f64,
    HashMap::<(TableId, ColId), f64>::new(),
    HashMap::<(TableId, ColId), f64>::new(),
  );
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
    if let Some(lk) = est.left_key {
      best_left
        .entry(lk)
        .and_modify(|v| *v = (*v).min(sel))
        .or_insert(sel);
    }
    if let Some(rk) = est.right_key {
      best_right
        .entry(rk)
        .and_modify(|v| *v = (*v).min(sel))
        .or_insert(sel);
    }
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

const fn flip_cmp(op: BinaryOp) -> BinaryOp {
  match op {
    BinaryOp::Lt => BinaryOp::Gt,
    BinaryOp::Le => BinaryOp::Ge,
    BinaryOp::Gt => BinaryOp::Lt,
    BinaryOp::Ge => BinaryOp::Le,
    other => other,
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

//! Single-relation filter and join-edge selectivity estimators.

use core::{
  cmp::Ordering,
  ops::Bound::{self, Excluded, Included},
};

use anydb_base::{ColId, TableId};
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_spi_type::SqlType;
use smallvec::SmallVec;

use super::{
  cost::{ColSource, EdgeEstimate, estimate_subtree_row_cnt},
  sel_const::{
    column_constant, compare_const_expr, const_col_f64, const_mcv_key, const_owned_datum,
    effective_ndv, unwrap_filter_col_slot,
  },
};
use crate::{
  catalog::StatsCatalogSpi,
  ir::{PlanId, PlanNode, PlanRef, Slot, SubqueryKind, SubqueryRef},
  opt::{
    expr_util::{conjunct_li, visit_expr},
    keyrange::{commute_comparison, key_successor, literal_text},
    pipeline::DEFAULT_POINT_SELECTIVITY,
    stat::{ColumnStat, DEFAULT_MATCH_SELECTIVITY},
  },
};

/// Maximum number of conjuncts weighted by exponential backoff.
const MAX_EXP_BACKOFF_COLS: usize = 4;

/// Fallback selectivity for a closed two-sided range `[lo, hi]` without histograms.
const DEFAULT_CLOSED_RANGE_SELECTIVITY: f64 = 0.10;

pub(super) fn estimate_pred_selectivity<S: StatsCatalogSpi + ?Sized>(
  plan: &PlanRef<'_>,
  expr: ExprId,
  src_li: &[ColSource],
  stats: &S,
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

fn estimate_subquery_selectivity<S: StatsCatalogSpi + ?Sized>(
  plan: &PlanRef<'_>,
  sub: &SubqueryRef,
  src_li: &[ColSource],
  stats: &S,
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
/// single histogram lookup with both bounds before applying exponential backoff.
fn estimate_and_selectivity<S: StatsCatalogSpi + ?Sized>(
  plan: &PlanRef<'_>,
  expr: ExprId,
  src_li: &[ColSource],
  stats: &S,
) -> f64 {
  let mut sel_li: SmallVec<[f64; 8]> = SmallVec::new();
  let mut bound_li: SmallVec<[(usize, ColRangeBound); 4]> = SmallVec::new();
  for conj in conjunct_li(plan, expr) {
    if let Some((col_slot, col_ty, eff_op, val_expr)) = extract_const_range_bound(plan, conj) {
      let is_lower = matches!(eff_op, BinaryOp::Gt | BinaryOp::Ge);
      let inclusive = matches!(eff_op, BinaryOp::Ge | BinaryOp::Le);
      let entry = match bound_li.iter().position(|(slot, _)| *slot == col_slot) {
        Some(idx) => &mut bound_li[idx].1,
        None => {
          let col_ty = col_stat_for_slot(src_li, col_slot, stats).map_or(col_ty, |stat| stat.kind);
          bound_li.push((
            col_slot,
            ColRangeBound {
              col_ty,
              lower: None,
              upper: None,
            },
          ));
          let idx = bound_li.len() - 1;
          &mut bound_li[idx].1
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
      (Some((lo, inclusive)), None) => col_stat.map_or(0.33, |stat| {
        estimate_range_const_sel(plan, stat, lo, false, inclusive)
      }),
      (None, Some((hi, inclusive))) => col_stat.map_or(0.33, |stat| {
        estimate_range_const_sel(plan, stat, hi, true, inclusive)
      }),
      (None, None) => 1.0,
    };
    sel_li.push(sel);
  }
  exponential_backoff(&mut sel_li)
}

fn col_stat_for_slot<'a, S: StatsCatalogSpi + ?Sized>(
  src_li: &[ColSource],
  col_slot: usize,
  stats: &'a S,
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
  let eff_op = if flipped {
    commute_comparison(*op)?
  } else {
    *op
  };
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

fn endpoint<T>(key: T, inclusive: bool) -> Bound<T> {
  if inclusive {
    Included(key)
  } else {
    Excluded(key)
  }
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
  if (col_stat.has_key_range() || (col_ty.is_integer() && !lo_inc && !hi_inc))
    && let (Some(lo_key), Some(hi_key)) = (
      const_mcv_key(plan, lo, col_stat.kind),
      const_mcv_key(plan, hi, col_stat.kind),
    )
  {
    // Compare successors before projection: adjacent i64 keys can share one f64.
    if col_ty.is_integer()
      && !lo_inc
      && !hi_inc
      && key_successor(col_ty, &lo_key).as_deref() == Some(hi_key.as_slice())
    {
      return 1e-9;
    }
    if col_stat.has_key_range() {
      return col_stat
        .selectivity_range_bytes(
          endpoint(lo_key.as_slice(), lo_inc),
          endpoint(hi_key.as_slice(), hi_inc),
        )
        .clamp(1e-9, 1.0);
    }
  }
  if col_stat.histogram.is_some()
    && let (Some(lo_val), Some(hi_val)) = (
      const_col_f64(plan, lo, col_stat.kind),
      const_col_f64(plan, hi, col_stat.kind),
    )
  {
    return col_stat
      .selectivity_range(endpoint(lo_val, lo_inc), endpoint(hi_val, hi_inc))
      .clamp(1e-9, 1.0);
  }
  let non_null = (1.0 - col_stat.null_frac).clamp(0.0, 1.0);
  (DEFAULT_CLOSED_RANGE_SELECTIVITY * non_null).clamp(1e-9, 1.0)
}

/// Combines conjunct selectivities with exponential backoff:
/// `s_0 * s_1^(1/2) * s_2^(1/4) * s_3^(1/8)` after sorting ascending.
fn exponential_backoff(sel_li: &mut [f64]) -> f64 {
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

fn estimate_binary_selectivity<S: StatsCatalogSpi + ?Sized>(
  plan: &PlanRef<'_>,
  op: BinaryOp,
  left: ExprId,
  right: ExprId,
  src_li: &[ColSource],
  stats: &S,
) -> f64 {
  let (col_slot, val_expr, flipped) = if let Some((slot, _)) = unwrap_filter_col_slot(plan, left) {
    (slot, right, false)
  } else if let Some((slot, _)) = unwrap_filter_col_slot(plan, right) {
    (slot, left, true)
  } else {
    return 0.33;
  };
  let eff_op = if flipped && op != BinaryOp::Ne {
    let Some(reversed) = commute_comparison(op) else {
      return if matches!(op, BinaryOp::Like | BinaryOp::LikeInsensitive) {
        DEFAULT_MATCH_SELECTIVITY
          * col_stat_for_slot(src_li, col_slot, stats).map_or(1.0, |c| 1.0 - c.null_frac)
      } else {
        0.25
      };
    };
    reversed
  } else {
    op
  };
  let Some(col_stat) = col_stat_for_slot(src_li, col_slot, stats) else {
    return match eff_op {
      BinaryOp::Eq => DEFAULT_POINT_SELECTIVITY,
      BinaryOp::Like | BinaryOp::LikeInsensitive => estimate_like_fallback(plan, val_expr),
      _ => 0.33,
    };
  };
  match eff_op {
    BinaryOp::Eq => estimate_eq_const_sel(plan, col_stat, val_expr),
    BinaryOp::Ne => {
      (1.0 - col_stat.null_frac - estimate_eq_const_sel(plan, col_stat, val_expr)).clamp(1e-9, 1.0)
    }
    BinaryOp::Like | BinaryOp::LikeInsensitive => estimate_like_sel(
      plan,
      col_stat,
      val_expr,
      eff_op == BinaryOp::LikeInsensitive,
    ),
    BinaryOp::Lt | BinaryOp::Le => {
      estimate_range_const_sel(plan, col_stat, val_expr, true, eff_op == BinaryOp::Le)
    }
    BinaryOp::Gt | BinaryOp::Ge => {
      estimate_range_const_sel(plan, col_stat, val_expr, false, eff_op == BinaryOp::Ge)
    }
    _ => 0.25,
  }
}

fn estimate_range_const_sel(
  plan: &PlanRef<'_>,
  col_stat: &ColumnStat,
  val_expr: ExprId,
  is_upper: bool,
  inclusive: bool,
) -> f64 {
  column_constant(plan, val_expr, col_stat.kind)
    .map_or(0.33 * (1.0 - col_stat.null_frac), |v| {
      col_stat.one_sided(v.as_datum(), is_upper, inclusive)
    })
    .clamp(1e-9, 1.0)
}

fn estimate_like_fallback(plan: &PlanRef<'_>, val_expr: ExprId) -> f64 {
  match literal_text(plan, val_expr) {
    Some(pattern) if !pattern.is_empty() && pattern.bytes().all(|b| b == b'%') => 1.0,
    Some(pattern) if !pattern.contains(['%', '_', '\\']) => DEFAULT_POINT_SELECTIVITY,
    _ => DEFAULT_MATCH_SELECTIVITY,
  }
}

fn estimate_like_sel(
  plan: &PlanRef<'_>,
  col_stat: &ColumnStat,
  val_expr: ExprId,
  case_insensitive: bool,
) -> f64 {
  literal_text(plan, val_expr)
    .map_or(
      DEFAULT_MATCH_SELECTIVITY * (1.0 - col_stat.null_frac),
      |pattern| col_stat.like(pattern, case_insensitive),
    )
    .clamp(1e-9, 1.0)
}

fn estimate_eq_const_sel(plan: &PlanRef<'_>, col_stat: &ColumnStat, val_expr: ExprId) -> f64 {
  column_constant(plan, val_expr, col_stat.kind)
    .map_or_else(|| col_stat.uniform_eq(), |v| col_stat.point(v.as_datum()))
    .clamp(1e-9, 1.0)
}

/// Resolved slot endpoints for [`estimate_join_edge_from_slots`].
pub(super) struct SlotEdgeInput<'a, S: StatsCatalogSpi + ?Sized> {
  pub(super) key_nullable: bool,
  pub(super) l_slot: usize,
  pub(super) l_ty: SqlType,
  pub(super) r_slot: usize,
  pub(super) r_ty: SqlType,
  pub(super) left_src_li: &'a [ColSource],
  pub(super) right_src_li: &'a [ColSource],
  pub(super) stats: &'a S,
}

/// Estimates join selectivity and key metadata from already-resolved slots.
pub(super) fn estimate_join_edge_from_slots<S: StatsCatalogSpi + ?Sized>(
  input: SlotEdgeInput<'_, S>,
) -> EdgeEstimate {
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
pub(super) fn estimate_join_edge<S: StatsCatalogSpi + ?Sized>(
  plan: &PlanRef<'_>,
  expr: ExprId,
  left_src_li: &[ColSource],
  right_src_li: &[ColSource],
  stats: &S,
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
pub(super) fn estimate_join_on_selectivity<S: StatsCatalogSpi + ?Sized>(
  plan: &PlanRef<'_>,
  on: ExprId,
  left_src_li: &[ColSource],
  right_src_li: &[ColSource],
  stats: &S,
) -> f64 {
  let left_width = left_src_li.len();
  let mut est_li: SmallVec<[EdgeEstimate; 8]> = SmallVec::new();
  let mut combined_src_li: SmallVec<[ColSource; 16]> = SmallVec::new();
  let mut combined_ready = false;
  for conj in conjunct_li(plan, on) {
    let (mut uses_left, mut uses_right) = (false, false);
    scan_expr_sides(plan, conj, left_width, &mut uses_left, &mut uses_right);
    let est = match (uses_left, uses_right) {
      (true, true) => estimate_join_edge(plan, conj, left_src_li, right_src_li, stats),
      (true, false) => non_join_estimate(estimate_pred_selectivity(plan, conj, left_src_li, stats)),
      (false, true) => {
        if !combined_ready {
          combined_src_li.reserve(left_width + right_src_li.len());
          combined_src_li.extend_from_slice(left_src_li);
          combined_src_li.extend_from_slice(right_src_li);
          combined_ready = true;
        }
        non_join_estimate(estimate_pred_selectivity(
          plan,
          conj,
          &combined_src_li,
          stats,
        ))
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

fn upsert_best_key(
  best_li: &mut SmallVec<[((TableId, ColId), f64); 8]>,
  key: (TableId, ColId),
  sel: f64,
) {
  if let Some((_, cur)) = best_li.iter_mut().find(|(entry, _)| *entry == key) {
    *cur = (*cur).min(sel);
  } else {
    best_li.push((key, sel));
  }
}

fn best_key_sel(best_li: &[((TableId, ColId), f64)], key: (TableId, ColId), default: f64) -> f64 {
  best_li
    .iter()
    .find(|(entry, _)| *entry == key)
    .map_or(default, |&(_, sel)| sel)
}

fn push_unique_key(dst: &mut SmallVec<[(TableId, ColId); 8]>, key: (TableId, ColId)) {
  if !dst.contains(&key) {
    dst.push(key);
  }
}

fn check_side_unique_keys<S: StatsCatalogSpi + ?Sized>(
  stats: &S,
  side_keys: &[(TableId, ColId)],
  covered: &mut SmallVec<[(TableId, ColId); 8]>,
  constraint: &mut Option<f64>,
) {
  let mut tbl_cols: SmallVec<[ColId; 8]> = SmallVec::new();
  for (idx, &(tid, _)) in side_keys.iter().enumerate() {
    if side_keys[..idx].iter().any(|(prev, _)| *prev == tid) {
      continue;
    }
    tbl_cols.clear();
    for &(entry_tid, col_id) in &side_keys[idx..] {
      if entry_tid == tid {
        tbl_cols.push(col_id);
      }
    }
    if tbl_cols.len() < 2 {
      continue;
    }
    if let Some(sel) = unique_key_bound(stats, tid, &tbl_cols, covered) {
      *constraint = Some(constraint.map_or(sel, |old| old.min(sel)));
    }
  }
}

/// Combines the estimates of one relation pair, applying the primary/unique
/// key row-bound when equality predicates cover every column of a unique key
/// on any input table and deduplicating redundant transitive equi-edges.
pub(super) fn combine_join_selectivity<S: StatsCatalogSpi + ?Sized>(
  stats: &S,
  est_li: &[EdgeEstimate],
  _left_src_li: &[ColSource],
  _right_src_li: &[ColSource],
) -> f64 {
  if !est_li.iter().any(|est| est.equi) {
    let rest = est_li
      .iter()
      .fold(1.0_f64, |acc, est| acc * est.selectivity.clamp(1e-9, 1.0));
    return rest.clamp(1e-9, 1.0);
  }
  let mut left_keys: SmallVec<[(TableId, ColId); 8]> = SmallVec::new();
  let mut right_keys: SmallVec<[(TableId, ColId); 8]> = SmallVec::new();
  for est in est_li.iter().filter(|est| est.equi) {
    if let Some(lk) = est.left_key {
      left_keys.push(lk);
    }
    if let Some(rk) = est.right_key {
      right_keys.push(rk);
    }
  }
  let mut covered_left: SmallVec<[(TableId, ColId); 8]> = SmallVec::new();
  let mut covered_right: SmallVec<[(TableId, ColId); 8]> = SmallVec::new();
  let mut constraint: Option<f64> = None;
  check_side_unique_keys(stats, &left_keys, &mut covered_left, &mut constraint);
  check_side_unique_keys(stats, &right_keys, &mut covered_right, &mut constraint);
  // Propagate unique-key coverage to partner keys so transitive copies
  // sharing an already-covered column are not multiplied a second time.
  for est in est_li.iter().filter(|est| est.equi) {
    if est.left_key.is_some_and(|k| covered_left.contains(&k))
      && let Some(rk) = est.right_key
    {
      push_unique_key(&mut covered_right, rk);
    }
    if est.right_key.is_some_and(|k| covered_right.contains(&k))
      && let Some(lk) = est.left_key
    {
      push_unique_key(&mut covered_left, lk);
    }
  }
  let mut rest = 1.0_f64;
  let mut best_left: SmallVec<[((TableId, ColId), f64); 8]> = SmallVec::new();
  let mut best_right: SmallVec<[((TableId, ColId), f64); 8]> = SmallVec::new();
  let mut equi_extra_li: SmallVec<[usize; 8]> = SmallVec::new();
  for (idx, est) in est_li.iter().enumerate() {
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
      upsert_best_key(&mut best_left, lk, sel);
    }
    if let Some(rk) = est.right_key {
      upsert_best_key(&mut best_right, rk, sel);
    }
    equi_extra_li.push(idx);
  }
  let mut used_left: SmallVec<[(TableId, ColId); 8]> = SmallVec::new();
  let mut used_right: SmallVec<[(TableId, ColId); 8]> = SmallVec::new();
  for idx in equi_extra_li {
    let est = &est_li[idx];
    if est.left_key.is_some_and(|k| used_left.contains(&k))
      || est.right_key.is_some_and(|k| used_right.contains(&k))
    {
      continue;
    }
    let mut sel = est.selectivity.clamp(1e-9, 1.0);
    if let Some(lk) = est.left_key {
      push_unique_key(&mut used_left, lk);
      sel = sel.min(best_key_sel(&best_left, lk, sel));
    }
    if let Some(rk) = est.right_key {
      push_unique_key(&mut used_right, rk);
      sel = sel.min(best_key_sel(&best_right, rk, sel));
    }
    rest *= sel;
  }
  (constraint.unwrap_or(1.0) * rest).clamp(1e-9, 1.0)
}

fn unique_key_bound<S: StatsCatalogSpi + ?Sized>(
  stats: &S,
  table_id: TableId,
  join_col_li: &[ColId],
  covered: &mut SmallVec<[(TableId, ColId); 8]>,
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
    for &col_id in key {
      push_unique_key(covered, (table_id, col_id));
    }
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
  let mut stack: SmallVec<[ExprId; 8]> = SmallVec::from_elem(root, 1);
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

pub(super) fn plan_child_li(node: &PlanNode) -> SmallVec<[PlanId; 2]> {
  let mut out = SmallVec::new();
  match node {
    PlanNode::Filter { input, .. }
    | PlanNode::Project { input, .. }
    | PlanNode::Limit { input, .. }
    | PlanNode::Distinct { input, .. }
    | PlanNode::Sort { input, .. }
    | PlanNode::Lateral { input, .. }
    | PlanNode::CteRef(input) => out.push(*input),
    PlanNode::Aggregate(agg) => out.push(agg.input),
    PlanNode::Window(win) => out.push(win.input),
    PlanNode::Join(join) => {
      out.push(join.left);
      out.push(join.right);
    }
    PlanNode::SetOp { left, right, .. } => {
      out.push(*left);
      out.push(*right);
    }
    _ => {}
  }
  out
}

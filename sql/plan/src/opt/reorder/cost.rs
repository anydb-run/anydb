//! Cardinality, selectivity and cost estimation backed by `StatsCatalogSpi`.

use anydb_base::{ColId, Datum, SqlType, TableId, strinc};
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_index::{IndexKeyBuf, encode_key_col_into};
use anydb_sql_ir::JoinKind;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use super::remap::range_usize;
use crate::{
  catalog::StatsCatalogSpi,
  ir::{BoundValue, PlanId, PlanNode, PlanRef, Slot},
  opt::{
    join::JoinKindPlan,
    pipeline::{DEFAULT_POINT_SELECTIVITY, DEFAULT_ROW_CNT},
    splitter::{PlanCost, conjunct_li},
    stat::ColumnStat,
  },
};

/// Logical column provenance of one output slot.
pub(super) type ColSource = Option<(TableId, ColId)>;

/// Fact extracted for one two-relation join predicate.
#[derive(Debug, Clone, Copy)]
pub(super) struct EdgeEstimate {
  pub(super) equi: bool,
  pub(super) selectivity: f64,
  pub(super) key_type: SqlType,
  pub(super) key_nullable: bool,
  pub(super) left_key: Option<(TableId, ColId)>,
  pub(super) right_key: Option<(TableId, ColId)>,
}

struct CostEstimator<'a> {
  plan: &'a PlanRef<'a>,
  stats: &'a dyn StatsCatalogSpi,
  join_kind_map: Option<&'a HashMap<PlanId, JoinKindPlan>>,
  memo: HashMap<PlanId, PlanCost>,
  visiting: HashSet<PlanId>,
  src_memo: HashMap<PlanId, Vec<ColSource>>,
}

/// Estimates `PlanCost` for every node reachable in `plan` using `stats`.
pub fn estimate_plan_cost(
  plan: &PlanRef<'_>,
  _root: PlanId,
  stats: &dyn StatsCatalogSpi,
  join_kind_map: Option<&HashMap<PlanId, JoinKindPlan>>,
) -> HashMap<PlanId, PlanCost> {
  let mut est = CostEstimator {
    plan,
    stats,
    join_kind_map,
    memo: HashMap::new(),
    visiting: HashSet::new(),
    src_memo: HashMap::new(),
  };
  for index in 0..plan.node_li.len() {
    if let Ok(raw) = u32::try_from(index) {
      let _ = est.node_cost(PlanId(raw));
    }
  }
  est.memo
}

/// Estimates the output row count of one subtree using `stats`.
pub(super) fn estimate_subtree_row_cnt(
  plan: &PlanRef<'_>,
  root: PlanId,
  stats: &dyn StatsCatalogSpi,
) -> f64 {
  let mut est = CostEstimator {
    plan,
    stats,
    join_kind_map: None,
    memo: HashMap::new(),
    visiting: HashSet::new(),
    src_memo: HashMap::new(),
  };
  est.node_cost(root).row_cnt.max(1.0)
}

impl CostEstimator<'_> {
  fn node_cost(&mut self, id: PlanId) -> PlanCost {
    if let Some(cost) = self.memo.get(&id) {
      return *cost;
    }
    if !self.visiting.insert(id) {
      return PlanCost {
        row_cnt: 1.0,
        self_cost: 0.1,
        total_cost: 0.1,
        cpu_cost: 0.1,
        width: 8.0,
        ..PlanCost::default()
      };
    }
    let Some(node) = self.plan.node(id) else {
      self.visiting.remove(&id);
      return PlanCost::default();
    };
    let child_li = plan_child_li(node);
    let mut child_total = 0.0_f64;
    let mut child_row = 1.0_f64;
    for (index, child) in child_li.iter().enumerate() {
      let child_cost = self.node_cost(*child);
      child_total += child_cost.total_cost;
      if index == 0 {
        child_row = child_cost.row_cnt.max(1.0);
      }
    }

    let (row_cnt, self_cost, width) = match node {
      PlanNode::SingleRow => (1.0, 0.1, 0.0),
      PlanNode::Values(values) => {
        let width = f64::from(values.col_len.max(1)) * 8.0;
        let len = values.item_li.end.saturating_sub(values.item_li.start);
        let rows = (f64::from(len) / f64::from(values.col_len.max(1))).max(1.0);
        (rows, rows.mul_add(0.01, 0.1), width)
      }
      PlanNode::Scan(scan) => {
        if let Some(merge) = self.plan.index_merge_of(id) {
          let width = f64::from(scan.col_li.end.saturating_sub(scan.col_li.start).max(1)) * 8.0;
          (
            merge.estimated_row_cnt.max(1.0),
            merge.estimated_cost.max(0.1),
            width,
          )
        } else {
          let base = self.stats.table_row_cnt(scan.table_id);
          let src_li = col_source_li(self.plan, id, &mut self.src_memo);
          let rows = scan.filter.map_or(base, |pred| {
            (base * estimate_pred_selectivity(self.plan, pred, &src_li, self.stats)).max(1.0)
          });
          let width = f64::from(scan.col_li.end.saturating_sub(scan.col_li.start).max(1)) * 8.0;
          (rows, rows.mul_add(0.01, 0.1), width)
        }
      }
      PlanNode::IndexScan(scan) => {
        let base = self.stats.table_row_cnt(scan.table_id);
        let src_li = col_source_li(self.plan, id, &mut self.src_memo);
        let rows = scan.filter.map_or_else(
          || (base * DEFAULT_POINT_SELECTIVITY).max(1.0),
          |pred| (base * estimate_pred_selectivity(self.plan, pred, &src_li, self.stats)).max(1.0),
        );
        let width = f64::from(scan.col_li.end.saturating_sub(scan.col_li.start).max(1)) * 8.0;
        (rows, rows.mul_add(0.01, 0.1), width)
      }
      PlanNode::ViewScan(view) => {
        let src_li = col_source_li(self.plan, id, &mut self.src_memo);
        let rows = fallback_scan_rows(self.plan, view.filter, &src_li, self.stats);
        (
          rows,
          rows.mul_add(0.01, 0.1),
          f64::from(view.col_len.max(1)) * 8.0,
        )
      }
      PlanNode::SysViewScan(view) => {
        let src_li = col_source_li(self.plan, id, &mut self.src_memo);
        let rows = fallback_scan_rows(self.plan, view.filter, &src_li, self.stats);
        (
          rows,
          rows.mul_add(0.01, 0.1),
          f64::from(view.col_len.max(1)) * 8.0,
        )
      }
      PlanNode::TableFunc(tf) => (
        DEFAULT_ROW_CNT,
        DEFAULT_ROW_CNT.mul_add(0.01, 0.1),
        f64::from(tf.col_len.max(1)) * 8.0,
      ),
      PlanNode::Filter { input, pred } => {
        let src_li = col_source_li(self.plan, *input, &mut self.src_memo);
        let sel = estimate_pred_selectivity(self.plan, *pred, &src_li, self.stats);
        let rows = (child_row * sel).max(1.0);
        (rows, rows.mul_add(0.01, 0.1), 8.0)
      }
      PlanNode::Project { item_li, .. } => (
        child_row,
        child_row.mul_add(0.01, 0.1),
        f64::from(item_li.end.saturating_sub(item_li.start).max(1)) * 8.0,
      ),
      PlanNode::Aggregate(agg) => {
        let groups = agg.group_li.end.saturating_sub(agg.group_li.start);
        let rows = if groups == 0 {
          1.0
        } else {
          let src_li = col_source_li(self.plan, agg.input, &mut self.src_memo);
          let group_slice = self
            .plan
            .expr_ref_li
            .get(range_usize(agg.group_li.clone()))
            .unwrap_or(&[]);
          estimate_group_expr_rows(self.plan, child_row, group_slice, &src_li, self.stats)
        };
        (rows, rows.mul_add(0.01, 0.1), 8.0)
      }
      PlanNode::Sort { .. }
      | PlanNode::Window(_)
      | PlanNode::Lateral { .. }
      | PlanNode::CteRef(_) => (child_row, child_row.mul_add(0.01, 0.1), 8.0),
      PlanNode::Limit { limit, offset, .. } => {
        let rows = estimate_limit_rows(self.plan, *limit, *offset, child_row);
        (rows, rows.mul_add(0.01, 0.1), 8.0)
      }
      PlanNode::Distinct { input, on_li } => {
        let src_li = col_source_li(self.plan, *input, &mut self.src_memo);
        let rows = if on_li.start == on_li.end {
          // Plain `DISTINCT` deduplicates the full input row.
          if src_li.is_empty() {
            child_row.max(1.0)
          } else {
            let slot_li: Vec<usize> = (0..src_li.len()).collect();
            estimate_group_cnt(child_row, &slot_li, &src_li, self.stats)
              .unwrap_or_else(|| child_row.max(1.0))
          }
        } else {
          let on_slice = self
            .plan
            .expr_ref_li
            .get(range_usize(on_li.clone()))
            .unwrap_or(&[]);
          estimate_group_expr_rows(self.plan, child_row, on_slice, &src_li, self.stats)
        };
        (rows, rows.mul_add(0.01, 0.1), 8.0)
      }
      PlanNode::Join(join) => {
        let left_rows = self.node_cost(join.left).row_cnt.max(1.0);
        let right_rows = self.node_cost(join.right).row_cnt.max(1.0);
        let left_src_li = col_source_li(self.plan, join.left, &mut self.src_memo);
        let right_src_li = col_source_li(self.plan, join.right, &mut self.src_memo);
        let sel = join.on.map_or(1.0, |on| {
          estimate_join_on_selectivity(self.plan, on, &left_src_li, &right_src_li, self.stats)
        });
        let base_rows = (left_rows * right_rows * sel).max(1.0);
        let rows = match join.kind {
          JoinKind::Inner | JoinKind::Cross => base_rows,
          JoinKind::Left => base_rows.max(left_rows),
          JoinKind::Right => base_rows.max(right_rows),
          JoinKind::Full => base_rows.max(left_rows + right_rows),
        };
        let kind = self
          .join_kind_map
          .and_then(|map| map.get(&id).copied())
          .unwrap_or_else(|| {
            if join
              .on
              .is_some_and(|on| has_equi_conjunct(self.plan, on, left_src_li.len()))
            {
              JoinKindPlan::HashJoin
            } else {
              JoinKindPlan::NestedLoopJoin
            }
          });
        let join_self = match kind {
          JoinKindPlan::HashJoin => (left_rows + right_rows + rows).mul_add(0.01, 0.1),
          JoinKindPlan::MergeJoin => (right_rows + rows).mul_add(0.01, 0.1),
          JoinKindPlan::NestedLoopJoin => (left_rows * right_rows).mul_add(0.01, rows * 0.01 + 0.1),
        };
        (rows, join_self, 8.0)
      }
      PlanNode::SetOp { left, right, .. } => {
        let left_rows = self.node_cost(*left).row_cnt.max(1.0);
        let right_rows = self.node_cost(*right).row_cnt.max(1.0);
        let rows = left_rows + right_rows;
        (rows, rows.mul_add(0.01, 0.1), 8.0)
      }
      _ => (1.0, 0.1, 8.0),
    };

    let cost = PlanCost {
      row_cnt,
      self_cost,
      total_cost: child_total + self_cost,
      cpu_cost: self_cost,
      io_cost: 0.0,
      net_cost: 0.0,
      width,
    };
    self.visiting.remove(&id);
    self.memo.insert(id, cost);
    cost
  }
}

pub(super) fn has_equi_conjunct(plan: &PlanRef<'_>, on: ExprId, left_width: usize) -> bool {
  conjunct_li(plan, on).into_iter().any(|expr| {
    let Some(ExprNode::Binary {
      op: BinaryOp::Eq,
      left,
      right,
    }) = plan.expr.node(expr)
    else {
      return false;
    };
    let Some((l_slot, _)) = unwrap_col_slot(plan, *left) else {
      return false;
    };
    let Some((r_slot, _)) = unwrap_col_slot(plan, *right) else {
      return false;
    };
    (l_slot < left_width) != (r_slot < left_width)
  })
}

fn fallback_scan_rows(
  plan: &PlanRef<'_>,
  filter: Option<ExprId>,
  src_li: &[ColSource],
  stats: &dyn StatsCatalogSpi,
) -> f64 {
  filter.map_or(DEFAULT_ROW_CNT, |pred| {
    (DEFAULT_ROW_CNT * estimate_pred_selectivity(plan, pred, src_li, stats)).max(1.0)
  })
}

/// Estimates grouped output rows from expression references, falling back to
/// the conservative child count when a group key has no usable statistics.
fn estimate_group_expr_rows(
  plan: &PlanRef<'_>,
  child_rows: f64,
  expr_li: &[ExprId],
  src_li: &[ColSource],
  stats: &dyn StatsCatalogSpi,
) -> f64 {
  if expr_li.is_empty() || src_li.is_empty() {
    return child_rows.max(1.0);
  }
  let mut slot_li = Vec::with_capacity(expr_li.len());
  for &expr in expr_li {
    let Some((slot, _)) = unwrap_col_slot(plan, expr) else {
      return child_rows.max(1.0);
    };
    slot_li.push(slot);
  }
  estimate_group_cnt(child_rows, &slot_li, src_li, stats).unwrap_or_else(|| child_rows.max(1.0))
}

/// Estimates `Limit` output rows by folding constant `LIMIT`/`OFFSET`.
///
/// A non-constant or invalid bound leaves the child count unchanged so the
/// estimate stays conservative instead of clamping to an arbitrary ceiling.
fn estimate_limit_rows(
  plan: &PlanRef<'_>,
  limit: Option<ExprId>,
  offset: Option<ExprId>,
  child_rows: f64,
) -> f64 {
  let Some(limit) = limit.and_then(|expr| const_limit_bound(plan, expr)) else {
    return child_rows.max(1.0);
  };
  let offset = match offset {
    None => 0.0,
    Some(expr) => match const_limit_bound(plan, expr) {
      Some(offset) => offset,
      None => return child_rows.max(1.0),
    },
  };
  (child_rows - offset).clamp(1.0, limit.max(1.0))
}

fn const_limit_bound(plan: &PlanRef<'_>, expr: ExprId) -> Option<f64> {
  let value = const_f64(plan, expr)?;
  (value.is_finite() && value >= 0.0).then(|| value.floor())
}

/// Estimates distinct group count for `group_slot_li` over an input of `child_rows`.
///
/// Returns `None` if any grouping column lacks column statistics so callers can
/// stay conservative when NDV is unknown.
pub(super) fn estimate_group_cnt(
  child_rows: f64,
  group_slot_li: &[usize],
  src_li: &[ColSource],
  stats: &dyn StatsCatalogSpi,
) -> Option<f64> {
  if group_slot_li.is_empty() {
    return Some(1.0);
  }
  let mut prod = 1.0_f64;
  for &slot in group_slot_li {
    let (tid, cid) = src_li.get(slot).copied().flatten()?;
    let ndv = effective_ndv(stats, tid, cid)?;
    prod = (prod * ndv as f64).min(child_rows.max(1.0));
  }
  Some(prod.clamp(1.0, child_rows.max(1.0)))
}

/// Resolves the provenance `(TableId, ColId)` of every output slot of `id`.
pub(super) fn col_source_li(
  plan: &PlanRef<'_>,
  id: PlanId,
  memo: &mut HashMap<PlanId, Vec<ColSource>>,
) -> Vec<ColSource> {
  if let Some(cached) = memo.get(&id) {
    return cached.clone();
  }
  // Insert placeholder before recursing so recursive CTE cycles stay finite.
  memo.insert(id, Vec::new());
  let out = match plan.node(id) {
    Some(PlanNode::Scan(scan)) => {
      let mut li: Vec<ColSource> = plan
        .col_ref_li
        .get(range_usize(scan.col_li.clone()))
        .map(|slice| {
          slice
            .iter()
            .map(|&cid| Some((scan.table_id, cid)))
            .collect()
        })
        .unwrap_or_default();
      li.resize(li.len() + scan.sys_col_li.len(), None);
      li
    }
    Some(PlanNode::IndexScan(scan)) => {
      let mut li: Vec<ColSource> = plan
        .col_ref_li
        .get(range_usize(scan.col_li.clone()))
        .map(|slice| {
          slice
            .iter()
            .map(|&cid| Some((scan.table_id, cid)))
            .collect()
        })
        .unwrap_or_default();
      li.resize(li.len() + scan.sys_col_li.len(), None);
      li
    }
    Some(PlanNode::Values(v)) => vec![None; v.col_len as usize],
    Some(PlanNode::TableFunc(tf)) => vec![None; tf.col_len as usize],
    Some(
      PlanNode::Filter { input, .. }
      | PlanNode::Sort { input, .. }
      | PlanNode::Limit { input, .. }
      | PlanNode::Distinct { input, .. }
      | PlanNode::Lateral { input, .. }
      | PlanNode::CteRef(input),
    ) => col_source_li(plan, *input, memo),
    Some(PlanNode::Project { input, item_li }) => {
      let in_li = col_source_li(plan, *input, memo);
      plan
        .project_item_li
        .get(range_usize(item_li.clone()))
        .map(|slice| {
          slice
            .iter()
            .map(|item| match plan.expr.node(item.expr) {
              Some(ExprNode::Column(slot)) => in_li.get(*slot as usize).copied().flatten(),
              _ => None,
            })
            .collect()
        })
        .unwrap_or_default()
    }
    Some(PlanNode::Aggregate(agg)) => {
      let in_li = col_source_li(plan, agg.input, memo);
      let mut out = plan
        .expr_ref_li
        .get(range_usize(agg.group_li.clone()))
        .map(|slice| {
          slice
            .iter()
            .map(|&expr| match plan.expr.node(expr) {
              Some(ExprNode::Column(slot)) => in_li.get(*slot as usize).copied().flatten(),
              _ => None,
            })
            .collect::<Vec<ColSource>>()
        })
        .unwrap_or_default();
      let agg_cnt = agg.agg_li.end.saturating_sub(agg.agg_li.start) as usize;
      out.resize(out.len() + agg_cnt, None);
      out
    }
    Some(PlanNode::Join(join)) => {
      let mut left = col_source_li(plan, join.left, memo);
      let right = col_source_li(plan, join.right, memo);
      left.extend(right);
      left
    }
    Some(PlanNode::SetOp { left, .. }) => col_source_li(plan, *left, memo),
    _ => Vec::new(),
  };
  memo.insert(id, out.clone());
  out
}

/// Estimates the selectivity of a single-relation or filter predicate.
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
  let Some((table_id, col_id)) = src_li.get(col_slot).copied().flatten() else {
    return if matches!(op, BinaryOp::Eq) {
      DEFAULT_POINT_SELECTIVITY
    } else {
      0.33
    };
  };
  let Some(col_stat) = stats.col_stat(table_id, col_id) else {
    return if matches!(op, BinaryOp::Eq) {
      DEFAULT_POINT_SELECTIVITY
    } else {
      0.33
    };
  };
  let eff_op = if flipped { flip_cmp(op) } else { op };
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

/// Estimates a `LIKE` / `ILIKE` predicate from a constant pattern.
///
/// A fixed prefix narrower than the whole pattern uses the column's
/// memcomparable byte histogram; a leading wildcard or an un-encodable bound
/// falls back to PostgreSQL's `DEFAULT_MATCH_SEL` instead of the generic
/// inequality selectivity, so wildcard filters still drive join ordering.
fn estimate_like_sel(
  plan: &PlanRef<'_>,
  col_stat: &ColumnStat,
  val_expr: ExprId,
  case_insensitive: bool,
) -> f64 {
  let Some(pattern) = const_text(plan, val_expr) else {
    return 0.25;
  };
  let non_null = (1.0 - col_stat.null_frac).clamp(0.0, 1.0);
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
  while let Some(ExprNode::Cast { arg, .. }) = plan.expr.node(expr) {
    expr = *arg;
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
/// key row-bound when equality predicates cover every column of a unique key.
pub(super) fn combine_join_selectivity(
  stats: &dyn StatsCatalogSpi,
  est_li: &[EdgeEstimate],
  left_src_li: &[ColSource],
  right_src_li: &[ColSource],
) -> f64 {
  let mut independent = 1.0_f64;
  for est in est_li {
    independent *= est.selectivity.clamp(1e-9, 1.0);
  }
  let left_table = single_source_table(left_src_li);
  let right_table = single_source_table(right_src_li);
  let left_col_li: Vec<ColId> = est_li
    .iter()
    .filter(|est| est.equi)
    .filter_map(|est| est.left_key)
    .filter(|(tid, _)| Some(*tid) == left_table)
    .map(|(_, col_id)| col_id)
    .collect();
  let right_col_li: Vec<ColId> = est_li
    .iter()
    .filter(|est| est.equi)
    .filter_map(|est| est.right_key)
    .filter(|(tid, _)| Some(*tid) == right_table)
    .map(|(_, col_id)| col_id)
    .collect();
  let mut covered_left = HashSet::new();
  let mut covered_right = HashSet::new();
  let left_bound = left_table
    .and_then(|tid| unique_key_bound(stats, tid, &left_col_li, &mut covered_left));
  let right_bound = right_table
    .and_then(|tid| unique_key_bound(stats, tid, &right_col_li, &mut covered_right));
  let constraint = match (left_bound, right_bound) {
    (Some(a), Some(b)) => Some(a.min(b)),
    (Some(a), None) | (None, Some(a)) => Some(a),
    (None, None) => None,
  };
  let Some(constraint) = constraint else {
    return independent.clamp(1e-9, 1.0);
  };
  let mut rest = 1.0_f64;
  for est in est_li {
    let covered = est.equi
      && (est
        .left_key
        .is_some_and(|(_, col_id)| covered_left.contains(&col_id))
        || est
          .right_key
          .is_some_and(|(_, col_id)| covered_right.contains(&col_id)));
    if !covered {
      rest *= est.selectivity.clamp(1e-9, 1.0);
    }
  }
  (constraint * rest).clamp(1e-9, 1.0)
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

fn single_source_table(src_li: &[ColSource]) -> Option<TableId> {
  let mut found: Option<TableId> = None;
  for src in src_li {
    let Some((table_id, _)) = *src else {
      continue;
    };
    match found {
      None => found = Some(table_id),
      Some(existing) if existing == table_id => {}
      Some(_) => return None,
    }
  }
  found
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

fn effective_ndv(stats: &dyn StatsCatalogSpi, table_id: TableId, col_id: ColId) -> Option<u64> {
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

fn const_f64(plan: &PlanRef<'_>, mut expr: ExprId) -> Option<f64> {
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

fn plan_child_li(node: &PlanNode) -> Vec<PlanId> {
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

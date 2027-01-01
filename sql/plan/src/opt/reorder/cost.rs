//! Cardinality, selectivity and cost estimation backed by `StatsCatalogSpi`.

use anydb_base::{ColId, TableId};
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_spi_type::SqlType;
use anydb_sql_ir::JoinKind;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};
use smallvec::SmallVec;

use super::{
  remap::range_usize,
  sel_const::{
    const_f64, const_owned_datum, effective_ndv, unwrap_col_slot, unwrap_filter_col_slot,
  },
  selectivity::{estimate_join_on_selectivity, estimate_pred_selectivity, plan_child_li},
};
use crate::{
  Error, Result,
  catalog::StatsCatalogSpi,
  ir::{PlanId, PlanNode, PlanRef},
  opt::{
    cost::PlanCost,
    expr_util::conjunct_li,
    join::{JoinKindPlan, hash_join_work},
    pipeline::{DEFAULT_POINT_SELECTIVITY, DEFAULT_ROW_CNT},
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

struct CostEstimator<'a, S: StatsCatalogSpi + ?Sized> {
  plan: &'a PlanRef<'a>,
  stats: &'a S,
  join_kind_map: Option<&'a HashMap<PlanId, JoinKindPlan>>,
  memo: HashMap<PlanId, PlanCost>,
  visiting: HashSet<PlanId>,
  src_memo: HashMap<PlanId, Option<Vec<ColSource>>>,
}

/// Estimates `PlanCost` for every node reachable in `plan` using `stats`,
/// propagating out-of-bounds IR range errors.
pub fn try_estimate_plan_cost<S: StatsCatalogSpi + ?Sized>(
  plan: &PlanRef<'_>,
  _root: PlanId,
  stats: &S,
  join_kind_map: Option<&HashMap<PlanId, JoinKindPlan>>,
) -> Result<HashMap<PlanId, PlanCost>> {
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
      let id = PlanId(raw);
      try_populate_col_source_li(plan, id, &mut est.src_memo)?;
      let _ = est.node_cost(id);
    }
  }
  Ok(est.memo)
}

/// Estimates `PlanCost` for every node reachable in `plan` using `stats`.
pub fn estimate_plan_cost<S: StatsCatalogSpi + ?Sized>(
  plan: &PlanRef<'_>,
  _root: PlanId,
  stats: &S,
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
pub(super) fn estimate_subtree_row_cnt<S: StatsCatalogSpi + ?Sized>(
  plan: &PlanRef<'_>,
  root: PlanId,
  stats: &S,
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

impl<S: StatsCatalogSpi + ?Sized> CostEstimator<'_, S> {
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

    let (row_cnt, cpu_cost, io_cost, net_cost, width) = match node {
      PlanNode::SingleRow => (1.0, 0.1, 0.0, 0.0, 0.0),
      PlanNode::Values(values) => {
        let width = f64::from(values.col_len.max(1)) * 8.0;
        let len = values.item_li.end.saturating_sub(values.item_li.start);
        let rows = (f64::from(len) / f64::from(values.col_len.max(1))).max(1.0);
        (rows, rows.mul_add(0.01, 0.1), 0.0, 0.0, width)
      }
      PlanNode::Scan(scan) => {
        if let Some(merge) = self.plan.index_merge_of(id) {
          let width = f64::from(scan.col_li.end.saturating_sub(scan.col_li.start).max(1)) * 8.0;
          let rows = merge.estimated_row_cnt.max(1.0);
          let cpu = rows.mul_add(0.01, 0.1);
          let net = (merge.branch_li.len() as f64 + (rows / 256.0).ceil().max(1.0)) * 2.0
            + rows * width * 0.0001;
          let io = (merge.estimated_cost - cpu - net).max(0.0);
          (rows, cpu, io, net, width)
        } else {
          let base = self.stats.table_row_cnt(scan.table_id);
          let rows = match scan.filter {
            None => base,
            Some(pred) => match col_source_slice(self.plan, id, &mut self.src_memo) {
              Some(src_li) => {
                (base * estimate_pred_selectivity(self.plan, pred, src_li, self.stats)).max(1.0)
              }
              None => base,
            },
          };
          let width = f64::from(scan.col_li.end.saturating_sub(scan.col_li.start).max(1)) * 8.0;
          let io = (base * width / 16_384.0).max(1.0);
          let net = 2.0 + rows * width * 0.0001;
          (rows, base.mul_add(0.01, 0.1), io, net, width)
        }
      }
      PlanNode::IndexScan(scan) => {
        let base = self.stats.table_row_cnt(scan.table_id);
        let rows = match scan.filter {
          None => (base * DEFAULT_POINT_SELECTIVITY).max(1.0),
          Some(pred) => match col_source_slice(self.plan, id, &mut self.src_memo) {
            Some(src_li) => {
              (base * estimate_pred_selectivity(self.plan, pred, src_li, self.stats)).max(1.0)
            }
            None => base,
          },
        };
        let width = f64::from(scan.col_li.end.saturating_sub(scan.col_li.start).max(1)) * 8.0;
        let idx_io = (rows * 16.0 / 16_384.0).max(1.0);
        let lookup_io = if scan.index_only {
          0.0
        } else {
          (rows * width / 16_384.0).max(1.0) * 5.0
        };
        let net = if scan.index_only {
          2.0 + rows * 16.0 * 0.0001
        } else {
          (1.0 + (rows / 256.0).ceil().max(1.0)) * 2.0 + rows * width * 0.0001
        };
        let cpu = rows.mul_add(if scan.index_only { 0.01 } else { 0.02 }, 0.1);
        (rows, cpu, idx_io + lookup_io, net, width)
      }
      PlanNode::ViewScan(view) => {
        let rows = if view.filter.is_some() {
          match col_source_slice(self.plan, id, &mut self.src_memo) {
            Some(src_li) => fallback_scan_rows(self.plan, view.filter, src_li, self.stats),
            None => DEFAULT_ROW_CNT,
          }
        } else {
          DEFAULT_ROW_CNT
        };
        (
          rows,
          rows.mul_add(0.01, 0.1),
          0.0,
          0.0,
          f64::from(view.col_len.max(1)) * 8.0,
        )
      }
      PlanNode::SysViewScan(view) => {
        let rows = if view.filter.is_some() {
          match col_source_slice(self.plan, id, &mut self.src_memo) {
            Some(src_li) => fallback_scan_rows(self.plan, view.filter, src_li, self.stats),
            None => DEFAULT_ROW_CNT,
          }
        } else {
          DEFAULT_ROW_CNT
        };
        (
          rows,
          rows.mul_add(0.01, 0.1),
          0.0,
          0.0,
          f64::from(view.col_len.max(1)) * 8.0,
        )
      }
      PlanNode::TableFunc(tf) => (
        DEFAULT_ROW_CNT,
        DEFAULT_ROW_CNT.mul_add(0.01, 0.1),
        0.0,
        0.0,
        f64::from(tf.col_len.max(1)) * 8.0,
      ),
      PlanNode::Filter { input, pred } => {
        let sel = match col_source_slice(self.plan, *input, &mut self.src_memo) {
          Some(src_li) => estimate_pred_selectivity(self.plan, *pred, src_li, self.stats),
          None => 1.0,
        };
        let rows = (child_row * sel).max(1.0);
        (rows, rows.mul_add(0.01, 0.1), 0.0, 0.0, 8.0)
      }
      PlanNode::Project { item_li, .. } => (
        child_row,
        child_row.mul_add(0.01, 0.1),
        0.0,
        0.0,
        f64::from(item_li.end.saturating_sub(item_li.start).max(1)) * 8.0,
      ),
      PlanNode::Aggregate(agg) => {
        let groups = agg.group_li.end.saturating_sub(agg.group_li.start);
        let rows = if groups == 0 {
          1.0
        } else if let Some(src_li) = col_source_slice(self.plan, agg.input, &mut self.src_memo) {
          let group_slice = self
            .plan
            .expr_ref_li
            .get(range_usize(agg.group_li.clone()))
            .unwrap_or(&[]);
          estimate_group_expr_rows(self.plan, child_row, group_slice, src_li, self.stats)
        } else {
          child_row
        };
        (rows, rows.mul_add(0.01, 0.1), 0.0, 0.0, 8.0)
      }
      PlanNode::Sort { .. } => {
        let sort_work = child_row * child_row.max(1.0).log2().max(1.0);
        (child_row, sort_work.mul_add(0.01, 0.1), 0.0, 0.0, 8.0)
      }
      PlanNode::Window(_) | PlanNode::Lateral { .. } | PlanNode::CteRef(_) => {
        (child_row, child_row.mul_add(0.01, 0.1), 0.0, 0.0, 8.0)
      }
      PlanNode::Limit { limit, offset, .. } => {
        let rows = estimate_limit_rows(self.plan, *limit, *offset, child_row);
        (rows, rows.mul_add(0.01, 0.1), 0.0, 0.0, 8.0)
      }
      PlanNode::Distinct { input, on_li } => {
        let rows = if let Some(src_li) = col_source_slice(self.plan, *input, &mut self.src_memo) {
          if on_li.start == on_li.end {
            // Plain `DISTINCT` deduplicates the full input row.
            if src_li.is_empty() {
              child_row.max(1.0)
            } else {
              estimate_group_slots(child_row, 0..src_li.len(), src_li, self.stats)
                .unwrap_or_else(|| child_row.max(1.0))
            }
          } else {
            let on_slice = self
              .plan
              .expr_ref_li
              .get(range_usize(on_li.clone()))
              .unwrap_or(&[]);
            estimate_group_expr_rows(self.plan, child_row, on_slice, src_li, self.stats)
          }
        } else {
          child_row.max(1.0)
        };
        (rows, rows.mul_add(0.01, 0.1), 0.0, 0.0, 8.0)
      }
      PlanNode::Join(join) => {
        let left_rows = self.node_cost(join.left).row_cnt.max(1.0);
        let right_rows = self.node_cost(join.right).row_cnt.max(1.0);
        let left_ok = try_populate_col_source_li(self.plan, join.left, &mut self.src_memo).is_ok();
        let right_ok =
          try_populate_col_source_li(self.plan, join.right, &mut self.src_memo).is_ok();
        let left_src_li = left_ok
          .then(|| self.src_memo.get(&join.left).and_then(Option::as_deref))
          .flatten();
        let right_src_li = right_ok
          .then(|| self.src_memo.get(&join.right).and_then(Option::as_deref))
          .flatten();
        let sel = match (join.on, left_src_li, right_src_li) {
          (Some(on), Some(l_src), Some(r_src)) => {
            estimate_join_on_selectivity(self.plan, on, l_src, r_src, self.stats)
          }
          _ => 1.0,
        };
        let base_rows = (left_rows * right_rows * sel).max(1.0);
        let rows = match join.kind {
          JoinKind::Inner | JoinKind::Cross => base_rows,
          JoinKind::Left => base_rows.max(left_rows),
          JoinKind::Right => base_rows.max(right_rows),
          JoinKind::Full => base_rows.max(left_rows + right_rows),
          JoinKind::Semi | JoinKind::AntiSemi => base_rows.min(left_rows).max(1.0),
          JoinKind::LeftOuterSemi | JoinKind::AntiLeftOuterSemi => left_rows,
        };
        let kind = self
          .join_kind_map
          .and_then(|map| map.get(&id).copied())
          .unwrap_or_else(|| {
            if let (Some(on), Some(l_src)) = (join.on, left_src_li)
              && has_equi_conjunct(self.plan, on, l_src.len())
            {
              JoinKindPlan::HashJoin
            } else {
              JoinKindPlan::NestedLoopJoin
            }
          });
        let join_self = match kind {
          JoinKindPlan::HashJoin => hash_join_work(right_rows, left_rows, rows).mul_add(0.01, 0.1),
          JoinKindPlan::MergeJoin => (right_rows + rows).mul_add(0.01, 0.1),
          JoinKindPlan::NestedLoopJoin => (left_rows * right_rows).mul_add(0.01, rows * 0.01 + 0.1),
        };
        (rows, join_self, 0.0, 0.0, 8.0)
      }
      PlanNode::SetOp { left, right, .. } => {
        let left_rows = self.node_cost(*left).row_cnt.max(1.0);
        let right_rows = self.node_cost(*right).row_cnt.max(1.0);
        let rows = left_rows + right_rows;
        (rows, rows.mul_add(0.01, 0.1), 0.0, 0.0, 8.0)
      }
      _ => (1.0, 0.1, 0.0, 0.0, 8.0),
    };

    let self_cost = cpu_cost + io_cost + net_cost;
    let cost = PlanCost {
      row_cnt,
      self_cost,
      total_cost: child_total + self_cost,
      cpu_cost,
      io_cost,
      net_cost,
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

fn fallback_scan_rows<S: StatsCatalogSpi + ?Sized>(
  plan: &PlanRef<'_>,
  filter: Option<ExprId>,
  src_li: &[ColSource],
  stats: &S,
) -> f64 {
  filter.map_or(DEFAULT_ROW_CNT, |pred| {
    (DEFAULT_ROW_CNT * estimate_pred_selectivity(plan, pred, src_li, stats)).max(1.0)
  })
}

/// Estimates grouped output rows from expression references, falling back to
/// the conservative child count when a group key has no usable statistics.
fn estimate_group_expr_rows<S: StatsCatalogSpi + ?Sized>(
  plan: &PlanRef<'_>,
  child_rows: f64,
  expr_li: &[ExprId],
  src_li: &[ColSource],
  stats: &S,
) -> f64 {
  if expr_li.is_empty() {
    return 1.0;
  }
  let mut slot_li: SmallVec<[usize; 8]> = SmallVec::with_capacity(expr_li.len());
  let mut saw_col = false;
  for &expr in expr_li {
    if const_owned_datum(plan, expr).is_some() {
      continue;
    }
    if src_li.is_empty() {
      return child_rows.max(1.0);
    }
    let Some((slot, _)) = unwrap_filter_col_slot(plan, expr) else {
      return child_rows.max(1.0);
    };
    saw_col = true;
    if !slot_li.contains(&slot) {
      slot_li.push(slot);
    }
  }
  if !saw_col {
    return 1.0;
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

fn estimate_group_slots<S: StatsCatalogSpi + ?Sized, I: IntoIterator<Item = usize>>(
  child_rows: f64,
  group_slots: I,
  src_li: &[ColSource],
  stats: &S,
) -> Option<f64> {
  let mut prod = 1.0_f64;
  for slot in group_slots {
    let (tid, cid) = src_li.get(slot).copied().flatten()?;
    let ndv = effective_ndv(stats, tid, cid)?;
    prod = (prod * ndv as f64).min(child_rows.max(1.0));
  }
  Some(prod.clamp(1.0, child_rows.max(1.0)))
}

/// Estimates distinct group count for `group_slot_li` over an input of `child_rows`.
///
/// Returns `None` if any grouping column lacks column statistics so callers can
/// stay conservative when NDV is unknown.
pub(super) fn estimate_group_cnt<S: StatsCatalogSpi + ?Sized>(
  child_rows: f64,
  group_slot_li: &[usize],
  src_li: &[ColSource],
  stats: &S,
) -> Option<f64> {
  if group_slot_li.is_empty() {
    return Some(1.0);
  }
  estimate_group_slots(child_rows, group_slot_li.iter().copied(), src_li, stats)
}

fn try_populate_col_source_li(
  plan: &PlanRef<'_>,
  id: PlanId,
  memo: &mut HashMap<PlanId, Option<Vec<ColSource>>>,
) -> Result<()> {
  if let Some(entry) = memo.get(&id) {
    return match entry {
      Some(_) => Ok(()),
      None => Err(Error::InvalidPlan("out-of-bounds plan IR range")),
    };
  }
  // Insert placeholder before recursing so recursive CTE cycles stay finite.
  memo.insert(id, Some(Vec::new()));
  match build_col_source_li(plan, id, memo) {
    Ok(out) => {
      memo.insert(id, Some(out));
      Ok(())
    }
    Err(err) => {
      memo.insert(id, None);
      Err(err)
    }
  }
}

fn build_col_source_li(
  plan: &PlanRef<'_>,
  id: PlanId,
  memo: &mut HashMap<PlanId, Option<Vec<ColSource>>>,
) -> Result<Vec<ColSource>> {
  let Some(node) = plan.node(id) else {
    return Err(Error::InvalidPlan("missing plan node"));
  };
  match node {
    PlanNode::Scan(scan) => {
      let slice = plan
        .col_ref_li
        .get(range_usize(scan.col_li.clone()))
        .ok_or(Error::InvalidPlan("scan col_li out of bounds"))?;
      let mut li: Vec<ColSource> = slice
        .iter()
        .map(|&cid| Some((scan.table_id, cid)))
        .collect();
      li.resize(li.len() + scan.sys_col_li.len(), None);
      Ok(li)
    }
    PlanNode::IndexScan(scan) => {
      let slice = plan
        .col_ref_li
        .get(range_usize(scan.col_li.clone()))
        .ok_or(Error::InvalidPlan("index scan col_li out of bounds"))?;
      let mut li: Vec<ColSource> = slice
        .iter()
        .map(|&cid| Some((scan.table_id, cid)))
        .collect();
      li.resize(li.len() + scan.sys_col_li.len(), None);
      Ok(li)
    }
    PlanNode::Values(v) => Ok(vec![None; v.col_len as usize]),
    PlanNode::TableFunc(tf) => Ok(vec![None; tf.col_len as usize]),
    PlanNode::Filter { input, .. }
    | PlanNode::Sort { input, .. }
    | PlanNode::Limit { input, .. }
    | PlanNode::Distinct { input, .. }
    | PlanNode::Lateral { input, .. }
    | PlanNode::CteRef(input) => {
      try_populate_col_source_li(plan, *input, memo)?;
      Ok(memo.get(input).and_then(Option::clone).unwrap_or_default())
    }
    PlanNode::Project { input, item_li } => {
      try_populate_col_source_li(plan, *input, memo)?;
      let in_li = memo.get(input).and_then(Option::as_deref).unwrap_or(&[]);
      let slice = plan
        .project_item_li
        .get(range_usize(item_li.clone()))
        .ok_or(Error::InvalidPlan("project item_li out of bounds"))?;
      Ok(
        slice
          .iter()
          .map(|item| match plan.expr.node(item.expr) {
            Some(ExprNode::Column(slot)) => in_li.get(*slot as usize).copied().flatten(),
            _ => None,
          })
          .collect(),
      )
    }
    PlanNode::Aggregate(agg) => {
      try_populate_col_source_li(plan, agg.input, memo)?;
      let in_li = memo
        .get(&agg.input)
        .and_then(Option::as_deref)
        .unwrap_or(&[]);
      let group_slice = plan
        .expr_ref_li
        .get(range_usize(agg.group_li.clone()))
        .ok_or(Error::InvalidPlan("aggregate group_li out of bounds"))?;
      let agg_slice = plan
        .agg_ref_li
        .get(range_usize(agg.agg_li.clone()))
        .ok_or(Error::InvalidPlan("aggregate agg_li out of bounds"))?;
      let mut out: Vec<ColSource> = group_slice
        .iter()
        .map(|&expr| match plan.expr.node(expr) {
          Some(ExprNode::Column(slot)) => in_li.get(*slot as usize).copied().flatten(),
          _ => None,
        })
        .collect();
      out.resize(out.len() + agg_slice.len(), None);
      Ok(out)
    }
    PlanNode::Join(join) => {
      try_populate_col_source_li(plan, join.left, memo)?;
      match join.kind {
        JoinKind::Semi | JoinKind::AntiSemi => Ok(
          memo
            .get(&join.left)
            .and_then(Option::clone)
            .unwrap_or_default(),
        ),
        JoinKind::LeftOuterSemi | JoinKind::AntiLeftOuterSemi => {
          let mut left = memo
            .get(&join.left)
            .and_then(Option::clone)
            .unwrap_or_default();
          left.push(None);
          Ok(left)
        }
        _ => {
          try_populate_col_source_li(plan, join.right, memo)?;
          let left_li = memo
            .get(&join.left)
            .and_then(Option::as_deref)
            .unwrap_or(&[]);
          let right_li = memo
            .get(&join.right)
            .and_then(Option::as_deref)
            .unwrap_or(&[]);
          let mut out = Vec::with_capacity(left_li.len() + right_li.len());
          out.extend_from_slice(left_li);
          out.extend_from_slice(right_li);
          Ok(out)
        }
      }
    }
    PlanNode::SetOp { left, .. } => {
      try_populate_col_source_li(plan, *left, memo)?;
      Ok(memo.get(left).and_then(Option::clone).unwrap_or_default())
    }
    _ => Ok(Vec::new()),
  }
}

fn col_source_slice<'m>(
  plan: &PlanRef<'_>,
  id: PlanId,
  memo: &'m mut HashMap<PlanId, Option<Vec<ColSource>>>,
) -> Option<&'m [ColSource]> {
  try_populate_col_source_li(plan, id, memo).ok()?;
  memo.get(&id).and_then(Option::as_deref)
}

/// Resolves the provenance `(TableId, ColId)` of every output slot of `id`.
pub(super) fn col_source_li(
  plan: &PlanRef<'_>,
  id: PlanId,
  memo: &mut HashMap<PlanId, Option<Vec<ColSource>>>,
) -> Option<Vec<ColSource>> {
  col_source_slice(plan, id, memo).map(<[ColSource]>::to_vec)
}

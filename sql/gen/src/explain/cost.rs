//! Plan node labels, zero-allocation child iteration and memoized costing.

use core::{ops::Range, slice};

use anydb_plan::{PlanId, PlanNode, PlanRef};
use anydb_sql_ir::{JoinKind, SetOpKind};

use super::name::{ExplainName, RelationName};

/// Upper bound on any estimated cardinality or cost.
const MAX_ESTIMATE: f64 = 1.0e15;

/// Deterministic planner cost of one node.
#[derive(Debug, Clone, Copy, Default)]
pub struct Cost {
  /// Startup cost.
  pub startup: f64,
  /// Total cost.
  pub total: f64,
  /// Estimated output rows.
  pub row_cnt: f64,
  /// Estimated row width.
  pub width: f64,
}

/// Zero-allocation child iterator for one plan node.
pub enum ChildIter<'a> {
  /// Leaf node.
  None,
  /// Optional single child.
  One(Option<PlanId>),
  /// Two children, each consumed once.
  Two {
    /// Left child, taken on the first call.
    left: Option<PlanId>,
    /// Right child, taken on the second call.
    right: Option<PlanId>,
  },
  /// Slice-backed children (DML plan reference ranges).
  Slice(slice::Iter<'a, PlanId>),
}

impl Iterator for ChildIter<'_> {
  type Item = PlanId;

  fn next(&mut self) -> Option<Self::Item> {
    match self {
      Self::None => None,
      Self::One(child) => child.take(),
      Self::Two { left, right } => left.take().or_else(|| right.take()),
      Self::Slice(iter) => iter.next().copied(),
    }
  }
}

/// Children of `id` in execution order.
pub fn child_iter<'a>(plan: &'a PlanRef<'a>, id: PlanId) -> ChildIter<'a> {
  let Some(node) = plan.node(id) else {
    return ChildIter::None;
  };
  match node {
    PlanNode::Filter { input, .. }
    | PlanNode::Project { input, .. }
    | PlanNode::Sort { input, .. }
    | PlanNode::Limit { input, .. }
    | PlanNode::Distinct { input, .. }
    | PlanNode::Lateral { input, .. }
    | PlanNode::CteRef(input) => ChildIter::One(Some(*input)),
    PlanNode::Join(join) => ChildIter::Two {
      left: Some(join.left),
      right: Some(join.right),
    },
    PlanNode::Aggregate(agg) => ChildIter::One(Some(agg.input)),
    PlanNode::Window(window) => ChildIter::One(Some(window.input)),
    PlanNode::SetOp { left, right, .. } => ChildIter::Two {
      left: Some(*left),
      right: Some(*right),
    },
    PlanNode::Insert(insert) => ChildIter::One(insert.source_plan),
    PlanNode::Update(update) => plan_ref_iter(plan, update.from_plan_li.clone()),
    PlanNode::Delete(delete) => plan_ref_iter(plan, delete.using_plan_li.clone()),
    PlanNode::Merge(merge) => ChildIter::One(Some(merge.source)),
    PlanNode::Copy(copy) => ChildIter::One(copy.query),
    PlanNode::Explain(explain) => ChildIter::One(Some(explain.input)),
    _ => ChildIter::None,
  }
}

fn plan_ref_iter<'a>(plan: &'a PlanRef<'a>, range: Range<u32>) -> ChildIter<'a> {
  let start = range.start as usize;
  let end = (range.end as usize).min(plan.plan_ref_li.len());
  match plan.plan_ref_li.get(start..end) {
    Some(li) => ChildIter::Slice(li.iter()),
    None => ChildIter::None,
  }
}

/// Node type label PostgreSQL prints.
pub fn node_type(plan: &PlanRef<'_>, id: PlanId) -> &'static str {
  if plan.recursive_cte_ref(id).is_some() {
    return "Recursive Union";
  }
  let Some(node) = plan.node(id) else {
    return "Result";
  };
  match node {
    PlanNode::SingleRow => "Result",
    PlanNode::Scan(_) => "Seq Scan",
    PlanNode::IndexScan(scan) => {
      if scan.index_only {
        "Index Only Scan"
      } else {
        "Index Scan"
      }
    }
    PlanNode::ViewScan(_) => "Subquery Scan",
    PlanNode::SysViewScan(_) => "Function Scan",
    PlanNode::Values(_) => "Values Scan",
    PlanNode::TableFunc(_) => "Function Scan",
    PlanNode::Filter { .. } => "Filter",
    PlanNode::Project { .. } => "Project",
    PlanNode::Join(join) => match join.kind {
      JoinKind::Cross | JoinKind::Inner => "Nested Loop",
      JoinKind::Left | JoinKind::Right | JoinKind::Full => "Hash Join",
    },
    PlanNode::Aggregate(agg) => {
      if agg.agg_li.is_empty() {
        "Group"
      } else {
        "Aggregate"
      }
    }
    PlanNode::Window(_) => "WindowAgg",
    PlanNode::Sort { .. } => "Sort",
    PlanNode::Limit { .. } => "Limit",
    PlanNode::Distinct { .. } => "Unique",
    PlanNode::SetOp { op, all, .. } => match (op, all) {
      (SetOpKind::Union, true) => "Append",
      (SetOpKind::Union, false) => "HashAggregate",
      _ => "SetOp",
    },
    PlanNode::Insert(_) => "Insert",
    PlanNode::Update(_) => "Update",
    PlanNode::Delete(_) => "Delete",
    PlanNode::Merge(_) => "Merge",
    PlanNode::Copy(_) => "Copy",
    PlanNode::Ddl(_) => "DDL",
    PlanNode::Explain(explain) => node_type(plan, explain.input),
    PlanNode::Lateral { .. } => "Nested Loop",
    PlanNode::CteRef(_) => "CTE Scan",
  }
}

/// Relation rendered next to the node label.
pub fn relation_of<'a, N: ExplainName>(
  plan: &PlanRef<'_>,
  id: PlanId,
  name_src: &'a N,
) -> Option<&'a RelationName> {
  match plan.node(id)? {
    PlanNode::Scan(scan) => name_src.relation(scan.table_id),
    PlanNode::IndexScan(scan) => name_src.relation(scan.table_id),
    PlanNode::SysViewScan(scan) => name_src.view(scan.view_id),
    PlanNode::ViewScan(scan) => name_src.view(scan.view_id),
    PlanNode::Insert(insert) => name_src.relation(insert.table_id),
    PlanNode::Update(update) => name_src.relation(update.table_id),
    PlanNode::Delete(delete) => name_src.relation(delete.table_id),
    PlanNode::Merge(merge) => name_src.relation(merge.table_id),
    PlanNode::Copy(copy) => copy
      .table_id
      .and_then(|table_id| name_src.relation(table_id)),
    _ => None,
  }
}

/// Memoized cost table for one plan tree.
#[derive(Debug, Clone)]
pub struct CostTable {
  cost_li: Vec<Cost>,
}

impl CostTable {
  /// Computes costs once for every node reachable from `root`.
  pub fn compute(plan: &PlanRef<'_>, root: PlanId) -> Self {
    let node_cnt = plan.node_li.len();
    let mut cost_li = vec![Cost::default(); node_cnt];
    let mut state = vec![0u8; node_cnt];
    let mut stack = vec![(root, false)];
    while let Some((id, ready)) = stack.pop() {
      let index = id.index();
      if index >= node_cnt {
        continue;
      }
      if ready {
        if state[index] == 2 {
          continue;
        }
        cost_li[index] = compute_node(plan, id, &cost_li);
        state[index] = 2;
        continue;
      }
      if state[index] != 0 {
        // Already scheduled or inside a recursive cycle.
        continue;
      }
      state[index] = 1;
      stack.push((id, true));
      for child in child_iter(plan, id) {
        if child.index() < node_cnt && state[child.index()] == 0 {
          stack.push((child, false));
        }
      }
    }
    Self { cost_li }
  }

  /// Borrows one node cost.
  pub fn get(&self, id: PlanId) -> Cost {
    self.cost_li.get(id.index()).copied().unwrap_or_default()
  }
}

fn compute_node(plan: &PlanRef<'_>, id: PlanId, cost_li: &[Cost]) -> Cost {
  let mut child_total = 0.0_f64;
  let mut startup = 0.0_f64;
  let mut row_cnt = 1.0_f64;
  let mut width = 8.0_f64;
  let mut left_row = None;
  let mut right_row = None;
  for child in child_iter(plan, id) {
    let cost = cost_li.get(child.index()).copied().unwrap_or_default();
    child_total = bounded(child_total + cost.total, child_total);
    startup = startup.max(cost.startup);
    row_cnt = row_cnt.max(cost.row_cnt);
    width = width.max(cost.width);
    if left_row.is_none() {
      left_row = Some(cost.row_cnt.max(1.0));
    } else {
      right_row = Some(cost.row_cnt.max(1.0));
    }
  }
  let Some(node) = plan.node(id) else {
    return Cost {
      startup,
      total: 1.0,
      row_cnt: 1.0,
      width,
    };
  };
  let (total, out_row) = match node {
    PlanNode::Scan(_) => (1000.0, 1000.0),
    PlanNode::IndexScan(_) => (10.0, 10.0),
    PlanNode::Values(_) => (1.0, 1.0),
    PlanNode::SingleRow => (1.0, 1.0),
    PlanNode::Join(_) => {
      let left = left_row.unwrap_or(1.0);
      let right = right_row.unwrap_or(1.0);
      // Constant join selectivity keeps the estimate finite on wide joins.
      let out = bounded(left * right * 0.1, left.max(right)).clamp(1.0, MAX_ESTIMATE);
      (bounded(child_total + out, child_total), out)
    }
    PlanNode::Sort { .. } => {
      let rows = row_cnt.max(1.0);
      let log2 = rows.log2().max(1.0);
      (bounded(child_total + rows * log2, child_total), rows)
    }
    PlanNode::Aggregate(_) => {
      let out = (row_cnt / 10.0).max(1.0);
      (bounded(child_total + row_cnt, child_total), out)
    }
    PlanNode::Limit { .. } => (bounded(child_total * 0.1, child_total), row_cnt.max(1.0)),
    PlanNode::Filter { .. } | PlanNode::Distinct { .. } => {
      let out = (row_cnt * 0.5).max(1.0);
      (bounded(child_total + row_cnt, child_total), out)
    }
    PlanNode::SetOp { .. } => {
      let out = bounded(left_row.unwrap_or(0.0) + right_row.unwrap_or(0.0), row_cnt);
      (bounded(child_total, child_total), out.max(1.0))
    }
    _ => (
      bounded(child_total + row_cnt, child_total),
      row_cnt.max(1.0),
    ),
  };
  Cost {
    startup: bounded(startup, 0.0),
    total: bounded(total, 1.0).max(1.0),
    row_cnt: bounded(out_row, 1.0).max(1.0),
    width: bounded(width, 8.0),
  }
}

fn bounded(value: f64, fallback: f64) -> f64 {
  if value.is_finite() {
    value.clamp(0.0, MAX_ESTIMATE)
  } else {
    fallback
  }
}

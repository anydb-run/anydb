//! Plan node labels, zero-allocation child iteration and physical join naming.

use core::{ops::Range, slice};

use anydb_plan::{PlanId, PlanNode, PlanRef, opt::JoinKindPlan};
use anydb_sql_ir::{JoinKind, SetOpKind};

use super::{
  MAX_RENDER_DEPTH,
  name::{ExplainName, RelationName},
};
use crate::error::{Error, Result};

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
pub fn child_iter<'a>(plan: &'a PlanRef<'a>, id: PlanId) -> Result<ChildIter<'a>> {
  let node = plan.node(id).ok_or(Error::InvalidPlanNode { id: id.0 })?;
  Ok(match node {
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
    PlanNode::Update(update) => return plan_ref_iter(plan, update.from_plan_li.clone()),
    PlanNode::Delete(delete) => return plan_ref_iter(plan, delete.using_plan_li.clone()),
    PlanNode::Merge(merge) => ChildIter::One(Some(merge.source)),
    PlanNode::Copy(copy) => ChildIter::One(copy.query),
    PlanNode::Explain(explain) => ChildIter::One(Some(explain.input)),
    _ => ChildIter::None,
  })
}

fn plan_ref_iter<'a>(plan: &'a PlanRef<'a>, range: Range<u32>) -> Result<ChildIter<'a>> {
  let start = range.start as usize;
  let end = range.end as usize;
  let li = plan
    .plan_ref_li
    .get(start..end)
    .ok_or(Error::InvalidPlanRefRange {
      start: range.start,
      end: range.end,
      len: plan.plan_ref_li.len(),
    })?;
  Ok(ChildIter::Slice(li.iter()))
}

/// Node type label PostgreSQL prints.
///
/// `join_kind` is the physical algorithm chosen by the CBO. A logical join
/// without one renders as `Join` rather than guessing from its join kind.
pub fn node_type(
  plan: &PlanRef<'_>,
  id: PlanId,
  join_kind: Option<JoinKindPlan>,
) -> Result<&'static str> {
  let mut cur = id;
  let mut depth = 0usize;
  loop {
    if depth >= MAX_RENDER_DEPTH {
      return Err(Error::PlanDepthLimit {
        limit: MAX_RENDER_DEPTH,
      });
    }
    if plan.recursive_cte_ref(cur).is_some() {
      return Ok("Recursive Union");
    }
    let node = plan.node(cur).ok_or(Error::InvalidPlanNode { id: cur.0 })?;
    if let PlanNode::Explain(explain) = node {
      cur = explain.input;
      depth += 1;
      continue;
    }
    return Ok(non_explain_node_type(plan, cur, node, join_kind));
  }
}

fn non_explain_node_type(
  plan: &PlanRef<'_>,
  id: PlanId,
  node: &PlanNode,
  join_kind: Option<JoinKindPlan>,
) -> &'static str {
  match node {
    PlanNode::SingleRow | PlanNode::Explain(_) => "Result",
    PlanNode::Scan(_) if plan.index_merge_of(id).is_some() => "Index Merge",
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
      JoinKind::Semi => match join_kind {
        Some(JoinKindPlan::HashJoin) => "Hash SemiJoin",
        Some(JoinKindPlan::MergeJoin) => "Merge SemiJoin",
        Some(JoinKindPlan::NestedLoopJoin) => "Nested Loop SemiJoin",
        None => "SemiJoin",
      },
      JoinKind::AntiSemi => match join_kind {
        Some(JoinKindPlan::HashJoin) => "Hash AntiSemiJoin",
        Some(JoinKindPlan::MergeJoin) => "Merge AntiSemiJoin",
        Some(JoinKindPlan::NestedLoopJoin) => "Nested Loop AntiSemiJoin",
        None => "AntiSemiJoin",
      },
      JoinKind::LeftOuterSemi => "LeftOuterSemiJoin",
      JoinKind::AntiLeftOuterSemi => "AntiLeftOuterSemiJoin",
      _ => join_kind.map_or("Join", join_type),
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
    PlanNode::Lateral { .. } => "Nested Loop",
    PlanNode::CteRef(_) => "CTE Scan",
  }
}

/// PostgreSQL label of one physical join algorithm.
const fn join_type(kind: JoinKindPlan) -> &'static str {
  match kind {
    JoinKindPlan::HashJoin => "Hash Join",
    JoinKindPlan::MergeJoin => "Merge Join",
    JoinKindPlan::NestedLoopJoin => "Nested Loop",
  }
}

/// Relation rendered next to the node label.
pub fn relation_of<'a, N: ExplainName>(
  plan: &PlanRef<'_>,
  id: PlanId,
  name_src: &'a N,
) -> Result<Option<&'a RelationName>> {
  let node = plan.node(id).ok_or(Error::InvalidPlanNode { id: id.0 })?;
  Ok(match node {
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
  })
}

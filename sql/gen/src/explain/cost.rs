//! Plan node labels, zero-allocation child iteration and physical join naming.

use core::{ops::Range, slice};

use anydb_plan::{PlanId, PlanNode, PlanRef, opt::JoinKindPlan};
use anydb_sql_ir::{JoinKind, SetOpKind};

use super::name::{ExplainName, RelationName};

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
///
/// `join_kind` is the physical algorithm chosen by the CBO. A logical join
/// without one renders as `Join` rather than guessing from its join kind.
pub fn node_type(plan: &PlanRef<'_>, id: PlanId, join_kind: Option<JoinKindPlan>) -> &'static str {
  if plan.recursive_cte_ref(id).is_some() {
    return "Recursive Union";
  }
  let Some(node) = plan.node(id) else {
    return "Result";
  };
  match node {
    PlanNode::SingleRow => "Result",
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
    PlanNode::Explain(explain) => node_type(plan, explain.input, join_kind),
    PlanNode::Lateral { .. } => "Nested Loop",
    PlanNode::CteRef(_) => "CTE Scan",
  }
}

/// PostgreSQL label of one physical join algorithm.
pub const fn join_type(kind: JoinKindPlan) -> &'static str {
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

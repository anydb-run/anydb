//! Oracle-specific plan side tables carried beside the flat node list.
//!
//! The shared [`PlanNode`](super::PlanNode) set is also consumed by the
//! PostgreSQL and MariaDB binders, so a dialect-only operator is registered as
//! a side entry keyed by a carrier node instead of widening the shared enum.
//! The hierarchy and sequence executors look up their entry by carrier id and
//! never interpret the carrier itself.

use anydb_expr::ExprId;

use super::{PlanId, SortKey, vec_heap_bytes};
use crate::catalog::SequenceMeta;

/// One `SYS_CONNECT_BY_PATH` projection of a hierarchical plan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HierarchyPath {
  /// Input column rendered into the path.
  pub col_slot: u32,
  /// Separator inserted before every element.
  pub sep: String,
}

impl HierarchyPath {
  /// Heap bytes behind the separator buffer.
  pub fn heap_bytes(&self) -> usize {
    self.sep.capacity()
  }
}

/// `START WITH ... CONNECT BY` execution carried by one carrier node.
#[derive(Debug, Clone, PartialEq)]
pub struct HierarchyPlan {
  /// Row source scanned for parents and children.
  pub input: PlanId,
  /// Number of base columns before the pseudo columns.
  pub base_width: u32,
  /// Root row filter; `None` makes every input row a root.
  pub start_with: Option<ExprId>,
  /// Parent-to-child predicate over `[child, parent, pseudo...]`.
  pub connect_by: ExprId,
  /// Whether `NOCYCLE` suppresses cycle diagnostics.
  pub nocycle: bool,
  /// `SYS_CONNECT_BY_PATH` projections in first-seen order.
  pub path_li: Vec<HierarchyPath>,
  /// `ORDER SIBLINGS BY` keys evaluated on the base row.
  pub sibling_key_li: Vec<SortKey>,
  /// Maximum traversal depth before the executor aborts.
  pub max_depth: u32,
  /// Whether the parent-to-child predicate mentions `PRIOR`.
  ///
  /// Without `PRIOR` the traversal never follows an edge, so revisiting the
  /// same input row is a fan-out such as `CONNECT BY LEVEL <= 5`, not a cycle.
  pub uses_prior: bool,
}

impl HierarchyPlan {
  /// Heap bytes behind the path and sibling-key carriers.
  ///
  /// Both carriers hold `Copy` rows except the path separator, whose buffer
  /// is charged beside the two vector buffers.
  pub fn heap_bytes(&self) -> usize {
    vec_heap_bytes(&self.path_li)
      + self
        .path_li
        .iter()
        .map(HierarchyPath::heap_bytes)
        .sum::<usize>()
      + vec_heap_bytes(&self.sibling_key_li)
  }
}

/// Sequence pseudocolumn requested by one expression.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SequenceCallKind {
  /// `sequence.NEXTVAL`.
  NextVal,
  /// `sequence.CURRVAL`.
  CurrVal,
}

/// One sequence pseudocolumn occurrence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SequenceCall {
  /// Pseudocolumn family.
  pub kind: SequenceCallKind,
  /// Folded sequence name as written by the session.
  pub name: String,
}

impl SequenceCall {
  /// Heap bytes behind the folded-name buffer.
  pub fn heap_bytes(&self) -> usize {
    self.name.capacity()
  }
}

/// Sequence projection carried by one carrier node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SequencePlan {
  /// Row source whose rows drive one value per occurrence.
  pub input: PlanId,
  /// Pseudocolumn occurrences in projection order.
  pub call_li: Vec<SequenceCall>,
  /// Catalog policy of every occurrence, index-aligned with `call_li`.
  /// `None` means the binder snapshot omitted the sequence.
  pub meta_li: Vec<Option<SequenceMeta>>,
}

impl SequencePlan {
  /// Number of columns appended to the input row.
  pub fn width(&self) -> usize {
    self.call_li.len()
  }

  /// Heap bytes behind the call and catalog-policy carriers.
  pub fn heap_bytes(&self) -> usize {
    vec_heap_bytes(&self.call_li)
      + self
        .call_li
        .iter()
        .map(SequenceCall::heap_bytes)
        .sum::<usize>()
      + vec_heap_bytes(&self.meta_li)
      + self
        .meta_li
        .iter()
        .flatten()
        .map(|meta| meta.name.capacity())
        .sum::<usize>()
  }
}

impl HierarchyPlan {
  /// Number of pseudo columns appended to every output row.
  pub fn pseudo_width(&self) -> usize {
    // `LEVEL`, `CONNECT_BY_ISLEAF`, `CONNECT_BY_ISCYCLE` and every path.
    3usize.saturating_add(self.path_li.len())
  }

  /// Output width of the hierarchy operator.
  ///
  /// The child columns are followed by one parent-column block, then `LEVEL`,
  /// `CONNECT_BY_ISLEAF`, `CONNECT_BY_ISCYCLE` and every path.
  pub fn out_width(&self) -> usize {
    (self.base_width as usize)
      .saturating_mul(2)
      .saturating_add(self.pseudo_width())
  }
}

/// Sequence pseudocolumns evaluated once per DML row.
///
/// `UPDATE`, `DELETE` and `MERGE` carry no input plan that could hold the
/// sequence projection, so the binder records the occurrences beside the DML
/// node. The appended slots start after `base`, the width of the row the DML
/// condition is evaluated on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DmlSequencePlan {
  /// Width of the DML row before the appended sequence columns.
  pub base: u32,
  /// Pseudocolumn occurrences in evaluation order.
  pub call_li: Vec<SequenceCall>,
}

impl DmlSequencePlan {
  /// Heap bytes behind the per-row sequence calls.
  pub fn heap_bytes(&self) -> usize {
    vec_heap_bytes(&self.call_li)
      + self
        .call_li
        .iter()
        .map(SequenceCall::heap_bytes)
        .sum::<usize>()
  }
}

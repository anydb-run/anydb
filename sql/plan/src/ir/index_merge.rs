//! Multi-index `OR` union (`IndexMerge`) plan side-table entries.

use anydb_base::{ColId, IndexId, KeyRange, TableId};
use anydb_expr::ExprId;

/// One disjunctive branch of an `IndexMerge` scan.
#[derive(Debug, Clone, PartialEq)]
pub struct IndexMergeBranch {
  /// Secondary index scanned by this branch, or `None` for a primary-key range branch.
  pub index_id: Option<IndexId>,
  /// Leading key columns matched by this branch's predicates.
  pub key_col_li: Vec<ColId>,
  /// Branch predicate expression from the disjunctive `OR` arm.
  pub filter: Option<ExprId>,
  /// Pre-encoded `[start, stop)` key ranges when statically derivable.
  pub range_li: Vec<KeyRange>,
  /// Estimated selectivity of this branch in `[0.0, 1.0]`.
  pub selectivity: f64,
}

/// Multi-index `OR` union scan attached to a carrier [`super::ScanNode`].
#[derive(Debug, Clone, PartialEq)]
pub struct IndexMergePlan {
  /// Scanned base table.
  pub table_id: TableId,
  /// Disjunctive index or primary-key branches (at least two).
  pub branch_li: Vec<IndexMergeBranch>,
  /// Estimated combined output row count after handle deduplication.
  pub estimated_row_cnt: f64,
  /// Estimated total cost (index scans, handle sort/dedup, and base-table lookup).
  pub estimated_cost: f64,
}

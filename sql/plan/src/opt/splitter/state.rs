//! Post-order walk accumulator shared by the splitter methods.

use anydb_base::{ScopeId, SqlType, TierPolicy};
use anydb_expr::ExprId;

use crate::ir::{AggregateNode, IndexScanNode, PlanId, ScanNode, SortKey, WindowNode};

/// Chosen physical scan of a post-order subtree.
///
/// A base-table scan and an index scan are mutually exclusive, so one
/// discriminating enum replaces two independent `Option<Box<_>>` fields and
/// removes the impossible state where both are set.
#[derive(Debug, Default)]
pub(crate) enum ScanPick {
  /// No scan has been chosen yet.
  #[default]
  None,
  /// Base-table scan.
  Base(Box<ScanNode>),
  /// Index scan.
  Index(Box<IndexScanNode>),
}

impl ScanPick {
  /// Base-table scan, if this subtree chose one.
  pub(crate) fn base(&self) -> Option<&ScanNode> {
    match self {
      Self::Base(scan) => Some(scan),
      Self::None | Self::Index(_) => None,
    }
  }

  /// Index scan, if this subtree chose one.
  pub(crate) fn index(&self) -> Option<&IndexScanNode> {
    match self {
      Self::Index(scan) => Some(scan),
      Self::None | Self::Base(_) => None,
    }
  }

  /// Whether any scan was chosen.
  pub(crate) const fn is_some(&self) -> bool {
    !matches!(self, Self::None)
  }

  /// Number of row slots emitted by the chosen scan, including system columns.
  pub(crate) fn row_width(&self) -> u32 {
    match self {
      Self::Base(scan) => scan
        .col_li
        .end
        .saturating_sub(scan.col_li.start)
        .saturating_add(u32::try_from(scan.sys_col_li.len()).unwrap_or(u32::MAX)),
      Self::Index(scan) => scan
        .col_li
        .end
        .saturating_sub(scan.col_li.start)
        .saturating_add(u32::try_from(scan.sys_col_li.len()).unwrap_or(u32::MAX)),
      Self::None => 0,
    }
  }

  /// Logical table id of the chosen scan.
  pub(crate) const fn table_id(&self) -> Option<anydb_base::TableId> {
    match self {
      Self::Base(scan) => Some(scan.table_id),
      Self::Index(scan) => Some(scan.table_id),
      Self::None => None,
    }
  }
}

#[derive(Debug, Default)]
pub(crate) struct WalkState {
  /// Chosen base-table or index scan.
  pub(crate) scan: ScanPick,
  /// Plan node id of the chosen scan, if any.
  pub(crate) scan_id: Option<PlanId>,
  /// Mode A scope propagated from the scan subtree, including joins.
  pub(crate) scope_id: Option<ScopeId>,
  /// Tier placement propagated from the scan subtree, including joins.
  pub(crate) tier_policy: Option<TierPolicy>,
  pub(crate) agg: Option<AggregateNode>,
  /// Whether the aggregate input reaches its scan through filters only.
  pub(crate) agg_direct: bool,
  /// Snapshot of a single direct `Project` sitting immediately below the
  /// active `Aggregate` (with only `Filter`s below that `Project`).
  pub(crate) agg_project_item_li: Option<Vec<ExprId>>,
  /// Group-by keys of a correlated scalar aggregate partial pushdown.
  pub(crate) corr_group_li: Option<Vec<ExprId>>,
  pub(crate) window: Option<WindowNode>,
  pub(crate) window_k: Option<u64>,
  /// Number of projections between the active window and its scan.
  pub(crate) window_input_project_depth: u32,
  pub(crate) filter_li: Vec<ExprId>,
  /// Filters that belong to a row-security `USING` barrier.
  pub(crate) rls_filter_li: Vec<ExprId>,
  /// Whether a row-security predicate filters this scan.
  pub(crate) rls: bool,
  /// Count of filters that sit above a shape-changing operator.
  pub(crate) above_filter_cnt: u32,
  /// Count of above-shape filters that act as `HAVING` directly over the active
  /// aggregate (no intervening window, distinct, join, limit or barrier).
  pub(crate) having_filter_cnt: u32,
  /// Predicates that sit above a shape-changing operator.
  pub(crate) above_pred_li: Vec<ExprId>,
  /// Whether a predicate sits above the current sort.
  ///
  /// Filtering commutes with sorting, but it does not commute with a pushed
  /// top-N: truncating before the filter would drop rows that pass it.
  pub(crate) filter_above_sort: bool,
  pub(crate) sort_key_li: Vec<SortKey>,
  pub(crate) sort_cnt: u32,
  /// Whether every sort key expression was resolved to scan slots.
  pub(crate) sort_slots_resolved: bool,
  pub(crate) limit: Option<u64>,
  pub(crate) offset: Option<u64>,
  pub(crate) offset_non_const: bool,
  pub(crate) limit_non_const: bool,
  pub(crate) project_cnt: u32,
  /// Number of `Project` nodes seen since the scan.
  pub(crate) project_depth: u32,
  /// Whether the outermost projection reads scan columns directly.
  pub(crate) project_direct: bool,
  pub(crate) project_item_li: Vec<ExprId>,
  /// Whether a projection sits above the window output.
  pub(crate) key_slot: Option<u32>,
  pub(crate) has_join: bool,
  pub(crate) distinct: bool,
  pub(crate) unsupported: bool,
  pub(crate) barrier: bool,
  pub(crate) filter_above: bool,
  /// Whether an operator between the scan and this point changed row shape.
  pub(crate) shape_changed: bool,
  pub(crate) out_ty_li: Vec<SqlType>,
  pub(crate) scan_col_cnt: u32,
}

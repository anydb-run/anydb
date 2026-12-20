//! Coprocessor / root task model (`attach2Task`) for post-order pushdown splitting.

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

/// Limit and offset specification attached to a task.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct LimitSpec {
  pub(crate) limit: Option<u64>,
  pub(crate) offset: Option<u64>,
  pub(crate) non_const: bool,
}

impl LimitSpec {
  /// Whether no `Limit` operator has been attached yet.
  pub(crate) const fn is_empty(self) -> bool {
    self.limit.is_none() && self.offset.is_none() && !self.non_const
  }

  /// Whether both limit and offset are compile-time constants (or absent).
  pub(crate) const fn is_const(self) -> bool {
    !self.non_const
  }

  /// Combined `limit + offset` row bound when both are constant.
  pub(crate) fn row_limit(self) -> Option<u64> {
    self
      .limit
      .zip(self.offset)
      .map(|(limit, offset)| limit.saturating_add(offset))
  }

  /// Whether the coordinator still needs a local `Limit` operator.
  pub(crate) fn needs_local_limit(self) -> bool {
    self.limit.is_some() || self.non_const || self.offset.unwrap_or(0) > 0
  }
}

/// Pending projection attached to a coprocessor task.
#[derive(Debug, Clone)]
pub(crate) struct PendingProject {
  pub(crate) item_li: Vec<ExprId>,
  /// Whether this projection reads raw scan slots directly.
  pub(crate) direct: bool,
  /// Number of `Project` nodes seen above the scan.
  pub(crate) depth: u32,
}

/// Pending sort attached to a coprocessor task.
#[derive(Debug, Clone)]
pub(crate) struct PendingSort {
  pub(crate) key_li: Vec<SortKey>,
  /// Whether every sort key expression resolved to scan slots.
  pub(crate) slots_resolved: bool,
  /// Whether a predicate arrived above this sort (commutes with sort, blocks TopN).
  pub(crate) filter_above: bool,
}

/// Pending aggregate attached to a root task wrapping a coprocessor task.
#[derive(Debug, Clone)]
pub(crate) struct PendingAgg {
  pub(crate) node: AggregateNode,
  /// Whether the aggregate reads scan rows (plus filters) directly.
  pub(crate) direct: bool,
  /// Direct `Project` immediately beneath the aggregate, if any.
  pub(crate) input_project_li: Option<Vec<ExprId>>,
  /// Group-by keys of a correlated scalar aggregate partial pushdown.
  pub(crate) corr_group_li: Option<Vec<ExprId>>,
}

/// Pending window attached to a root task wrapping a coprocessor task.
#[derive(Debug, Clone)]
pub(crate) struct PendingWindow {
  pub(crate) node: WindowNode,
  /// Partition top-N bound discovered from filters below the window.
  pub(crate) k: Option<u64>,
  /// Projection depth beneath the window.
  pub(crate) input_project_depth: u32,
}

/// Coprocessor-eligible pipeline rooted at a single base-table or index scan.
///
/// Operators attach bottom-up as long as they preserve TiKV execution legality.
/// Once a coordinator-only boundary (`Aggregate`, `Window`, `Distinct`, a filter
/// above `Project`/`Limit`, or a barrier) arrives, the task transitions to
/// [`RootTask`].
#[derive(Debug)]
pub(crate) struct CopTask {
  pub(crate) scan: ScanPick,
  pub(crate) scan_id: PlanId,
  pub(crate) key_slot: Option<u32>,
  pub(crate) scan_col_cnt: u32,
  pub(crate) scope_id: Option<ScopeId>,
  pub(crate) tier_policy: Option<TierPolicy>,
  /// Conjunctive filters below the shape-changing boundary.
  pub(crate) filter_li: Vec<ExprId>,
  /// Row-security `USING` predicates (kept ahead of user filters).
  pub(crate) rls_filter_li: Vec<ExprId>,
  pub(crate) rls: bool,
  /// Optional pending projection over the scan.
  pub(crate) project: Option<PendingProject>,
  /// Optional pending sort over the scan (or direct adjacent projection).
  pub(crate) sort: Option<PendingSort>,
  /// Optional pending limit/offset.
  pub(crate) limit: LimitSpec,
  /// Output column types populated by the outermost projection.
  pub(crate) out_ty_li: Vec<SqlType>,
}

/// Coordinator pipeline produced when a subtree crosses a root-task boundary.
#[derive(Debug, Default)]
pub(crate) struct RootTask {
  /// Optional scan-backed coprocessor task pushed beneath this root task.
  pub(crate) cop: Option<CopTask>,
  /// Optional aggregate executed in two stages (`PartialAgg` + `FinalAgg`) or locally.
  pub(crate) agg: Option<PendingAgg>,
  /// Optional window executed locally with optional pushed partition `TopN`.
  pub(crate) window: Option<PendingWindow>,
  /// Whether a local sort runs on the coordinator.
  pub(crate) local_sort: bool,
  /// Whether duplicate elimination runs on the coordinator.
  pub(crate) distinct: bool,
  /// Limit/offset running on the coordinator.
  pub(crate) limit: LimitSpec,
  /// Predicates sitting above a shape-changing operator (`HAVING`, `QUALIFY`, etc.).
  pub(crate) above_pred_li: Vec<ExprId>,
  /// Filters retained on a barrier/local-only scan.
  pub(crate) scan_filter_li: Vec<ExprId>,
  /// RLS filters retained on a barrier/local-only scan.
  pub(crate) rls_filter_li: Vec<ExprId>,
  /// Scan metadata retained for barrier/local-only pipelines.
  pub(crate) scan: ScanPick,
  pub(crate) scan_id: Option<PlanId>,
  pub(crate) scan_col_cnt: u32,
  pub(crate) scope_id: Option<ScopeId>,
  pub(crate) tier_policy: Option<TierPolicy>,
  pub(crate) has_join: bool,
  pub(crate) unsupported: bool,
  pub(crate) is_barrier: bool,
  /// Number of `Project` nodes attached after crossing into `RootTask`.
  pub(crate) project_depth: u32,
  pub(crate) out_ty_li: Vec<SqlType>,
}

/// Result of attaching one logical plan node in post-order (`attach2Task`).
#[derive(Debug)]
pub(crate) enum Task {
  /// Active coprocessor pipeline that can still absorb TiKV-pushable operators.
  Cop(Box<CopTask>),
  /// Coordinator pipeline above a root-task boundary.
  Root(Box<RootTask>),
}

impl Task {
  pub(crate) fn scope_id(&self) -> Option<ScopeId> {
    match self {
      Self::Cop(cop) => cop.scope_id,
      Self::Root(root) => root.scope_id,
    }
  }

  pub(crate) fn tier_policy(&self) -> Option<TierPolicy> {
    match self {
      Self::Cop(cop) => cop.tier_policy,
      Self::Root(root) => root.tier_policy,
    }
  }
}

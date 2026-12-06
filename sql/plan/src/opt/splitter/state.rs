//! Post-order walk accumulator shared by the splitter methods.

use anydb_base::{ScopeId, SqlType, TierPolicy};
use anydb_expr::ExprId;

use crate::ir::{AggregateNode, IndexScanNode, PlanId, ScanNode, SortKey, WindowNode};

#[derive(Debug, Default)]
pub(crate) struct WalkState {
  pub(crate) scan: Option<Box<ScanNode>>,
  pub(crate) index: Option<Box<IndexScanNode>>,
  /// Plan node id of the chosen scan, if any.
  pub(crate) scan_id: Option<PlanId>,
  /// Mode A scope propagated from the scan subtree, including joins.
  pub(crate) scope_id: Option<ScopeId>,
  /// Tier placement propagated from the scan subtree, including joins.
  pub(crate) tier_policy: Option<TierPolicy>,
  pub(crate) agg: Option<AggregateNode>,
  pub(crate) window: Option<WindowNode>,
  pub(crate) window_k: Option<u64>,
  pub(crate) filter_li: Vec<ExprId>,
  /// Filters that belong to a row-security `USING` barrier.
  pub(crate) rls_filter_li: Vec<ExprId>,
  /// Whether a row-security predicate filters this scan.
  pub(crate) rls: bool,
  /// Count of filters that sit above a shape-changing operator.
  pub(crate) above_filter_cnt: u32,
  /// Predicates that sit above a shape-changing operator.
  pub(crate) above_pred_li: Vec<ExprId>,
  pub(crate) sort_key_li: Vec<SortKey>,
  pub(crate) sort_cnt: u32,
  pub(crate) limit: Option<u64>,
  pub(crate) offset: Option<u64>,
  pub(crate) offset_non_const: bool,
  pub(crate) limit_non_const: bool,
  pub(crate) project_cnt: u32,
  /// Whether the outermost projection reads scan columns directly.
  pub(crate) project_direct: bool,
  pub(crate) project_item_li: Vec<ExprId>,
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

//! TiKV 9 cost-based optimizer: range pruning, pushdown splitting, statistics
//! and join reordering.

pub mod analyze;
pub mod decorrelate;
pub mod elide;
mod expr_remap;
pub mod fold;
pub mod index;
pub mod index_merge;
pub mod join;
pub mod keyrange;
pub mod limit_pushdown;
pub mod or_factor;
pub mod order;
pub mod param_hint;
pub mod pipeline;
pub mod predicate_pushdown;
pub mod prune;
pub mod read;
pub mod reorder;
pub mod splitter;
pub mod stat;

pub use analyze::{AnalyzeKind, AnalyzePlan, REQ_TYPE_ANALYZE, REQ_TYPE_DAG};
pub use decorrelate::decorrelate_subqueries;
pub use elide::elide_conjunct;
pub use fold::{fold_constants, fold_constants_with_policy};
pub use index::{
  AccessBound, AccessChoice, AccessCost, AccessPath, AccessProbe, AccessSource, BoundCount,
  BoundSource, IndexChoice, IndexMergeBranchChoice, IndexMergeChoice, IndexPredicate, IndexProbe,
  MissingInfo, OrBranchProbe, PredClass, index_choice_li, index_choice_li_with_limit,
  is_plain_btree, pk_point_col_li, primary_key_col_li, select_access_path, select_index,
  select_index_merge_path, select_scan_access, select_scan_access_with_limit,
};
pub use index_merge::{TableMetaLookup, plan_index_merge};
pub use join::{JoinEdge, JoinKindPlan, JoinPlan, RelStat, ReorderAlgorithm, reorder};
pub use keyrange::{
  PruneResult, SCOPE_COL_ID, SCOPE_KEY_PREFIX, SCOPE_UPPER_TAG, clamp_range, index_scope_col_len,
  intersect_list, literal_key_bytes, normalize, prune_scan, register_scope_col, scope_prefix,
  scope_range,
};
pub use limit_pushdown::push_limit_down;
pub use or_factor::factor_or_predicates;
pub use param_hint::{param_schema_hint, param_schema_hint_with_value};
pub use pipeline::{DEFAULT_POINT_SELECTIVITY, DEFAULT_ROW_CNT, OptimizerPipeline};
pub use predicate_pushdown::push_predicate_down;
pub use prune::{ColumnTyLookup, prune_columns, prune_columns_narrow_filters};
pub use read::{CoprDispatch, ReadStrategy, ReplicaRead, StaleRead};
pub use reorder::{ReorderReport, estimate_plan_cost, reorder_join};
pub use splitter::{
  AggAnalysis, DagRuntimeStat, ExistsBoundOp, ExistsPartialAggKind, ExistsPartialAggSpec,
  LeafPushdown, LocalExec, PartialAggKind, PartialColumn, PartitionTopN, PlanCost, PushdownPlan,
  RuntimeFilterHint, RuntimeFilterKind, SplitterCtx, TiKvExec, TiKvPushdownSplitter, VectorTopN,
  analyze_aggregate, analyze_exists_partial_agg, binary_ne_minmax_safe, conjunct_li,
  detect_partition_top_n, detect_vector_top_n, expr_eq,
};
pub use stat::{
  ByteHistogram, ColumnStat, CountMinSketch, Histogram, HistogramBucket, TOP_N_K, TableStat, TopN,
};

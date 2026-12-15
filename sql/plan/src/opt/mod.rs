//! TiKV 9 cost-based optimizer: range pruning, pushdown splitting, statistics
//! and join reordering.

pub mod analyze;
pub mod elide;
pub mod index;
pub mod join;
pub mod keyrange;
pub mod param_hint;
pub mod pipeline;
pub mod prune;
pub mod read;
pub mod reorder;
pub mod splitter;
pub mod stat;

pub use analyze::{AnalyzeKind, AnalyzePlan, REQ_TYPE_ANALYZE, REQ_TYPE_DAG};
pub use elide::elide_conjunct;
pub use index::{
  AccessCost, AccessPath, AccessProbe, IndexChoice, IndexPredicate, IndexProbe, PredClass,
  is_plain_btree, pk_point_col_li, primary_key_col_li, score_index_li, select_access_path,
  select_index,
};
pub use join::{JoinEdge, JoinKindPlan, JoinPlan, RelStat, ReorderAlgorithm, reorder};
pub use keyrange::{
  PruneResult, SCOPE_COL_ID, SCOPE_KEY_PREFIX, SCOPE_UPPER_TAG, clamp_range, index_scope_col_len,
  intersect_list, literal_key_bytes, normalize, prune_scan, register_scope_col, scope_prefix,
  scope_range,
};
pub use param_hint::param_schema_hint;
pub use pipeline::{DEFAULT_POINT_SELECTIVITY, DEFAULT_ROW_CNT, OptimizerPipeline};
pub use prune::prune_columns;
pub use read::{CoprDispatch, ReadStrategy, ReplicaRead, StaleRead};
pub use reorder::{ReorderReport, estimate_plan_cost, reorder_join};
pub use splitter::{
  AggAnalysis, DagRuntimeStat, LeafPushdown, LocalExec, PartialAggKind, PartialColumn,
  PartitionTopN, PlanCost, PushdownPlan, RuntimeFilterHint, RuntimeFilterKind, SplitterCtx,
  TiKvExec, TiKvPushdownSplitter, VectorTopN, analyze_aggregate, conjunct_li,
  detect_partition_top_n, detect_vector_top_n,
};
pub use stat::{
  ByteHistogram, ColumnStat, CountMinSketch, Histogram, HistogramBucket, TOP_N_K, TableStat, TopN,
};

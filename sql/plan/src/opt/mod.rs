//! Cost-based optimizer: range pruning, expression utilities, statistics
//! and join reordering.

pub mod analyze;
pub mod cost;
pub mod decorrelate;
pub mod elide;
mod expr_remap;
pub mod expr_util;
pub mod fold;
pub mod hnsw;
pub mod index;
pub mod index_merge;
pub mod join;
pub mod keyrange;
pub mod limit_pushdown;
pub mod or_factor;
pub mod order;
pub mod pipeline;
pub mod predicate_pushdown;
pub mod prune;
pub mod reorder;
pub mod stat;

pub use analyze::AnalyzePlan;
pub use cost::PlanCost;
pub use decorrelate::decorrelate_subqueries;
pub use elide::elide_conjunct;
pub use expr_util::{conjunct_li, expr_eq, supports_probe_runtime_filter};
pub use fold::{
  fold_constants, fold_constants_with_policy, try_fold_constants, try_fold_constants_with_policy,
};
pub use hnsw::{plan_hnsw_ann, try_plan_hnsw_ann};
pub use index::{
  AccessBound, AccessChoice, AccessCost, AccessPath, AccessProbe, AccessSource, BoundCount,
  BoundSource, IndexChoice, IndexMergeBranchChoice, IndexMergeChoice, IndexPredicate, IndexProbe,
  MissingInfo, OrBranchProbe, PredClass, index_choice_li, index_choice_li_with_limit,
  is_plain_btree, pk_point_col_li, primary_key_col_li, select_access_path, select_index,
  select_index_merge_path, select_scan_access, select_scan_access_with_limit, try_index_choice_li,
  try_index_choice_li_with_limit, try_pk_point_col_li, try_primary_key_col_li,
  try_select_access_path, try_select_index, try_select_index_merge_path, try_select_scan_access,
  try_select_scan_access_with_limit,
};
pub use index_merge::{TableMetaLookup, plan_index_merge};
pub use join::{
  JoinEdge, JoinKindPlan, JoinPlan, RelStat, ReorderAlgorithm, RuntimeFilterHint,
  RuntimeFilterKind, reorder,
};
pub use keyrange::{PruneResult, intersect_list, literal_key_bytes, normalize, prune_scan};
pub use limit_pushdown::push_limit_down;
pub use or_factor::factor_or_predicates;
pub use pipeline::{DEFAULT_POINT_SELECTIVITY, DEFAULT_ROW_CNT, OptimizerPipeline};
pub use predicate_pushdown::push_predicate_down;
pub use prune::{ColumnTyLookup, prune_columns, prune_columns_narrow_filters};
pub use reorder::{ReorderReport, estimate_plan_cost, reorder_join, try_estimate_plan_cost};
pub use stat::{ColumnStat, TOP_N_K, TableStat, TopN};

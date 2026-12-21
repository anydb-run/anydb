//! Vectorized pull executor for PostgreSQL 19 on TiKV 9.
//!
//! The executor is a single-core `!Send` pipeline: every operator is a
//! [`PhysExec`] enum variant, every pull goes through an explicit `match self`,
//! and every batch boundary runs a cooperative [`ExecContext::checkpoint`] that
//! observes cancellation and statement/transaction deadlines. Synchronous
//! metadata such as the output schema uses the `#[enum_dispatch]`
//! [`ExecutorMeta`] trait only.
//!
//! Static set filters come from `xor_filter`: they may reject a probe but never
//! confirm a match, so joins still verify the exact hash bucket. Spilled runs
//! are `anydb_frame` frames with CRC32 and an optional independently checksummed
//! filter that is dropped when the outer checksum does not match.

#![recursion_limit = "256"]


pub(crate) mod aggregate;
pub(crate) mod analyze;
pub(crate) mod builtin;
pub(crate) mod checkpoint;
pub(crate) mod chunk;
pub(crate) mod compile;
pub(crate) mod context;
pub(crate) mod copy;
pub(crate) mod ddl;
pub(crate) mod dml;
pub(crate) mod eq_key;
pub(crate) mod error;
pub(crate) mod eval;
pub(crate) mod expr;
pub(crate) mod hierarchy;
pub(crate) mod operator;
pub mod parallel;
pub(crate) mod runtime_filter;
pub(crate) mod scan;
pub(crate) mod sequence;
pub(crate) mod spill;
pub(crate) mod table_func;
pub(crate) mod window;

pub use aggregate::{
  AggOrderKey, AggSpec, AggregateExec, PartialAggLayout, PartialStateCol, PartialVar, cube_set_li,
  rollup_set_li,
};
pub use analyze::{
  AnalyzeColumnResp, AnalyzeExec, AnalyzeResp, FmSketch, REQUEST_SOURCE, TABLE_STAT_COL,
  decode_analyze_resp, decode_native_analyze_response, encode_analyze_resp, stats_key,
};
pub use anydb_index::Handle;
pub use builtin::eval_builtin;
pub use checkpoint::{SyncCheckpoint, checkpoint_tick};
pub use chunk::{DEFAULT_CHUNK_ROW_CNT, DataChunk, DataRow};
pub use compile::{
  CompiledDag, Compiler, CteStateMap, DagCompileCtx, ExistsPartialAggLeaf, LeafBuildCtx,
  LeafBuilder, PkScanPart, compile, compile_as, compile_dag_plan, compile_rc, compile_rc_as,
  dml_correlated_subquery_li, expr_subquery_li, plan_uses_outer,
};
pub use context::{ExecContext, UsageAccumulator, UsageDelta, dialect_policy};
pub use copy::{
  CopyCfg, CopyFormat, CopyFromExec, CopyParser, CopyReport, CopyToExec, copy_to_text,
  copy_to_text_row_li, copy_to_text_tz, parse_copy, reject_copy_from_system,
};
pub use ddl::{ddl_implicit_commit, ddl_post_commit, ddl_pre_commit, txn_ddl_policy};
pub use dml::{
  AutoIdCache, BeforeOutcome, ConflictActionSpec, ConflictSpec, DeferredAutoId, DeleteCfg,
  DeleteExec, DmlCoreHost, DmlCorrelatedSubquery, DmlEvent, DmlExtensionHost, DmlHostSpi,
  IndexHandle, InsertCfg, InsertExec, MergeActionSpec, MergeCfg, MergeExec, MergeWhen,
  NoPartitionHost, NoTriggerHost, PartitionTarget, ReturningSpec, UpdateCfg, UpdateExec,
  defer_auto_id_default, defer_default_for, deferred_auto_id,
};
pub use error::{
  Error, Result, SQLSTATE_CARDINALITY_VIOLATION, SQLSTATE_UNIQUE_VIOLATION, SysViewError,
};
pub use eval::{
  EvalEnv, EvalScratch, OuterRowCell, PluginResult, PluginSqlResult, SlotValue, SubqueryCell,
  SysEvalHost, SysViewHostSpi, eval_bool, eval_bool_env, eval_expr, eval_expr_async, eval_expr_env,
  eval_expr_offset, eval_expr_offset_env, eval_expr_with, eval_expr_with_col_li,
  eval_expr_with_col_li_env, eval_expr_with_env, eval_expr_with_offset, eval_expr_with_offset_env,
  eval_plugin_srf, eval_reg_oid_cast, eval_row_async, plugin_feature_not_supported,
  predicate_holds, predicate_holds_env,
};
pub use expr::{BoundScalar, LaneBoundScalar, Predicate, ScalarExpr, cmp_datum, datum_text};
pub use hierarchy::{HierarchyCfg, HierarchyExec, SiblingKey};
pub use operator::{
  CorrelatedExecMode, CorrelatedMode, CorrelatedSubqueryExec, CorrelatedSubqueryPlan,
  CorrelatedSubquerySpec, DecorrelatedExists, DecorrelatedIn, DecorrelatedQuantified,
  DecorrelatedScalarAgg, DeltaExec, DistinctExec, ExecutorMeta, ExistsPartialAgg, FilterExec,
  HashJoinExec, JoinKind,
  LateralJoinCfg, LateralJoinExec, LimitExec, MAX_MERGE_FANIN, OuterKeyExpr,
  PREFIX_EXISTS_KEY_LIMIT, PhysExec,
  PkKeySource, PkLookupJoinCfg, PkLookupJoinExec, ProjectExec, RecursiveCteExec, SetOpExec,
  SingleRowExec, SortKeySpec, SortedExec, SubqueryExec, SubqueryPlan, ValuesExec, cmp_row,
  default_null_order, unnest_item_li,
};
pub use runtime_filter::{
  BLOB_BF8, MAX_BLOOM_KEY_CNT, RuntimeFilter, canonical_encode, canonical_hash, probe_blob,
  probe_range_blob, range_blob,
};
#[doc(hidden)]
pub use operator::{
  FlatHashTable, RecursiveRun, RemoteJoinConfig, recursive_row_work_mem_byte_for_test,
  setop_row_li_byte, setop_writer_budget,
};
#[doc(hidden)]
pub use runtime_filter::{FilterBuildCfg, NumericHash, filter_build_peak_byte};
pub use scan::{
  ChunkRowsExec, IndexLookUpExec, IndexMergeExec, NestedExec, PointGetExec, RowChunkSource,
  SampleMethod, ScanExec, SysScanExec, SysScanHandle, SysScanRegistry, TableRangeLi,
  TableSampleExec, TableSampleExecutor, TableScanExec, TiKvDagExec, copr_chunk_slice,
  datum_to_i64,
  encode_pk_col_bytes, encode_pk_handle_for_col_li, encode_pk_handle_ordered, encode_pk_handle_row,
  pk_col_li, pk_handle_of_value, project_row,
};
pub use sequence::{SequenceExec, SequenceMeta, SequenceState};
pub use spill::{
  HioSpillDevice, RunFilterKind, RunProbe, SpillBackend, SpillDevice, SpillManager, SpillRun,
  SpillRunReader, context_spill, decode_chunk, encode_chunk_range,
};
pub use table_func::{
  TableFuncExec, TableFuncSpec, datum_element_li, datum_element_li_tick, datum_i64, ext_srf_out_ty,
  generate_series, generate_series_tick, generate_subscripts, generate_subscripts_tick,
  json_each_col_li, json_each_col_li_tick, json_record_col_li, json_record_col_li_tick,
  jsonb_array_element_li, jsonb_array_element_li_tick, jsonb_each_col_li, jsonb_each_col_li_tick,
  jsonb_object_key_li, jsonb_object_key_li_tick, table_func_out_ty,
};
pub use window::{
  FrameBound, FrameSpec, WindowExec, WindowFuncSpec, WindowSpec, default_frame, validate_frame,
};

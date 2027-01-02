//! Unified query execution and `EXPLAIN` bridge over `anydb_exec`.
//!
//! Every `SELECT` statement, subquery, `LATERAL`, `GROUPING SETS`, `WINDOW`,
//! recursive CTE, `TableFunc`, `ViewScan`, `SysViewScan`, and `EXPLAIN [ANALYZE | SCAN]`
//! plan compiles through [`Compiler`] into a vectorized [`PhysExec<B>`] pipeline.

use core::{cell::RefCell, fmt, future::Future, ops::Range, pin::Pin};
use std::{rc::Rc, time::Instant};

/// Enclosing-row stack forwarded to a leaf builder.
pub(super) type LeafOuter<'a> = Option<&'a OuterRowCell>;

use anydb_base::{
  ColId, Error, IndexId, KeyBound, KeyRange, LockStrength as AstLockStrength,
  LockStrength as StoreLockStrength, LockWait as AstLockWait, LockWait, OidMap, OrgId, OwnedDatum,
  PgDiag, RoleId, SqlDiag, TableId, TierPolicy, TimeoutBudget, now_us,
};
use anydb_catalog::{ConstraintKind, IndexMeta, TableMeta};
use anydb_exec::{
  AnalyzeExec, ChunkRowsExec, Compiler, CteStateMap, DEFAULT_CHUNK_ROW_CNT, DataChunk, DataRow,
  Error as ExecError, EvalEnv, ExecContext, FilterExec, IndexLookUpExec, LeafBuilder, OuterRowCell,
  PhysExec, PointGetExec, Predicate, ScalarExpr, ScanExec, ScanStat, SlotValue, SysEvalHost,
  SysScanExec, TableFuncExec, TableFuncSpec, TableRangeLi, TableScanExec, ValuesExec,
  dialect_policy, eval_expr_env, ext_srf_out_ty, table_func_out_ty,
};
use anydb_expr::{BinaryOp, EvalEffect, ExprId, ExprIr, ExprNode, FuncId};
use anydb_fts::store::{GinStore, KvGinStore};
use anydb_gen::{
  ExplainName, ExplainOption, ExplainStat, NodeStat, RelationName, ScanExplain, explain,
};
use anydb_index::{Handle, IndexKeyBuf, index_prefix};
use anydb_pg_binder::bind_sql;
use anydb_pg_err::{
  PgErr, SQLSTATE_INSUFFICIENT_PRIVILEGE, SQLSTATE_INTERNAL_ERROR,
  SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_UNDEFINED_TABLE,
};
use anydb_pg_plpgsql::{FunctionKind, RetKind, Volatility};
use anydb_pg_proto::{PgResult, pg_error};
use anydb_pg_sysview::{
  AvailableExtensionMeta, ExtensionMeta, RELATION_LI, RoutineMeta,
  SessionAuth as AnyDbSysviewSessionIdentity, SnapshotSource, SysContext, UsageCounter,
  UsageSnapshot, is_billing_view, relation_by_oid, schema_pg_oid,
};
use anydb_plan::{
  Assignment, BindContext, Error as PlanError, PlanId, PlanIr, PlanNode, PlanRef, RoleContext,
  Slot, StmtKind, SysViewScanNode, SystemColumn, TableFunc,
  opt::{
    AnalyzePlan, IndexPredicate, IndexProbe, OptimizerPipeline, elide_conjunct,
    prune_columns_narrow_filters,
  },
};
use anydb_plugin_core::{PluginFuncDef, PluginRegistry};
use anydb_spi_plugin::{PluginScope, PluginVolatility};
use anydb_spi_tenant::{CAP_TENANT_ADMIN, CapMask, SessionIdentity};
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{PgDialect, SqlDialect};
use anydb_sql_ir::{JoinKind as AstJoinKind, SortDir};
use anydb_store::{SqlTxn, TableStore};
use fts_kernel::{
  TsConfig, TsQuery, phraseto_tsquery, plainto_tsquery, to_tsquery, websearch_to_tsquery,
};
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};
use ordkey::prefix_end;

use super::{pinned, resolve_exact_type_and_elem, util, util::pg_config_name};
use crate::{
  engine::{
    EmbedCatalog, EngineCtx, ViewEntry,
    util::{alloc_noncolliding_oid, nonzero_u32},
  },
  pl_host::SpiCache,
  tier2::{
    AfterTriggerState, GinPending, GinSearchReq, SharedTransitionSource, SqlRoutine, Tier2State,
    type_pg_oid,
  },
};

type OptSpiCache<B, P> = Option<Rc<RefCell<SpiCache<B, P>>>>;

mod analyze;
mod compute_offload;
mod ctx;
mod ctx_key;
mod diag;
mod dml_correlated;
mod engine_hooks;
mod exec_provider;
mod exec_util;
mod explain;
mod fast_select;
mod fast_update;
mod gin;
mod host;
mod host_snap;
mod index_scan;
mod leaf;
mod leaf_sub;
mod pk;
mod pk_bound;
mod plugin_host;
mod pred;
mod prelude;
mod priv_check;
mod range;
mod row;
mod scalar_cache;
mod sql_srf;
mod stats;
mod stream;
mod sys_host;

pub use self::leaf::static_cron_run_bounds;
pub(in crate::sql) use self::stats::restore_vector_to_array_casts;
pub(crate) use self::{
  analyze::{AnalyzeTarget, execute_analyze},
  compute_offload::{COMPUTE_OFFLOAD_SLOT_CNT, ComputeSlots},
  ctx::{
    BridgeCtx, FlatStreamOut, GucUpdateLi, PgHost, PgQueryHost, TransitionTableMap,
    exec_query_tracker, execute_query_plan, execute_query_plan_rc, execute_query_plan_with_cte,
    execute_select_into_flat_or_rows, prepare_exec_host,
  },
  diag::{
    catalog_diag, engine_diag, exec_diag, internal, is_schema_fence_err, kv_diag, store_diag,
  },
  dml_correlated::{build_dml_correlated, compile_dml_input},
  exec_provider::{
    EngineHooks, PgExecProvider, PgHostProvider, PgQueryProvider, UnavailableAdvisory,
    UnavailableRefill,
  },
  explain::execute_explain,
  fast_select::{
    AutocommitSelectCtx, FastFlatOut, PointSelectFastPlan, execute_point_select_autocommit,
    execute_point_select_fast,
  },
  fast_update::{FastCommit, PointUpdateFastPlan, execute_point_update_fast},
  host::{PartSysHostReq, build_sys_host_for_part, plan_needs_sys_host, plan_uses_ext},
  pk::{extract_dml_pk_range_li, extract_pk_point_handle_li, select_dml_secondary_index},
  priv_check::{
    ObjPrivReq, check_billing_privilege, check_fk_ref_priv, check_obj_priv, check_one_table_priv,
    check_plan_table_priv, check_plan_table_priv_with_transition, check_schema_usage_priv,
  },
  row::{
    assignment_li, build_usage_snapshot, col_ref_li, encode_pk_handle, expr_ref_li, handle_col,
    pk_col_li, row_handle_for_insert, target_pk_col_li,
  },
  stream::{PortalStream, StreamInit, prepare_query_stream_rc, pull_portal_fut},
  sys_host::{SpiSysHostReq, build_spi_sys_host},
};

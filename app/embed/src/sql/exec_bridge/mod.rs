//! Unified query execution and `EXPLAIN` bridge over `TiKvPushdownSplitter` + `anydb_exec`.
//!
//! Every `SELECT` statement, subquery, `LATERAL`, `GROUPING SETS`, `WINDOW`,
//! recursive CTE, `TableFunc`, `ViewScan`, `SysViewScan`, and `EXPLAIN [ANALYZE | TIKV]`
//! plan compiles through [`Compiler`] into a vectorized [`PhysExec`] pipeline.

use core::{cell::RefCell, cmp::Ordering, fmt, future::Future, mem::size_of, ops::Range, pin::Pin};
use std::{rc::Rc, time::Instant};

/// Enclosing-row stack forwarded to a leaf builder.
pub(super) type LeafOuter<'a> = Option<&'a OuterRowCell>;

use anydb_base::{
  ColId, DatabaseId, Datum, Error, IndexId, JsonbDoc, JsonbRef, JsonbValRef, KeyBound, KeyRange,
  LockStrength as AstLockStrength, LockStrength as StoreLockStrength, LockWait as AstLockWait,
  LockWait, Oid, OwnedDatum, RoleScope, SqlType, TableId, TenantId, TierPolicy, TimeoutBudget,
  now_us, strinc,
};
use anydb_catalog::{ConstraintKind, IndexKeyAttr, IndexMeta, TableMeta};
use anydb_engine_spi::SessionIdentity;
use anydb_exec::{
  AnalyzeExec, CompiledDag, Compiler, CteStateMap, DagCompileCtx, DataChunk, DataRow,
  Error as ExecError, EvalEnv, ExecContext, FilterExec, IndexLookUpExec, LeafBuilder,
  NoSysViewProvider, OuterRowCell, PhysExec, PluginGucSyncFn, PointGetExec, Predicate, ScalarExpr,
  ScanExec, SlotValue, SpiExecFn, SysEvalHost, SysScanExec, TableRangeLi, TableScanExec,
  TiKvDagExec, ValuesExec, compile_dag_plan, dialect_policy, eval_expr_env, eval_plugin_srf,
};
use anydb_expr::{BinaryOp, EvalEffect, ExprId, ExprIr, ExprNode, FuncId};
use anydb_fts::{GinStore, TiKvGinStore};
use anydb_fts_core::{
  TsConfig, TsQuery, phraseto_tsquery, plainto_tsquery, to_tsquery, websearch_to_tsquery,
};
use anydb_gen::{
  ExplainName, ExplainOption, ExplainStat, NodeStat, RelationName, TiKvDag, explain,
};
use anydb_index::{Handle, IndexKeyBuf, encode_key_col_into, index_prefix};
use anydb_kv::ReadMode;
use anydb_parser::{CreateObject, Node, Stmt, parse as parse_pg};
use anydb_pg_binder::bind_sql;
use anydb_pg_err::{
  OidMap, PgDiag, PgErr, SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_INSUFFICIENT_PRIVILEGE,
  SQLSTATE_INTERNAL_ERROR, SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_UNDEFINED_TABLE,
};
use anydb_pg_proto::{PgResult, pg_error};
use anydb_plan::{
  Assignment, BindContext, Error as PlanError, PlanId, PlanIr, PlanNode, PlanRef, RoleContext,
  ScanRoute, Slot, SysViewScanNode, SystemColumn, TableFunc, TableFuncNode,
  opt::{
    AnalyzePlan, DagRuntimeStat, LocalExec, PushdownPlan, ReadStrategy, ReplicaRead, SplitterCtx,
    StaleRead, TiKvExec, TiKvPushdownSplitter, elide_conjunct, prune_columns, scope_prefix,
  },
};
use anydb_plpgsql::{FunctionKind, RetKind, Volatility};
use anydb_plugin_spi::{
  PluginErr, PluginFuncDef, PluginHost, PluginRegistry, PluginScope, PluginSqlResult, PluginSqlRow,
  PluginVolatility, Result as PluginResult, plugin_err,
};
use anydb_sql_dialect::{PgDialect, SqlDialect};
use anydb_sql_ir::{JoinKind as AstJoinKind, SortDir};
use anydb_store::{SqlTxn, TableStore};
use anydb_sysview::{
  AvailableExtensionMeta, ExtensionMeta, PgSysViewProvider, RELATION_LI, RoutineMeta,
  SessionAuth as AnyDbSysviewSessionIdentity, SnapshotSource, SysContext, UsageCounter,
  UsageSnapshot, is_billing_view, relation_by_oid, schema_pg_oid,
};
use anydb_trigger::RowImage;
use anydb_tuple::{INT_HANDLE_LEN, INT_TAG};
use hio::sync::Mutex;
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use super::{datum_text, pinned, resolve_type_and_elem, util, util::pg_config_name};
use crate::{
  engine::{EmbedCatalog, EngineCtx, ViewEntry, seed_oid},
  pl_host::{PlSessionHost, SqlOutcome},
  sql::dml::{PlHostCfg, build_pl_host, flush_pl_host, run_dml},
  tier2::{GinPending, GinSearchReq, SqlRoutine, Tier2State, pl_sig_key, type_pg_oid},
};

mod analyze;
mod ctx;
mod diag;
mod explain;
mod fast_select;
mod fast_update;
mod gin;
mod host;
mod leaf;
mod leaf_sub;
mod pk;
mod pred;
mod prelude;
mod range;
mod row;
mod srf;
mod stream;

pub(crate) use self::{
  analyze::{AnalyzeTarget, check_one_table_priv, check_plan_table_priv, execute_analyze},
  ctx::{
    BridgeCtx, PgHost, execute_query_plan, execute_query_plan_outer, execute_query_plan_rc,
    flush_exec_host, prepare_exec_host,
  },
  diag::{engine_diag, exec_diag, internal, is_schema_fence_err, store_diag},
  explain::execute_explain,
  fast_select::{PointSelectFastPlan, execute_point_select_autocommit, execute_point_select_fast},
  fast_update::{FastFence, PointUpdateFastPlan, execute_point_update_fast},
  host::build_sys_host_for_part,
  pk::{extract_dml_pk_range_li, extract_pk_point_handle_li, select_dml_secondary_index},
  row::{
    assignment_li, build_usage_snapshot, col_ref_li, encode_pk_handle, expr_ref_li, from_row_image,
    handle_col, handle_of, pk_col_li, row_handle_for_insert, to_row_image,
  },
  srf::{
    datum_element_li, generate_series, jsonb_array_element_li, jsonb_each_col_li,
    jsonb_object_key_li,
  },
  stream::{PortalStream, StreamInit, prepare_query_stream_rc, pull_portal_fut},
};

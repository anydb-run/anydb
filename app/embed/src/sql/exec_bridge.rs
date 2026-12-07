//! Unified query execution and `EXPLAIN` bridge over `TiKvPushdownSplitter` + `anydb_exec`.
//!
//! Every `SELECT` statement, subquery, `LATERAL`, `GROUPING SETS`, `WINDOW`,
//! recursive CTE, `TableFunc`, `ViewScan`, `SysViewScan`, and `EXPLAIN [ANALYZE | TIKV]`
//! plan compiles through [`Compiler`] into a vectorized [`PhysExec`] pipeline.

use core::{cell::RefCell, cmp::Ordering, fmt, future::Future, mem::size_of, ops::Range, pin::Pin};
use std::{rc::Rc, time::Instant};

use anydb_base::{
  ColId, DatabaseId, Datum, Error, JsonbDoc, JsonbRef, JsonbValRef, KeyBound, KeyRange,
  LockStrength as AstLockStrength, LockStrength as StoreLockStrength, LockWait as AstLockWait,
  LockWait, Oid, OwnedDatum, RoleScope, SqlType, TableId, TenantId, TimeoutBudget, strinc,
};
use anydb_catalog::{ConstraintKind, IndexKeyAttr, IndexMeta, TableMeta};
use anydb_engine_spi::SessionIdentity;
use anydb_exec::{
  AnalyzeExec, CompiledDag, Compiler, CteStateMap, DagCompileCtx, DataChunk, DataRow,
  Error as ExecError, EvalEnv, ExecContext, FilterExec, IndexLookUpExec, LeafBuilder, PhysExec,
  PluginGucSyncFn, PointGetExec, Predicate, ScalarExpr, ScanExec, SlotValue, SpiExecFn,
  SysEvalHost, SysScanExec, TableRangeLi, TableScanExec, TiKvDagExec, ValuesExec, compile_dag_plan,
  dialect_policy, eval_expr, eval_expr_env, eval_plugin_srf,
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
  Assignment, BindContext, PlanId, PlanIr, PlanNode, PlanRef, RoleContext, ScanRoute, Slot,
  SysViewScanNode, SystemColumn, TableFunc, TableFuncNode,
  opt::{
    AnalyzePlan, DagRuntimeStat, LocalExec, PushdownPlan, ReadStrategy, ReplicaRead, SplitterCtx,
    StaleRead, TiKvExec, TiKvPushdownSplitter, elide_conjunct, prune_columns, scope_prefix,
  },
};
use anydb_plpgsql::{FunctionKind, PlSqlHost, RetKind, SqlOutcome, Volatility};
use anydb_plugin_spi::{
  PluginFuncDef, PluginRegistry, PluginScope, PluginSqlResult, PluginSqlRow, PluginVolatility,
  plugin_err,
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

use super::{pinned, util, util::pg_config_name};
use crate::{
  engine::{EmbedCatalog, EngineCtx, ViewEntry, seed_oid},
  pl_host::PlSessionHost,
  sql::dml::{PlHostOpts, build_pl_host, flush_pl_host},
  tier2::{GinPending, GinSearchReq, SqlRoutine, Tier2State, pl_sig_key, type_pg_oid},
};

/// System-view host used by the embedded PostgreSQL engine.
pub(crate) type PgHost = SysEvalHost<PgSysViewProvider>;

/// One half-open storage key span.
type KeySpan = (Vec<u8>, Vec<u8>);

/// Storage key spans of one pushed scan.
type KeySpanLi = Vec<KeySpan>;

/// Session GUC assignments staged by plugin calls during one statement.
pub(crate) type GucUpdateLi = Rc<RefCell<Vec<(String, String)>>>;

/// Shared execution inputs passed from the session into query compilation.
pub(crate) struct BridgeCtx<'a> {
  pub engine: &'a EngineCtx,
  pub auth: &'a SessionIdentity,
  pub bypass_rls: bool,
  pub txn: Rc<Mutex<SqlTxn>>,
  pub overlay_empty: bool,
  pub txn_start_ts: u64,
  /// GIN mutations staged by the current transaction.
  pub gin_pending: Rc<RefCell<GinPending>>,
  /// Whether the GIN index is consistent with this statement's snapshot.
  pub gin_pushdown_ok: bool,
  pub catalog: Option<&'a EmbedCatalog>,
  pub guc: &'a HashMap<String, String>,
  /// Session GUC writes staged by plugins during this statement.
  pub guc_update_li: GucUpdateLi,
  pub budget: TimeoutBudget,
  pub abort: &'a hio_sync::AbortToken,
  pub backend_pid: i32,
  pub usage_snapshot: UsageSnapshot,
  /// Session collector for deferred `pg_notify` and `pg_sleep` effects.
  pub effect: Rc<RefCell<EvalEffect>>,
}

impl BridgeCtx<'_> {
  pub fn table_meta(&self, table_id: TableId) -> PgResult<TableMeta> {
    table_meta_for(self.engine, self.auth, table_id)
  }

  pub fn sys_context(&self, now_ts: i64) -> SysContext {
    let sys_auth = AnyDbSysviewSessionIdentity::database_scoped(
      self.auth.tenant_id,
      self.auth.db_id,
      self.auth.role_id,
      self.auth.db_name.as_str(),
      self.auth.tenant_name.as_str(),
      self.auth.role_name.as_str(),
    )
    .with_scope(self.auth.scope)
    .with_superuser(self.auth.is_superuser);
    let mut base = SysContext::new(sys_auth, now_ts, self.backend_pid);
    for (key, value) in self.guc {
      if let Some(entry) = base
        .setting_li
        .iter_mut()
        .find(|(existing, _)| existing.eq_ignore_ascii_case(key))
      {
        entry.1 = value.clone();
      } else {
        base.setting_li.push((key.clone(), value.clone()));
      }
    }
    base
      .with_usage(self.usage_snapshot.clone())
      .with_advisory_remote(self.engine.advisory_remote(
        self.auth.tenant_id,
        self.auth.db_id,
        advisory_session_of(self.backend_pid),
        self.budget,
      ))
      .with_sequence(Rc::clone(&self.engine.sequence))
      .with_sequence_refill(self.engine.sequence_refill_hook(self.budget))
  }
}

/// Compiles and pulls one query plan through `TiKvPushdownSplitter` + `anydb_exec`.
pub(crate) async fn execute_query_plan(
  ctx: &BridgeCtx<'_>,
  plan: &PlanIr,
  param_li: Vec<OwnedDatum>,
  root_override: Option<PlanId>,
  dag_stat: Option<Rc<RefCell<DagRuntimeStat>>>,
) -> PgResult<Vec<DataRow>> {
  let effective_plan = match root_override {
    Some(root) => {
      // A subplan pulled out of a statement must not re-run the statement's
      // data-modifying CTEs; they already ran before the root query.
      let mut sub_plan = plan.clone().with_root(root);
      sub_plan.dml_cte_li.clear();
      Rc::new(sub_plan)
    }
    None => Rc::new(plan.clone()),
  };
  execute_query_plan_rc(ctx, effective_plan, param_li, dag_stat).await
}

/// Builds an optional PL/SQL host and system-view host when `plan` uses extensions,
/// `LANGUAGE sql` UDFs, or system views/functions.
pub(crate) async fn prepare_exec_host(
  ctx: &BridgeCtx<'_>,
  plan: &PlanRef<'_>,
) -> PgResult<(Option<Rc<RefCell<PlSessionHost>>>, Option<Rc<PgHost>>)> {
  let uses_ext = plan_uses_ext(plan);
  let pl_host_cell = if uses_ext {
    let mut guard = ctx.txn.lock().await;
    let host = build_pl_host(
      ctx.engine,
      ctx.auth,
      ctx.bypass_rls,
      &mut guard,
      PlHostOpts {
        full_snapshot: true,
        budget: ctx.budget,
      },
      ctx.guc,
    )
    .await?;
    Some(Rc::new(RefCell::new(host)))
  } else {
    None
  };
  let spi_cb = pl_host_cell.as_ref().map(|cell| {
    let pl_ref = Rc::clone(cell);
    let cb: SpiExecFn = Rc::new(move |sql, _read_only, max_rows| {
      let outcome = {
        let mut host = pl_ref.borrow_mut();
        host
          .execute_sql(sql, &[])
          .map_err(|err| plugin_err(SQLSTATE_INTERNAL_ERROR, err.to_string()))?
      };
      Ok(sql_outcome_to_plugin(outcome, max_rows))
    });
    cb
  });
  let sys_host = build_sys_host_if_needed_with_pl(ctx, plan, spi_cb, pl_host_cell.clone());
  Ok((pl_host_cell, sys_host))
}

/// Flushes dirty PL/SQL host tables back into the active transaction.
pub(crate) async fn flush_exec_host(
  ctx: &BridgeCtx<'_>,
  pl_host_cell: Option<Rc<RefCell<PlSessionHost>>>,
) -> PgResult<()> {
  let Some(cell) = pl_host_cell else {
    return Ok(());
  };
  // A surviving clone means a caller still holds the host, so its staged
  // writes would be silently lost. Fail loudly instead of returning Ok.
  let inner = Rc::try_unwrap(cell)
    .map_err(|_| internal("PL execution host is still borrowed during flush"))?;
  let mut host = inner.into_inner();
  let mut guard = ctx.txn.lock().await;
  flush_pl_host(
    ctx.engine,
    &mut host,
    &mut guard,
    &ctx.gin_pending,
    ctx.budget,
  )
  .await?;
  Ok(())
}

/// One executor pull result.
type ChunkOutcome = Result<Option<DataChunk>, ExecError>;

/// Boxes one executor pull so the embedding session keeps a small debug stack frame.
///
/// `PhysExec::next_chunk` materialises a future of roughly 126 KiB because it
/// dispatches over every operator; constructing it inside the caller's async
/// state machine would reserve that much stack per poll. The helper creates and
/// boxes the future on its own frame, so callers only hold an 8-byte pointer.
#[inline(never)]
fn next_chunk_fut<'a>(
  exec: &'a mut PhysExec,
  ctx: &'a mut ExecContext<PgDialect, PgSysViewProvider>,
) -> Pin<Box<impl Future<Output = ChunkOutcome> + 'a>> {
  Box::pin(exec.next_chunk(ctx))
}

/// Compiles and pulls a shared query plan without cloning [`PlanIr`].
pub(crate) async fn execute_query_plan_rc(
  ctx: &BridgeCtx<'_>,
  plan_rc: Rc<PlanIr>,
  param_li: Vec<OwnedDatum>,
  dag_stat: Option<Rc<RefCell<DagRuntimeStat>>>,
) -> PgResult<Vec<DataRow>> {
  Box::pin(async move {
    let (pl_host_cell, sys_host) = {
      let plan_ref = PlanIr::as_ref(&plan_rc);
      pinned(|| prepare_exec_host(ctx, &plan_ref)).await?
    };
    // Data-modifying CTEs must run once, before the statement that reads
    // their `RETURNING` rows.
    let mut cte_state: CteStateMap = HashMap::default();
    for (cte_plan, _) in plan_rc.dml_cte_li.clone() {
      let out = Box::pin(super::dml::run_dml(
        ctx, &plan_rc, cte_plan, &param_li, false, "",
      ))
      .await?;
      cte_state.insert(cte_plan, Rc::new(RefCell::new(Some(out.row_li))));
    }
    let gin = {
      let plan_ref = PlanIr::as_ref(&plan_rc);
      if plan_has_tsvector_match(&plan_ref) {
        Box::pin(build_gin_pushdown(ctx, &plan_ref, &param_li)).await
      } else {
        GinPushdown::default()
      }
    };
    let compile_cfg = PlanCompileCfg {
      sys_host: sys_host.clone(),
      cte_state,
      gin,
      dag_stat: dag_stat.clone(),
    };
    let mut exec = compile_plan_rc_with_spi(ctx, plan_rc, &param_li, compile_cfg)?;
    let mut exec_ctx = ExecContext::<PgDialect, PgSysViewProvider>::new_in(ctx.budget)
      .with_abort(ctx.abort.clone())
      .with_effect(Rc::clone(&ctx.effect));
    if let Some(host) = sys_host {
      exec_ctx = exec_ctx.with_sys_host(host);
    }
    if let Some(stat) = dag_stat {
      exec_ctx = exec_ctx.with_dag_stat(stat);
    }
    let mut row_li = Vec::new();
    while let Some(chunk) = next_chunk_fut(&mut exec, &mut exec_ctx)
      .await
      .map_err(exec_diag)?
    {
      row_li.extend(chunk.into_row_li());
    }
    drop(exec);
    // `ExecContext` owns a clone of the system host, which in turn keeps a
    // clone of the PL host cell. Drop it before flushing so the caller holds
    // the last strong reference and `Rc::try_unwrap` can move the write set.
    drop(exec_ctx);
    pinned(|| flush_exec_host(ctx, pl_host_cell)).await?;
    Ok(row_li)
  })
  .await
}

fn sql_outcome_to_plugin(outcome: SqlOutcome, max_rows: u64) -> PluginSqlResult {
  let limit = if max_rows == 0 {
    outcome.row_li.len()
  } else {
    usize::try_from(max_rows).unwrap_or(usize::MAX)
  };
  let col_name_li = outcome
    .column_li
    .iter()
    .map(|col| col.name.clone())
    .collect();
  let col_ty_li = outcome
    .column_li
    .iter()
    .map(|col| OidMap::from_oid(Oid::new(col.type_oid)).unwrap_or(SqlType::Unknown))
    .collect();
  let total = u64::try_from(outcome.row_li.len()).unwrap_or(u64::MAX);
  let row_li = outcome
    .row_li
    .into_iter()
    .take(limit)
    .map(|value_li| PluginSqlRow { value_li })
    .collect();
  let affected_row_cnt = outcome
    .tag
    .split_whitespace()
    .last()
    .and_then(|word| word.parse::<u64>().ok())
    .unwrap_or(total);
  PluginSqlResult {
    col_name_li,
    col_ty_li,
    row_li,
    affected_row_cnt,
  }
}

type ExplainOptionItem = (Box<str>, Box<str>);

/// Renders `EXPLAIN` / `EXPLAIN (TIKV)` / `EXPLAIN ANALYZE` using real splitter metadata.
pub(crate) async fn execute_explain(
  ctx: &BridgeCtx<'_>,
  plan: &PlanIr,
  option_li: &[ExplainOptionItem],
  inner_root: PlanId,
  param_li: Vec<OwnedDatum>,
) -> PgResult<String> {
  Box::pin(async move {
    let mapped: Vec<(String, String)> = option_li
      .iter()
      .map(|(name, value)| (name.to_string(), value.to_string()))
      .collect();
    let option = ExplainOption::from_option_li(mapped)
      .map_err(|err| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, err.to_string()))?;

    check_billing_privilege(plan, ctx.auth)?;
    let mut inner_plan = plan.clone().with_root(inner_root);
    let _ = prune_columns(&mut inner_plan);
    let inner_ref = PlanIr::as_ref(&inner_plan);
    let split_ctx = build_splitter_ctx(ctx, &inner_ref);
    let pushdown = TiKvPushdownSplitter::<PgDialect>::new(inner_ref, split_ctx)
      .split(inner_root)
      .map_err(plan_diag_err)?;
    let dag_stat =
      (option.analyze && option.tikv).then(|| Rc::new(RefCell::new(DagRuntimeStat::default())));

    let stat_src = if option.analyze {
      let started = Instant::now();
      let row_li = execute_query_plan(ctx, &inner_plan, param_li, None, dag_stat.clone()).await?;
      let elapsed_ms = started.elapsed().as_secs_f64() * 1000.0;
      AnalyzeStatSrc {
        stat: Some(NodeStat {
          startup_ms: 0.0,
          total_ms: elapsed_ms,
          row_cnt: u64::try_from(row_li.len()).unwrap_or(u64::MAX),
          loop_cnt: 1,
          ..NodeStat::default()
        }),
        root: inner_root,
      }
    } else {
      AnalyzeStatSrc {
        stat: None,
        root: inner_root,
      }
    };

    let stat_guard = dag_stat.as_ref().map(|stat| stat.borrow());
    let tikv_dag = TiKvDag::from_pushdown(&pushdown, stat_guard.as_deref());
    let name_src = build_explain_name_src(ctx.engine, ctx.auth);
    let plan_ref = PlanIr::as_ref(plan);
    explain::<PgDialect>(
      &plan_ref,
      &option,
      &name_src,
      &stat_src,
      option.tikv.then_some(&tikv_dag),
    )
    .map_err(|err| pg_error(SQLSTATE_FEATURE_NOT_SUPPORTED, err.to_string()))
  })
  .await
}

/// Rows sampled per range by one embedded `ANALYZE`.
const ANALYZE_SAMPLE_ROW_CNT: u64 = 10_000;

/// One relation selected by `ANALYZE`, with its resolved column list.
pub(crate) struct AnalyzeTarget {
  /// Relation descriptor.
  pub meta: TableMeta,
  /// Analyzed columns in table order.
  pub column_id_li: Vec<ColId>,
}

/// Collects statistics for every `ANALYZE` target and publishes them to
/// `SYS_STATS`.
///
/// A real cluster answers through the native `REQ_TYPE_ANALYZE` coprocessor
/// path; the mock backend and any cluster without an encoded plan fall back to
/// the same local sampling over the open transaction.
pub(crate) async fn execute_analyze(
  engine: &EngineCtx,
  txn: Rc<Mutex<SqlTxn>>,
  target_li: &[AnalyzeTarget],
  budget: TimeoutBudget,
  abort: &hio_sync::AbortToken,
) -> PgResult<()> {
  let backend = engine.kv_backend();
  for target in target_li {
    let handle = handle_col(&target.meta);
    let store = TableStore::new(target.meta.clone(), handle).map_err(store_diag)?;
    let out_field_li = target
      .column_id_li
      .iter()
      .map(|col_id| {
        target
          .meta
          .column(*col_id)
          .map_or(SqlType::Unknown, |col| col.pg_type)
      })
      .collect();
    let plan = AnalyzePlan::column(
      target.meta.phys_table_id,
      target.column_id_li.clone(),
      handle,
      ANALYZE_SAMPLE_ROW_CNT,
      out_field_li,
    );
    let mut exec = PhysExec::Analyze(Box::new(
      AnalyzeExec::new(store, Rc::clone(&txn), plan).with_backend(backend.clone()),
    ));
    let mut exec_ctx =
      ExecContext::<PgDialect, PgSysViewProvider>::new_in(budget).with_abort(abort.clone());
    while exec
      .next_chunk(&mut exec_ctx)
      .await
      .map_err(exec_diag)?
      .is_some()
    {}
  }
  Ok(())
}

/// Enforces AST/plan-based executor privilege guard for billing views.
fn check_billing_privilege(plan: &PlanIr, auth: &SessionIdentity) -> PgResult<()> {
  if auth.is_superuser || !matches!(auth.scope, RoleScope::DatabaseScoped) {
    return Ok(());
  }
  for node in PlanIr::as_ref(plan).node_li {
    if let PlanNode::SysViewScan(scan) = node
      && is_billing_view(scan.view_id)
    {
      return Err(pg_error(
        SQLSTATE_INSUFFICIENT_PRIVILEGE,
        "billing views require the billing reader privilege",
      ));
    }
  }
  Ok(())
}

/// Compiles `plan_rc` into a [`PhysExec`] tree backed by live `EngineCtx` leaves.
/// Session state and optimizer products passed to one plan compilation.
struct PlanCompileCfg {
  /// Optional PL/SQL and system-view host.
  sys_host: Option<Rc<PgHost>>,
  /// Rows already materialized by data-modifying CTEs.
  cte_state: CteStateMap,
  /// GIN candidates and the conjuncts they fully cover.
  gin: GinPushdown,
  /// Shared DAG runtime counter sink, when the caller collects it.
  dag_stat: Option<Rc<RefCell<DagRuntimeStat>>>,
}

fn compile_plan_rc_with_spi(
  ctx: &BridgeCtx<'_>,
  plan_rc: Rc<PlanIr>,
  param_li: &[OwnedDatum],
  cfg: PlanCompileCfg,
) -> PgResult<PhysExec> {
  let PlanCompileCfg {
    sys_host,
    cte_state,
    gin,
    dag_stat,
  } = cfg;
  check_billing_privilege(&plan_rc, ctx.auth)?;
  // A covering GIN index answers its expression predicate exactly, so drop
  // that conjunct from the residual filter before compilation.
  let plan_rc = if gin.cover_li.is_empty() {
    plan_rc
  } else {
    let mut rewritten = (*plan_rc).clone();
    for (node_id, covered) in &gin.cover_li {
      elide_conjunct(&mut rewritten, *node_id, &[*covered]).map_err(plan_diag_err)?;
    }
    Rc::new(rewritten)
  };
  let plan_ref = PlanIr::as_ref(&plan_rc);
  let splitter_ctx = build_splitter_ctx(ctx, &plan_ref);
  let pushdown = TiKvPushdownSplitter::<PgDialect>::new(plan_ref, splitter_ctx)
    .split(plan_rc.root())
    .map_err(plan_diag_err)?;
  let scan_dag = build_scan_dag(ctx, &plan_rc, &pushdown)?;

  let leaf = make_leaf_fn(
    ctx,
    LeafPlan {
      plan_rc: &plan_rc,
      pushdown: &pushdown,
      scan_dag,
    },
    param_li,
    sys_host.clone(),
    gin.cand_map,
  );
  let mut compiler = Compiler::<PgDialect, PgSysViewProvider, _>::new_rc(Rc::clone(&plan_rc), leaf)
    .with_param_li(param_li.to_vec())
    .with_cte_state(cte_state);
  if let Some(host) = sys_host {
    compiler = compiler.with_sys_host(host);
  }
  if let Some(stat) = dag_stat {
    compiler = compiler.with_dag_stat(stat);
  }
  compiler.build_root().map_err(exec_diag)
}

/// Compiles the splitter's DAG once when the pushed pipeline is safe to run
/// directly under the local plan.
///
/// The local plan is never rewritten, so only operators that preserve the row
/// set and the scan column shape may run in TiKV. `Selection`, `TopN` and
/// `Limit` only remove or truncate rows, which the local plan reapplies
/// idempotently; an identity projection keeps every scan column in place. A
/// shape-changing `Projection` or a `PartialAgg` ends the pushed prefix: the
/// scan, predicates and any earlier operator still reach TiKV, while the local
/// operator keeps producing the final shape.
fn build_scan_dag(
  ctx: &BridgeCtx<'_>,
  plan_rc: &Rc<PlanIr>,
  pushdown: &PushdownPlan,
) -> PgResult<Option<(PlanId, CompiledDag)>> {
  if !pushdown.has_tikv()
    || !ctx.overlay_empty
    || pushdown.has_join
    || !matches!(pushdown.scan_route, ScanRoute::HotTiKv)
    || (ctx.engine.real_client.is_none() && ctx.engine.copr_client.is_none())
  {
    return Ok(None);
  }
  let Some(scan_id) = pushdown.scan_plan_id else {
    return Ok(None);
  };
  // A local-only scan has no TiKV range to push; the splitter already decided
  // the index or storage source cannot serve the request.
  if pushdown.local_li.contains(&LocalExec::KvScan) {
    return Ok(None);
  }
  let plan = PlanIr::as_ref(plan_rc);
  let Some(PlanNode::Scan(scan)) = plan.node(scan_id) else {
    return Ok(None);
  };
  // A row lock must stay on the coordinator. TiKV also cannot synthesize the
  // implicit `tableoid` / `xmin` columns, so those scans only push when no
  // expression reads a system column; the DAG then leaves them `NULL`.
  if plan.lock_li.iter().any(|spec| spec.plan == scan_id) {
    return Ok(None);
  }
  let scan_col_cnt = scan.col_li.end.saturating_sub(scan.col_li.start) as usize;
  if plan_reads_sys_col(&plan, scan_col_cnt, scan.sys_col_li.len()) {
    return Ok(None);
  }
  let meta = ctx.table_meta(scan.table_id)?;
  if ctx
    .engine
    .tier2
    .is_partitioned(meta.tenant_id, meta.db_id, meta.name.as_str())
  {
    return Ok(None);
  }
  let Some((exec_li, mut logical_cnt)) = dag_prefix_exec_li(&plan, pushdown, scan_col_cnt) else {
    return Ok(None);
  };
  let mut prefix = pushdown.clone();
  prefix.exec_li = exec_li;
  // The deterministic coprocessor does not implement every scalar cast the DAG
  // compiler can emit, so a mock-backed engine keeps predicates local: the
  // scan and its pruned range still reach TiKV, while the local plan reapplies
  // every filter and any operator above it.
  if ctx.engine.real_client.is_none()
    && let Some(pos) = prefix
      .exec_li
      .iter()
      .position(|op| matches!(op, TiKvExec::Selection { .. }))
  {
    prefix.exec_li.truncate(pos);
    logical_cnt = scan_col_cnt;
  }
  prefix.output_offset_li = (0..u32::try_from(logical_cnt).unwrap_or(u32::MAX)).collect();
  // A descending table scan has no TiKV DAG shape; an ascending scan is
  // equivalent when a local `Sort` or a pushed `TopN` re-establishes the
  // requested order.
  let reordered = plan
    .node_li
    .iter()
    .any(|node| matches!(node, PlanNode::Sort { .. }))
    || prefix
      .exec_li
      .iter()
      .any(|op| matches!(op, TiKvExec::TopN { .. }));
  if let Some(TiKvExec::TableScan { desc, .. }) = prefix.exec_li.first_mut()
    && *desc
  {
    if !reordered {
      return Ok(None);
    }
    *desc = false;
  }
  let Ok(compiled) =
    compile_dag_plan::<PgDialect>(plan_rc.as_ref(), &prefix, DagCompileCtx::new(&meta))
  else {
    return Ok(None);
  };
  Ok(Some((scan_id, compiled)))
}

/// Builds the longest pushed prefix whose output shape matches the local scan.
///
/// Returns the operators and the logical output width of the prefix.
fn dag_prefix_exec_li(
  plan: &PlanRef<'_>,
  pushdown: &PushdownPlan,
  scan_col_cnt: usize,
) -> Option<(Vec<TiKvExec>, usize)> {
  let mut out = Vec::with_capacity(pushdown.exec_li.len());
  let mut logical_cnt = scan_col_cnt;
  for op in &pushdown.exec_li {
    match op {
      TiKvExec::TableScan { .. } | TiKvExec::IndexScan { .. } | TiKvExec::IndexLookUp { .. }
        if out.is_empty() =>
      {
        out.push(op.clone());
      }
      TiKvExec::Selection { .. } if !out.is_empty() => out.push(op.clone()),
      TiKvExec::Projection { expr_li } if !out.is_empty() => {
        if !is_identity_projection(plan, expr_li, scan_col_cnt) {
          break;
        }
        logical_cnt = expr_li.len();
        out.push(op.clone());
      }
      // A partial aggregate changes the row shape, so the local `FinalAgg`
      // must see the raw scan rows instead of the grouped output.
      TiKvExec::PartialAgg { .. } => break,
      TiKvExec::TopN { .. } | TiKvExec::Limit { .. } if !out.is_empty() => out.push(op.clone()),
      _ => break,
    }
  }
  (!out.is_empty()).then_some((out, logical_cnt))
}

/// Whether any plan expression reads an implicit system column of the scan.
///
/// System columns are appended after the user columns, so a single-scan plan
/// cannot address that slot range for any other relation.
fn plan_reads_sys_col(plan: &PlanRef<'_>, user_col_cnt: usize, sys_col_cnt: usize) -> bool {
  if sys_col_cnt == 0 {
    return false;
  }
  let start = u32::try_from(user_col_cnt).unwrap_or(u32::MAX);
  let end = start.saturating_add(u32::try_from(sys_col_cnt).unwrap_or(u32::MAX));
  plan
    .expr
    .node_li()
    .iter()
    .any(|node| matches!(node, ExprNode::Column(slot) if *slot >= start && *slot < end))
}

/// Whether `expr_li` re-projects every scan column in its scan slot order.
fn is_identity_projection(plan: &PlanRef<'_>, expr_li: &[ExprId], scan_col_cnt: usize) -> bool {
  expr_li.len() == scan_col_cnt
    && expr_li.iter().enumerate().all(|(slot, expr)| {
      matches!(
        plan.expr.node(*expr),
        Some(ExprNode::Column(column)) if usize::try_from(*column).ok() == Some(slot)
      )
    })
}

/// Converts splitter range bounds into base-table storage key spans.
///
/// Splitter ranges are memcomparable key-column bounds, while a row key uses
/// the storage handle form. An integer handle drops its index tag; a Mode A
/// range drops the leading scope datum; every other handle is already a
/// memcomparable prefix. Bounds that cannot be proven are rejected so the
/// caller keeps the locally derived range.
fn pushdown_row_span_li(
  store: &TableStore,
  meta: &TableMeta,
  range_li: &[KeyRange],
) -> Option<KeySpanLi> {
  if range_li.is_empty() {
    return Some(Vec::new());
  }
  let int_handle = table_has_int_handle(meta);
  let mut out = Vec::with_capacity(range_li.len());
  for range in range_li {
    let begin = match &range.begin {
      KeyBound::Unbounded => None,
      KeyBound::Included(key) | KeyBound::Excluded(key) => {
        Some(range_key_suffix(meta, int_handle, key)?)
      }
    };
    let end = match &range.end {
      KeyBound::Unbounded => None,
      KeyBound::Excluded(key) => Some(range_key_suffix(meta, int_handle, key)?),
      KeyBound::Included(key) => {
        let suffix = range_key_suffix(meta, int_handle, key)?;
        strinc(&suffix)
      }
    };
    let (start, stop) = store.row_span(begin.as_deref(), end.as_deref());
    if stop.is_empty() || start < stop {
      out.push((start, stop));
    }
  }
  Some(out)
}

/// Converts one splitter range into the secondary index storage range.
///
/// The returned bounds are already prefixed with the index key prefix, so
/// [`IndexLookUpExec::with_range`] can intersect them with its own base range.
fn pushdown_index_range(
  meta: &TableMeta,
  index: &IndexMeta,
  range_li: &[KeyRange],
) -> Option<KeySpan> {
  let [range] = range_li else {
    return None;
  };
  if matches!(range.begin, KeyBound::Unbounded) && matches!(range.end, KeyBound::Unbounded) {
    return None;
  }
  let prefix = index_prefix(meta.phys_table_id, index.index_id, meta.scope_id).ok()?;
  let start = match &range.begin {
    KeyBound::Unbounded => Vec::new(),
    KeyBound::Included(key) | KeyBound::Excluded(key) => {
      let mut out = prefix.clone();
      out.extend_from_slice(index_key_suffix(meta, key)?);
      out
    }
  };
  let stop = match &range.end {
    KeyBound::Unbounded => Vec::new(),
    KeyBound::Excluded(key) => {
      let mut out = prefix;
      out.extend_from_slice(index_key_suffix(meta, key)?);
      out
    }
    KeyBound::Included(key) => {
      let suffix = index_key_suffix(meta, key)?;
      strinc(suffix).map(|next| {
        let mut out = prefix;
        out.extend_from_slice(&next);
        out
      })?
    }
  };
  if !start.is_empty() && !stop.is_empty() && start >= stop {
    return None;
  }
  Some((start, stop))
}

/// Whether the table row key stores a bare integer handle.
fn table_has_int_handle(meta: &TableMeta) -> bool {
  if meta.scope_id.is_some() {
    return false;
  }
  let handle_col = handle_col(meta);
  let int_type = meta.column(handle_col).is_some_and(|col| {
    matches!(
      col.pg_type,
      SqlType::Int1
        | SqlType::Int2
        | SqlType::Int4
        | SqlType::Int8
        | SqlType::Uint1
        | SqlType::Uint2
        | SqlType::Uint4
        | SqlType::Uint8
    )
  });
  int_type
    && meta
      .constraint_li
      .iter()
      .find(|constraint| constraint.kind == ConstraintKind::PrimaryKey)
      .is_none_or(|pk| pk.col_li.len() <= 1)
}

/// Converts one memcomparable key bound into a row handle suffix.
fn range_key_suffix(meta: &TableMeta, int_handle: bool, key: &[u8]) -> Option<Vec<u8>> {
  let suffix = match meta.scope_id {
    Some(scope) => key.strip_prefix(scope_prefix(scope).as_slice())?,
    None => key,
  };
  if !int_handle {
    return Some(suffix.to_vec());
  }
  if let Some(rest) = suffix.strip_prefix(&[INT_TAG])
    && rest.len() == INT_HANDLE_LEN
  {
    return Some(rest.to_vec());
  }
  (suffix.len() == INT_HANDLE_LEN).then(|| suffix.to_vec())
}

/// Converts one memcomparable key bound into an index key suffix.
fn index_key_suffix<'a>(meta: &TableMeta, key: &'a [u8]) -> Option<&'a [u8]> {
  match meta.scope_id {
    Some(scope) => key.strip_prefix(scope_prefix(scope).as_slice()),
    None => Some(key),
  }
}

/// GIN candidate handles and covered conjuncts collected for one plan.
#[derive(Default)]
struct GinPushdown {
  /// Candidate handles per scan node.
  cand_map: HashMap<PlanId, Vec<Handle>>,
  /// `(filter owner, covered conjunct)` pairs that the index answers exactly.
  cover_li: Vec<(PlanId, ExprId)>,
}

/// Whether a plan contains a `tsvector @@ tsquery` predicate worth inspecting.
fn plan_has_tsvector_match(plan: &PlanRef<'_>) -> bool {
  plan.expr.node_li().iter().any(|node| {
    matches!(
      node,
      ExprNode::FuncCall {
        id: FuncId::TsvectorMatch,
        ..
      }
    )
  })
}

/// Collects exact GIN index answers plus the predicates they fully cover.
async fn build_gin_pushdown(
  ctx: &BridgeCtx<'_>,
  plan: &PlanRef<'_>,
  param_li: &[OwnedDatum],
) -> GinPushdown {
  // GIN entries become visible only after commit, so an uncommitted overlay, a
  // multi-statement transaction or a snapshot older than the newest commit
  // cannot use the index to elide residual predicates.
  if !ctx.gin_pushdown_ok || !ctx.overlay_empty {
    return GinPushdown::default();
  }
  let mut ref_table_id_li: Vec<TableId> = Vec::new();
  for node in plan.node_li {
    if let PlanNode::Scan(scan) = node
      && !ref_table_id_li.contains(&scan.table_id)
    {
      ref_table_id_li.push(scan.table_id);
    }
  }
  let table_map: HashMap<TableId, TableMeta> = {
    let dir = ctx.engine.dir.borrow();
    dir
      .table_li(ctx.auth.tenant_id, ctx.auth.db_id)
      .filter(|(_, embed)| ref_table_id_li.contains(&embed.meta.table_id))
      .map(|(_, embed)| (embed.meta.table_id, embed.meta.clone()))
      .collect()
  };
  let eval_slot = eval_slot_val(param_li);
  let tier2 = &ctx.engine.tier2;
  // The index is read from the caller's snapshot, so the search binds directly
  // to the open transaction instead of a process-local copy.
  let mut txn = ctx.txn.lock().await;
  let mut store = TiKvGinStore::new(&mut txn);
  let mut cand_map: HashMap<PlanId, Vec<Handle>> = HashMap::default();
  let mut cover_li: Vec<(PlanId, ExprId)> = Vec::new();
  for (idx, node) in plan.node_li.iter().enumerate() {
    let PlanNode::Scan(scan) = node else {
      continue;
    };
    let Some(meta) = table_map.get(&scan.table_id) else {
      continue;
    };
    // A partitioned scan keeps the predicate: its leaf path does not consume
    // GIN candidates.
    if tier2.is_partitioned(meta.tenant_id, meta.db_id, meta.name.as_str()) {
      continue;
    }
    let scan_id = PlanId(u32::try_from(idx).unwrap_or(u32::MAX));
    let pred_li = collect_scan_pred_owner_li(plan, scan_id, scan.filter);
    if pred_li.is_empty() {
      continue;
    }
    let Ok(scan_proj) = extract_col_ref_li(plan, scan.col_li.clone()) else {
      continue;
    };
    let Some(cand) = extract_gin_handle_li(
      &mut store,
      plan,
      scan_id,
      &pred_li,
      meta,
      (&scan_proj, tier2, &eval_slot, ctx.budget),
    )
    .await
    else {
      continue;
    };
    cand_map.insert(scan_id, cand.handle_li);
    if let Some(covered) = cand.covered {
      cover_li.push(covered);
    }
  }
  GinPushdown { cand_map, cover_li }
}

pub(crate) fn plan_uses_ext(plan: &PlanRef<'_>) -> bool {
  plan
    .node_li
    .iter()
    .any(|node| matches!(node, PlanNode::TableFunc(tf) if tf.func == TableFunc::ExtSrf))
    || plan
      .expr
      .node_li()
      .iter()
      .any(|node| matches!(node, ExprNode::FuncCall { id, .. } if *id == FuncId::ExtFunc))
}

pub(crate) fn plan_needs_sys_host(plan: &PlanRef<'_>) -> bool {
  plan.node_li.iter().any(|node| {
    matches!(
      node,
      PlanNode::SysViewScan(_)
        | PlanNode::TableFunc(TableFuncNode {
          func: TableFunc::ExtSrf,
          ..
        })
    )
  }) || plan.expr.node_li().iter().any(|node| {
    matches!(node, ExprNode::FuncCall { id, .. } if id.is_sys_func())
      || matches!(
        node,
        ExprNode::Cast {
          to: SqlType::Regclass,
          ..
        }
      )
  })
}

fn schema_oid_by_name(catalog: &EmbedCatalog, name: &str) -> u32 {
  if name.eq_ignore_ascii_case("pg_catalog") {
    return 11;
  }
  if name.eq_ignore_ascii_case("information_schema") {
    return 13_207;
  }
  catalog
    .schema_li
    .iter()
    .find(|s| s.name.as_str().eq_ignore_ascii_case(name))
    .map_or(2_200, |s| schema_pg_oid(s.schema_id))
}

fn pl_return_oid(src: &str, ret: RetKind) -> u32 {
  match ret {
    RetKind::Void => OidMap::oid(SqlType::Void).0,
    RetKind::Trigger => 2_279,
    RetKind::Record | RetKind::Table => 2_249,
    RetKind::Scalar | RetKind::SetOfScalar => {
      if let Ok(parsed) = parse_pg(src)
        && let Some(&stmt_id) = parsed.stmt_li.first()
        && let Stmt::Create(create) = parsed.stmt(stmt_id)
        && let CreateObject::Function(def) = &create.object
        && let Some(ret_id) = def.return_type
        && let Node::Type(tn) = parsed.arena.node(ret_id)
      {
        let base = tn
          .builtin
          .unwrap_or_else(|| super::resolve_type_and_elem(tn.span.slice(src)).0);
        let elem = (tn.array_dim > 0).then_some(base);
        let ty = if tn.array_dim > 0 {
          SqlType::AnyArray
        } else {
          base
        };
        return type_pg_oid(ty, elem);
      }
      OidMap::oid(SqlType::Text).0
    }
  }
}

fn build_snapshot_source(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  catalog: &EmbedCatalog,
) -> SnapshotSource {
  let dir = engine.dir.borrow();
  let mut source = SnapshotSource::new(
    auth.tenant_id,
    catalog.db_li.clone(),
    catalog.schema_li.clone(),
    catalog.table_li.clone(),
    catalog.view_li.clone(),
    catalog.sequence_li.clone(),
  );
  for view in dir.view_li(auth.tenant_id, auth.db_id) {
    source = source.with_view_definition(view.meta.view_id, view.query_sql.clone());
  }
  let (ext_meta_li, avail_meta_li, ext_func_li, ext_installed_li) = {
    let reg = engine.plugin_reg.borrow();
    let installed_li = engine
      .plugin_host
      .installed_extension_li(&reg, auth.tenant_id, auth.db_id);
    let owner_oid = u32::try_from(auth.role_id.get()).unwrap_or(10);
    let ext_meta_li: Vec<ExtensionMeta> = installed_li
      .iter()
      .map(|ext| {
        let schema_oid = schema_oid_by_name(catalog, &ext.schema);
        ExtensionMeta {
          oid: ext.oid,
          name: ext.name.clone(),
          owner: owner_oid,
          schema_oid,
          relocatable: ext.relocatable,
          version: ext.version.clone(),
        }
      })
      .collect();
    let avail_meta_li: Vec<AvailableExtensionMeta> = engine
      .plugin_host
      .available_extension_li(&reg)
      .into_iter()
      .map(|ext| AvailableExtensionMeta {
        name: ext.name,
        default_version: ext.default_version,
        installed_version: ext.installed_version,
        comment: ext.comment,
      })
      .collect();
    let ext_func_li = reg.all_func_li();
    (ext_meta_li, avail_meta_li, ext_func_li, installed_li)
  };
  let mut routine_li: Vec<RoutineMeta> = Vec::new();
  for routine in engine.tier2.sql_function_li(auth.tenant_id, auth.db_id) {
    let sig_text = routine.sig_text();
    let namespace_oid = schema_oid_by_name(catalog, &routine.schema);
    let arg_ty_li = routine.pg_arg_oid_li();
    let rettype = routine.pg_ret_oid();
    routine_li.push(RoutineMeta {
      oid: seed_oid(&format!("routine.sql.{sig_text}")),
      name: routine.name,
      namespace_oid,
      arg_ty_li,
      arg_name_li: routine.arg_name_li,
      rettype,
      kind: 'f',
      retset: routine.returns_set,
      volatile: routine.volatile,
      strict: routine.strict,
      lang: 14,
      src: routine.body,
    });
  }
  for func in engine.tier2.pl_function_li(auth.tenant_id, auth.db_id) {
    let sig = pl_sig_key(&func);
    let namespace_oid = schema_oid_by_name(catalog, &sig.schema);
    let arg_ty_li = sig
      .arg_ty_li
      .iter()
      .map(|(ty, elem)| type_pg_oid(*ty, *elem))
      .collect();
    let arg_name_li = func
      .param_li
      .iter()
      .filter(|p| p.mode.is_input())
      .map(|p| p.name.clone().unwrap_or_default())
      .collect();
    let volatile = match func.volatility {
      Volatility::Immutable => 'i',
      Volatility::Stable => 's',
      Volatility::Volatile => 'v',
    };
    let kind = if matches!(func.kind, FunctionKind::Procedure) {
      'p'
    } else {
      'f'
    };
    let retset = matches!(func.ret, RetKind::SetOfScalar | RetKind::Table);
    let rettype = pl_return_oid(&func.source, func.ret);
    routine_li.push(RoutineMeta {
      oid: seed_oid(&format!("routine.pl.{}", sig.sig_text())),
      name: sig.name,
      namespace_oid,
      arg_ty_li,
      arg_name_li,
      rettype,
      kind,
      retset,
      volatile,
      strict: func.strict,
      lang: 9_020,
      src: func.body_src,
    });
  }
  for func in ext_func_li {
    let schema_name = ext_installed_li
      .iter()
      .find(|ext| ext.func_name_li.iter().any(|f| f == &func.name))
      .map_or("public", |ext| ext.schema.as_str());
    let namespace_oid = schema_oid_by_name(catalog, schema_name);
    let arg_ty_li: Vec<u32> = func.arg_ty_li.iter().map(|t| OidMap::oid(*t).0).collect();
    let volatile = match func.volatility {
      PluginVolatility::Immutable => 'i',
      PluginVolatility::Stable => 's',
      PluginVolatility::Volatile => 'v',
    };
    let mut sig_tag = format!("routine.ext.{}.{}(", schema_name, func.name);
    for (idx, oid) in arg_ty_li.iter().enumerate() {
      if idx != 0 {
        sig_tag.push(',');
      }
      sig_tag.push_str(&oid.to_string());
    }
    sig_tag.push(')');
    routine_li.push(RoutineMeta {
      oid: seed_oid(&sig_tag),
      name: func.name.clone(),
      namespace_oid,
      arg_ty_li,
      arg_name_li: Vec::new(),
      rettype: OidMap::oid(func.ret_ty).0,
      kind: 'f',
      retset: func.returns_set(),
      volatile,
      strict: func.strict,
      lang: 13,
      src: func.name,
    });
  }
  source
    .with_enum_li(catalog.enum_li.clone())
    .with_role_li(catalog.role_li.clone())
    .with_trigger_li(catalog.trigger_li.clone())
    .with_publication_li(catalog.publication_li.clone())
    .with_subscription_li(catalog.subscription_li.clone())
    .with_replication_slot_li(catalog.replication_slot_li.clone())
    .with_extension_li(ext_meta_li)
    .with_available_extension_li(avail_meta_li)
    .with_routine_li(routine_li)
    .with_activity_li(engine.cluster_activity_li(auth.tenant_id, auth.db_id))
    .with_replication_li(engine.cluster_replication_li())
    .with_signal_li(Rc::clone(&engine.signal_li))
}

/// Advisory session identity matching the synchronous builtin facade.
fn advisory_session_of(backend_pid: i32) -> u64 {
  u64::try_from(backend_pid.max(1)).unwrap_or(0)
}

fn build_plugin_reg_for_query(
  engine: &EngineCtx,
  tenant_id: anydb_base::TenantId,
  db_id: anydb_base::DatabaseId,
  pl_host_cell: Option<Rc<RefCell<PlSessionHost>>>,
  guc: &HashMap<String, String>,
) -> Rc<RefCell<PluginRegistry>> {
  let scope = PluginScope::new(tenant_id, db_id);
  let sql_li = engine.tier2.sql_function_li(tenant_id, db_id);
  // Always hand the query an isolated view: `set_limit` and `SetConfigOption`
  // mutate the registry of the call context, and a clone of the shared core
  // registry would let one session's GUC escape into sibling sessions.
  let mut merged = engine.plugin_reg.borrow().scoped_view(scope);
  for routine in sql_li {
    merged.register_func(build_sql_udf_plugin_def(&routine, pl_host_cell.clone()));
  }
  // Overlay this session's GUC values on the per-query copy. Plugins resolve
  // GUCs through the registry, so a per-query copy keeps one tenant's values
  // from escaping into the core-shared registry.
  for (key, value) in guc {
    merged.set_guc(key, value.clone());
  }
  Rc::new(RefCell::new(merged))
}

fn build_sql_udf_plugin_def(
  routine: &SqlRoutine,
  pl_host_cell: Option<Rc<RefCell<PlSessionHost>>>,
) -> PluginFuncDef {
  let vol = match routine.volatile {
    'i' => PluginVolatility::Immutable,
    's' => PluginVolatility::Stable,
    _ => PluginVolatility::Volatile,
  };
  let body = routine.exec_body.clone();
  let runtime_key = routine.runtime_key();
  if routine.returns_set {
    let cell = pl_host_cell;
    PluginFuncDef::set_returning(
      runtime_key,
      routine.arg_ty_li.clone(),
      routine.ret_ty,
      Rc::new(move |arg_li, ctx| {
        let row_li = run_sql_udf_body(&body, arg_li, cell.as_ref(), ctx)?;
        Ok(row_li)
      }),
    )
    .with_out_col_li(routine.out_col_li.clone())
    .with_strict(routine.strict)
    .with_volatility(vol)
  } else {
    let cell = pl_host_cell;
    PluginFuncDef::scalar(
      runtime_key,
      routine.arg_ty_li.clone(),
      routine.ret_ty,
      Rc::new(move |arg_li, ctx| {
        let mut row_li = run_sql_udf_body(&body, arg_li, cell.as_ref(), ctx)?;
        Ok(
          row_li
            .drain(..)
            .next()
            .and_then(|mut cols| cols.drain(..).next())
            .unwrap_or(OwnedDatum::Null),
        )
      }),
    )
    .with_strict(routine.strict)
    .with_volatility(vol)
  }
}

fn run_sql_udf_body(
  body: &str,
  arg_li: &[OwnedDatum],
  pl_host_cell: Option<&Rc<RefCell<PlSessionHost>>>,
  ctx: &mut dyn anydb_plugin_spi::PluginHost,
) -> anydb_plugin_spi::Result<Vec<Vec<OwnedDatum>>> {
  if let Some(cell) = pl_host_cell {
    let mut host = cell.borrow_mut();
    let mut last_rows = Vec::new();
    for stmt in util::split_sql_stmt_li(body) {
      let trimmed = stmt.trim();
      if trimmed.is_empty() {
        continue;
      }
      let outcome = host
        .execute_sql(trimmed, arg_li)
        .map_err(|err| plugin_err(static_sqlstate(err.sqlstate()), err.to_string()))?;
      last_rows = outcome.row_li;
    }
    return Ok(last_rows);
  }
  let mut last_rows = Vec::new();
  for stmt in util::split_sql_stmt_li(body) {
    let trimmed = stmt.trim();
    if trimmed.is_empty() {
      continue;
    }
    let res = ctx.exec_sql(trimmed, false, 0)?;
    last_rows = res.row_li.into_iter().map(|r| r.value_li).collect();
  }
  Ok(last_rows)
}

fn static_sqlstate(code: &str) -> &'static str {
  match code {
    "54001" => "54001",
    "42883" => "42883",
    "42601" => "42601",
    "42P01" => "42P01",
    "22012" => "22012",
    "22000" => "22000",
    "22023" => "22023",
    "42804" => "42804",
    "0A000" => "0A000",
    "21000" => "21000",
    "P0001" => "P0001",
    _ => "XX000",
  }
}

/// Builds a system function host from session parts, without a `BridgeCtx`.
///
/// PL/pgSQL, trigger and check evaluation call this so `current_database()`,
/// `pg_backend_pid()` and other session functions work without a live
/// transaction bridge.
pub(crate) fn build_sys_host_for_parts(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  catalog: &EmbedCatalog,
  guc: &HashMap<String, String>,
  backend_pid: i32,
  budget: TimeoutBudget,
) -> Rc<PgHost> {
  let source = build_snapshot_source(engine, auth, catalog);
  let sys_auth = AnyDbSysviewSessionIdentity::database_scoped(
    auth.tenant_id,
    auth.db_id,
    auth.role_id,
    auth.db_name.as_str(),
    auth.tenant_name.as_str(),
    auth.role_name.as_str(),
  )
  .with_scope(auth.scope)
  .with_superuser(auth.is_superuser);
  let mut sys_ctx = SysContext::new(sys_auth, now_sec(), backend_pid);
  for (key, value) in guc {
    if let Some(entry) = sys_ctx
      .setting_li
      .iter_mut()
      .find(|(existing, _)| existing.eq_ignore_ascii_case(key))
    {
      entry.1 = value.clone();
    } else {
      sys_ctx.setting_li.push((key.clone(), value.clone()));
    }
  }
  let sys_ctx = sys_ctx
    .with_usage(UsageSnapshot::default())
    .with_advisory_remote(engine.advisory_remote(
      auth.tenant_id,
      auth.db_id,
      advisory_session_of(backend_pid),
      budget,
    ))
    .with_sequence(Rc::clone(&engine.sequence))
    .with_sequence_refill(engine.sequence_refill_hook(budget));
  let host_guc = Rc::clone(&engine.plugin_host);
  let guc_cb: PluginGucSyncFn = Rc::new(move |name, value| {
    host_guc.sync_guc_to_abi(name, value);
  });
  let plugin_reg = build_plugin_reg_for_query(engine, auth.tenant_id, auth.db_id, None, guc);
  let host = SysEvalHost::new(PgSysViewProvider::new(sys_ctx, source))
    .with_plugin_reg(plugin_reg)
    .with_guc_cb(guc_cb);
  Rc::new(host)
}

fn build_sys_host_with_pl(
  ctx: &BridgeCtx<'_>,
  spi_cb: Option<SpiExecFn>,
  pl_host_cell: Option<Rc<RefCell<PlSessionHost>>>,
) -> Option<Rc<PgHost>> {
  let catalog = ctx.catalog?;
  let source = build_snapshot_source(ctx.engine, ctx.auth, catalog);
  let host_guc = Rc::clone(&ctx.engine.plugin_host);
  let staged_guc = Rc::clone(&ctx.guc_update_li);
  let guc_cb: PluginGucSyncFn = Rc::new(move |name, value| {
    // Never write the core-shared registry: stage the assignment so the
    // owning session can apply it to its private GUC map after the statement.
    staged_guc
      .borrow_mut()
      .push((name.to_owned(), value.to_owned()));
    host_guc.sync_guc_to_abi(name, value);
  });
  let plugin_reg = build_plugin_reg_for_query(
    ctx.engine,
    ctx.auth.tenant_id,
    ctx.auth.db_id,
    pl_host_cell,
    ctx.guc,
  );
  let mut host = SysEvalHost::new(PgSysViewProvider::new(ctx.sys_context(now_sec()), source))
    .with_plugin_reg(plugin_reg)
    .with_guc_cb(guc_cb)
    .with_effect(Rc::clone(&ctx.effect));
  if let Some(cb) = spi_cb {
    host = host.with_spi_cb(cb);
  }
  Some(Rc::new(host))
}

fn build_sys_host_if_needed_with_pl(
  ctx: &BridgeCtx<'_>,
  plan: &PlanRef<'_>,
  spi_cb: Option<SpiExecFn>,
  pl_host_cell: Option<Rc<RefCell<PlSessionHost>>>,
) -> Option<Rc<PgHost>> {
  plan_needs_sys_host(plan)
    .then(|| build_sys_host_with_pl(ctx, spi_cb, pl_host_cell))
    .flatten()
}

/// Plan artifacts the leaf builder needs: the bound plan, the splitter output
/// and the DAG compiled once from it.
struct LeafPlan<'a> {
  /// Bound plan the leaf builder resolves nodes against.
  plan_rc: &'a Rc<PlanIr>,
  /// Splitter output for this query.
  pushdown: &'a PushdownPlan,
  /// Precompiled DAG of the pushed scan pipeline, when it is safe to run.
  scan_dag: Option<(PlanId, CompiledDag)>,
}

fn make_leaf_fn(
  ctx: &BridgeCtx<'_>,
  leaf_plan: LeafPlan<'_>,
  param_li: &[OwnedDatum],
  sys_host: Option<Rc<PgHost>>,
  gin_cand_map: HashMap<PlanId, Vec<Handle>>,
) -> Rc<RefCell<impl LeafBuilder + 'static>> {
  let LeafPlan {
    plan_rc,
    pushdown,
    scan_dag,
  } = leaf_plan;
  let dag_backend = ctx.engine.kv_backend();
  let copr_client = ctx.engine.copr_client.clone();
  // A mock-backed engine truncates the pushed pipeline before its `Selection`,
  // so a scan-filter predicate must be reapplied locally above the DAG.
  let dag_omits_selection = ctx.engine.real_client.is_none();
  let txn_start_ts = ctx.txn_start_ts;
  let txn = Rc::clone(&ctx.txn);
  let auth = ctx.auth.clone();
  let bypass_rls = ctx.bypass_rls;
  let search_li = util::effective_search_path(Some(ctx.guc));
  let param_owned = param_li.to_vec();
  let plan_for_leaf = Rc::clone(plan_rc);
  let pushdown_clone = pushdown.clone();
  let dir = Rc::clone(&ctx.engine.dir);
  let tier2_snapshot = &ctx.engine.tier2;

  // Pre-collect only referenced tables and (when needed) views so OLTP queries
  // do not clone unrelated catalog descriptors on every execution.
  let plan_ref_scan = PlanIr::as_ref(plan_rc);
  let mut ref_table_id_li: Vec<TableId> = Vec::new();
  let mut has_view_or_sys_scan = false;
  for node in plan_ref_scan.node_li {
    match node {
      PlanNode::Scan(scan) => {
        if !ref_table_id_li.contains(&scan.table_id) {
          ref_table_id_li.push(scan.table_id);
        }
      }
      PlanNode::IndexScan(scan) => {
        if !ref_table_id_li.contains(&scan.table_id) {
          ref_table_id_li.push(scan.table_id);
        }
      }
      PlanNode::ViewScan(_) | PlanNode::SysViewScan(_) => {
        has_view_or_sys_scan = true;
      }
      _ => {}
    }
  }
  let catalog_opt = has_view_or_sys_scan
    .then_some(ctx.catalog)
    .flatten()
    .cloned();
  let sys_ctx = has_view_or_sys_scan.then(|| ctx.sys_context(now_sec()));
  let view_li: Vec<ViewEntry> = if has_view_or_sys_scan {
    let dir_borrow = dir.borrow();
    let collected: Vec<ViewEntry> = dir_borrow
      .view_li(auth.tenant_id, auth.db_id)
      .cloned()
      .collect();
    for view in &collected {
      if let Some(backing_id) = view.backing_table
        && !ref_table_id_li.contains(&backing_id)
      {
        ref_table_id_li.push(backing_id);
      }
    }
    collected
  } else {
    Vec::new()
  };
  let table_map: HashMap<TableId, TableMeta> = {
    let dir_borrow = dir.borrow();
    dir_borrow
      .table_li(auth.tenant_id, auth.db_id)
      .filter(|(_, embed)| has_view_or_sys_scan || ref_table_id_li.contains(&embed.meta.table_id))
      .map(|(_, embed)| (embed.meta.table_id, embed.meta.clone()))
      .collect()
  };

  // Pre-collect partition child maps per scan node in this query.
  let mut part_children_map: HashMap<TableId, Vec<TableMeta>> = HashMap::default();
  for node in plan_ref_scan.node_li.iter() {
    if let PlanNode::Scan(scan) = node
      && let Some(meta) = table_map.get(&scan.table_id)
      && tier2_snapshot.is_partitioned(meta.tenant_id, meta.db_id, meta.name.as_str())
    {
      let dir_borrow = dir.borrow();
      let mut stack =
        tier2_snapshot.partition_child_li(meta.tenant_id, meta.db_id, meta.name.as_str());
      let mut child_li = Vec::new();
      while let Some(route) = stack.pop() {
        if tier2_snapshot.is_partitioned(meta.tenant_id, meta.db_id, &route.child_name) {
          stack.extend(tier2_snapshot.partition_child_li(
            meta.tenant_id,
            meta.db_id,
            &route.child_name,
          ));
          continue;
        }
        if let Some(child) = dir_borrow.table(auth.tenant_id, auth.db_id, &route.child_name) {
          child_li.push(child.meta.clone());
        }
      }
      part_children_map.insert(meta.table_id, child_li);
    }
  }

  Rc::new(RefCell::new(move |plan: &PlanRef<'_>, id: PlanId| {
    let Some(node) = plan.node(id) else {
      return Ok(None);
    };
    match node {
      PlanNode::Scan(scan) => {
        let Some(meta) = table_map.get(&scan.table_id).cloned() else {
          return Err(ExecError::Invalid("scanned relation is not in catalog"));
        };
        let handle = handle_col(&meta);
        let store = TableStore::new(meta.clone(), handle).map_err(ExecError::Store)?;
        let projection = extract_col_ref_li(plan, scan.col_li.clone())?;
        let mut out_ty: Vec<SqlType> = projection
          .iter()
          .map(|cid| {
            meta
              .column(*cid)
              .map_or(SqlType::Unknown, |col| col.pg_type)
          })
          .collect();
        for sys in &scan.sys_col_li {
          out_ty.push(sys.sql_type());
        }
        let residual = scan.filter.map(|expr| {
          Predicate::Bound(ScalarExpr::Bound {
            plan: Rc::clone(&plan_for_leaf),
            expr,
            slot: SlotValue {
              param_li: param_owned.clone(),
              ..SlotValue::default()
            },
          })
        });
        let child_meta_li = part_children_map.get(&scan.table_id);
        let is_partitioned = child_meta_li.is_some();
        let scan_lock = plan
          .lock_li
          .iter()
          .find(|spec| spec.plan == id)
          .map(|spec| {
            let strength = match spec.strength {
              AstLockStrength::Update => StoreLockStrength::Update,
              AstLockStrength::NoKeyUpdate => StoreLockStrength::NoKeyUpdate,
              AstLockStrength::Share => StoreLockStrength::Share,
              AstLockStrength::KeyShare => StoreLockStrength::KeyShare,
            };
            let policy = match spec.wait {
              AstLockWait::Block => LockWait::Block,
              AstLockWait::NoWait => LockWait::NoWait,
              AstLockWait::SkipLocked => LockWait::SkipLocked,
            };
            (strength, policy)
          });

        // 1. GIN candidate pushdown when a `to_tsvector(col) @@ query` or stored `tsvector @@ query` predicate matched.
        if !is_partitioned && let Some(cand_li) = gin_cand_map.get(&id) {
          return Ok(Some(build_point_get_exec(PointGetSpec {
            store,
            txn: Rc::clone(&txn),
            handle_li: cand_li.clone(),
            projection,
            out_ty,
            sys_col_li: scan.sys_col_li.clone(),
            residual,
            lock: scan_lock,
          })));
        }

        // 2. Collect local + equivalence-propagated predicates across enclosing filters and inner joins.
        let pred_ctx = collect_scan_context_pred(
          plan,
          id,
          scan.filter,
          &meta,
          &projection,
          &eval_slot_val(&param_owned),
        );
        let eval_slot = SlotValue {
          param_li: param_owned.clone(),
          ..SlotValue::default()
        };
        if !is_partitioned
          && let Some(pk_handle_li) = extract_pk_point_handle_li_with_prefix(
            plan,
            &pred_ctx.direct_pred_li,
            &meta,
            Some(&projection),
            &eval_slot,
            &pred_ctx.eq_li,
          )
        {
          return Ok(Some(build_point_get_exec(PointGetSpec {
            store,
            txn: Rc::clone(&txn),
            handle_li: pk_handle_li,
            projection,
            out_ty,
            sys_col_li: scan.sys_col_li.clone(),
            residual,
            lock: scan_lock,
          })));
        }

        let hint_ctx = ScanHintCtx {
          plan,
          scan_id: id,
          pred_ctx: &pred_ctx,
          meta: &meta,
          projection: &projection,
          slot: &eval_slot,
        };
        let range_hint = if !is_partitioned {
          extract_pk_range_and_limit_ctx(&hint_ctx)
        } else {
          RangeLimitHint::default()
        };

        // 3. Transactional secondary index lookup; the index side streams from
        // TiKV through the shared coprocessor client when one exists.
        if !is_partitioned
          && scan.sys_col_li.is_empty()
          && scan_lock.is_none()
          && let Some(idx_pick) = select_best_secondary_index(&hint_ctx, &range_hint)
        {
          let mut lookup = IndexLookUpExec::from_index(
            store,
            Rc::clone(&txn),
            idx_pick.index,
            projection,
            out_ty,
          )?;
          if let Some(shared_copr) = &copr_client {
            lookup = lookup.with_copr(Rc::clone(shared_copr));
          }
          // `pushdown.range_li` holds primary-key bounds derived from the scan
          // key slot, not bounds of this locally chosen secondary index.
          lookup = lookup.with_range(idx_pick.start, idx_pick.stop);
          if idx_pick.reverse {
            lookup = lookup.with_reverse(true);
          }
          if let Some(lim) = idx_pick.limit {
            lookup = lookup.with_limit(lim);
          }
          if let Some(pred) = residual {
            lookup = lookup.with_residual(pred);
          }
          return Ok(Some(Box::new(PhysExec::Scan(Box::new(
            ScanExec::IndexLookUp(lookup),
          )))));
        }

        // 4. Real TiKV coprocessor DAG compiled once from the splitter output.
        if let Some((dag_scan_id, compiled)) = &scan_dag
          && *dag_scan_id == id
          && !is_partitioned
          && scan_lock.is_none()
        {
          // Consume the splitter's pruned ranges wherever the storage handle
          // form is known; the locally derived bounds cover the remaining
          // shapes (for example a key bound that cannot be proven).
          let dag_ranges = match pushdown_row_span_li(&store, &meta, &pushdown_clone.range_li) {
            Some(range_li) if !range_li.is_empty() => range_li,
            _ => {
              if !range_hint.range_li.is_empty() {
                range_hint
                  .range_li
                  .iter()
                  .map(|(s, e)| store.row_span(s.as_deref(), e.as_deref()))
                  .filter(|(s, e)| e.is_empty() || s < e)
                  .collect()
              } else {
                let (s, e) =
                  store.row_span(range_hint.start.as_deref(), range_hint.stop.as_deref());
                if e.is_empty() || s < e {
                  vec![(s, e)]
                } else {
                  Vec::new()
                }
              }
            }
          };
          if dag_ranges.is_empty() {
            return Ok(Some(Box::new(PhysExec::Values(ValuesExec::new(
              out_ty,
              Vec::new(),
            )))));
          }
          // A pruned key range starts or ends on a row boundary. Paging
          // resumes from a returned key, which would skip that boundary row,
          // so only the full-table span keeps paging enabled.
          let full_span = store.row_span(None, None);
          let paging_size = if dag_ranges.len() == 1 && dag_ranges[0] == full_span {
            compiled.paging_size()
          } else {
            0
          };
          let read_mode = dag_read_mode(pushdown_clone.read);
          let busy_ms = u32::try_from(pushdown_clone.read.busy_threshold_ms).unwrap_or(u32::MAX);
          let mut dag = TiKvDagExec::new(
            dag_backend.clone(),
            compiled.plan.clone(),
            dag_ranges[0].0.clone(),
            dag_ranges[0].1.clone(),
            txn_start_ts,
            out_ty.clone(),
          )
          .with_range_li(dag_ranges)
          .with_cop_cache(pushdown_clone.read.cop_cache)
          .with_read_mode(read_mode)
          .with_busy_threshold_ms(busy_ms)
          .with_paging_size(paging_size)
          .with_epoch(Rc::clone(&txn), meta.phys_table_id, meta.scope_id);
          if let Some(shared_copr) = &copr_client {
            dag = dag.with_client(Rc::clone(shared_copr));
          }
          let exec: Box<PhysExec> = Box::new(PhysExec::Scan(Box::new(ScanExec::Dag(dag))));
          let needs_local_filter = dag_omits_selection
            || pushdown_clone
              .local_li
              .iter()
              .any(|local| matches!(local, LocalExec::LocalFilter { .. }));
          if needs_local_filter && let Some(pred) = residual {
            return Ok(Some(Box::new(PhysExec::Filter(FilterExec::new(
              exec, pred, out_ty,
            )))));
          }
          return Ok(Some(exec));
        }
        let mut table_scan = TableScanExec::new(store, Rc::clone(&txn), projection.clone(), out_ty)
          .with_sys_col_li(scan.sys_col_li.clone());
        if let Some((strength, policy)) = scan_lock {
          table_scan = table_scan.with_lock(strength, policy);
        }
        if let Some(used_slot_li) = compute_scan_used_slot_li(
          plan,
          id,
          projection.len().saturating_add(scan.sys_col_li.len()),
        ) && used_slot_li.len() < projection.len().saturating_add(scan.sys_col_li.len())
        {
          table_scan = table_scan.with_decode_slot_li(used_slot_li);
        }
        if !range_hint.range_li.is_empty() {
          table_scan = table_scan.with_range_li(range_hint.range_li);
        } else {
          if let Some(start) = range_hint.start {
            table_scan = table_scan.with_start(start);
          }
          if let Some(stop) = range_hint.stop {
            table_scan = table_scan.with_stop(stop);
          }
        }
        if range_hint.reverse {
          table_scan = table_scan.with_reverse(true);
        }
        if let Some(limit) = range_hint.limit {
          table_scan = table_scan.with_limit(limit);
        }
        if let Some(child_meta_li) = child_meta_li {
          let mut store_li = Vec::with_capacity(child_meta_li.len());
          for child in child_meta_li {
            let child_store =
              TableStore::new(child.clone(), handle_col(child)).map_err(ExecError::Store)?;
            store_li.push(child_store);
          }
          table_scan = table_scan
            .with_parent_meta(meta.clone())
            .with_store_li(store_li);
        }
        if let Some(pred) = residual {
          table_scan = table_scan.with_residual(pred);
          if let Some(filter_expr) = scan.filter {
            let mut filter_slot_li = Vec::new();
            collect_expr_col(plan, filter_expr, projection.len(), &mut filter_slot_li);
            filter_slot_li.sort_unstable();
            filter_slot_li.dedup();
            if !filter_slot_li.is_empty() {
              table_scan = table_scan.with_filter_slot_li(filter_slot_li);
            }
          }
        }
        Ok(Some(Box::new(PhysExec::Scan(Box::new(ScanExec::Table(
          table_scan,
        ))))))
      }
      PlanNode::IndexScan(scan) => {
        let Some(meta) = table_map.get(&scan.table_id).cloned() else {
          return Err(ExecError::Invalid("indexed relation is not in catalog"));
        };
        let handle = handle_col(&meta);
        let store = TableStore::new(meta.clone(), handle).map_err(ExecError::Store)?;
        let projection = extract_col_ref_li(plan, scan.col_li.clone())?;
        let out_ty: Vec<SqlType> = projection
          .iter()
          .map(|cid| {
            meta
              .column(*cid)
              .map_or(SqlType::Unknown, |col| col.pg_type)
          })
          .collect();
        let residual = scan.filter.map(|expr| {
          Predicate::Bound(ScalarExpr::Bound {
            plan: Rc::clone(&plan_for_leaf),
            expr,
            slot: SlotValue {
              param_li: param_owned.clone(),
              ..SlotValue::default()
            },
          })
        });
        if let Some(index) = meta
          .index_li
          .iter()
          .find(|item| item.index_id == scan.index_id)
          .cloned()
        {
          let eval_slot = eval_slot_val(&param_owned);
          let pred_ctx =
            collect_scan_context_pred(plan, id, scan.filter, &meta, &projection, &eval_slot);
          let mut lookup = IndexLookUpExec::from_index(
            store,
            Rc::clone(&txn),
            index.clone(),
            projection.clone(),
            out_ty,
          )?;
          if let Some(shared_copr) = &copr_client {
            lookup = lookup.with_copr(Rc::clone(shared_copr));
          }
          if let Some((start, stop)) = pushdown_index_range(&meta, &index, &pushdown_clone.range_li)
          {
            lookup = lookup.with_range(start, stop);
          }
          let hint_ctx = ScanHintCtx {
            plan,
            scan_id: id,
            pred_ctx: &pred_ctx,
            meta: &meta,
            projection: &projection,
            slot: &eval_slot,
          };
          if index.pred_raw.is_none()
            && index.expr_raw.is_none()
            && index.key_attr_li.iter().all(IndexKeyAttr::is_default)
            && !index.key_col_li.is_empty()
            && let Some(idx_hint) = build_index_lookup_hint(&hint_ctx, &index)
          {
            lookup = lookup.with_range(idx_hint.start, idx_hint.stop);
            if idx_hint.reverse {
              lookup = lookup.with_reverse(true);
            }
            if let Some(lim) = idx_hint.limit {
              lookup = lookup.with_limit(lim);
            }
          }
          if let Some(pred) = residual {
            lookup = lookup.with_residual(pred);
          }
          return Ok(Some(Box::new(PhysExec::Scan(Box::new(
            ScanExec::IndexLookUp(lookup),
          )))));
        }
        let proj_len = projection.len();
        let mut table_scan = TableScanExec::new(store, Rc::clone(&txn), projection, out_ty);
        if let Some(pred) = residual {
          table_scan = table_scan.with_residual(pred);
          if let Some(filter_expr) = scan.filter {
            let mut filter_slot_li = Vec::new();
            collect_expr_col(plan, filter_expr, proj_len, &mut filter_slot_li);
            filter_slot_li.sort_unstable();
            filter_slot_li.dedup();
            if !filter_slot_li.is_empty() {
              table_scan = table_scan.with_filter_slot_li(filter_slot_li);
            }
          }
        }
        Ok(Some(Box::new(PhysExec::Scan(Box::new(ScanExec::Table(
          table_scan,
        ))))))
      }
      PlanNode::SysViewScan(scan) => build_sys_scan_exec(SysScanCfg {
        scan_id: id,
        scan,
        catalog_opt: catalog_opt.as_ref(),
        view_li: &view_li,
        auth: &auth,
        sys_ctx: sys_ctx.as_ref(),
        plan_rc: &plan_for_leaf,
        param_owned: &param_owned,
        sys_host: sys_host.clone(),
      })
      .map(|exec| Some(Box::new(exec))),
      PlanNode::TableFunc(func) => {
        let arg_li = extract_expr_ref_li(plan, func.arg_li.clone())?;
        let slot = SlotValue {
          param_li: param_owned.clone(),
          ..SlotValue::default()
        };
        let env = EvalEnv {
          host: sys_host.as_deref(),
          policy: dialect_policy::<PgDialect>(),
          now_micro: Some(anydb_base::now_us()),
          effect: sys_host.as_ref().and_then(|host| host.effect()),
        };
        let mut eval_arg_li = Vec::with_capacity(arg_li.len());
        for expr in arg_li {
          eval_arg_li.push(eval_expr_env(plan, expr, &[], &slot, env)?);
        }
        if func.func == TableFunc::ExtSrf {
          let host = sys_host.as_ref().ok_or(ExecError::Invalid(
            "session context missing for extension set-returning function",
          ))?;
          let fname = func.ext_func_name.as_ref().map_or("", LocalHipStr::as_str);
          let (func_def, raw_rows) = eval_plugin_srf(host, fname, &eval_arg_li)?;
          let base_cols = func.col_len.max(1) as usize;
          let col_cnt = if func.ordinality {
            base_cols + 1
          } else {
            base_cols
          };
          let mut out_ty = vec![SqlType::Unknown; col_cnt];
          for (i, ty) in out_ty.iter_mut().take(base_cols).enumerate() {
            *ty = func_def
              .out_col_li
              .get(i)
              .map_or(func_def.ret_ty, |(_, col_ty)| *col_ty);
          }
          if func.ordinality
            && let Some(last) = out_ty.last_mut()
          {
            *last = SqlType::Int8;
          }
          let mut row_li = Vec::with_capacity(raw_rows.len());
          for (row_idx, mut row) in raw_rows.into_iter().enumerate() {
            while row.len() < base_cols {
              row.push(OwnedDatum::Null);
            }
            for (col_idx, val) in row.iter().take(base_cols).enumerate() {
              if out_ty[col_idx] == SqlType::Unknown
                && let Some(ty) = val.as_datum().sql_type()
              {
                out_ty[col_idx] = ty;
              }
            }
            if func.ordinality {
              row.truncate(base_cols);
              row.push(OwnedDatum::Int8(
                i64::try_from(row_idx + 1).unwrap_or(i64::MAX),
              ));
            } else {
              row.truncate(base_cols);
            }
            row_li.push(row);
          }
          return Ok(Some(Box::new(PhysExec::Values(ValuesExec::new(
            out_ty, row_li,
          )))));
        }
        let col_li: Vec<Vec<OwnedDatum>> = match func.func {
          TableFunc::GenerateSeries => vec![generate_series(&eval_arg_li)?],
          TableFunc::Unnest | TableFunc::RowsFrom => {
            eval_arg_li.iter().map(datum_element_li).collect()
          }
          TableFunc::JsonbEach | TableFunc::JsonbEachText => {
            jsonb_each_col_li(func.func, eval_arg_li.first().cloned())?
          }
          TableFunc::JsonbArrayElements | TableFunc::JsonbArrayElementsText => {
            vec![jsonb_array_element_li(
              func.func,
              eval_arg_li.first().cloned(),
            )?]
          }
          TableFunc::JsonbObjectKeys => {
            vec![jsonb_object_key_li(eval_arg_li.first().cloned())?]
          }
          TableFunc::ExtSrf => {
            return Err(ExecError::Unsupported(
              "extension set-returning function reached the builtin table-function path",
            ));
          }
        };
        let row_cnt = col_li.iter().map(Vec::len).max().unwrap_or(0);
        let col_cnt = (col_li.len() + usize::from(func.ordinality)).max(func.col_len as usize);
        let mut row_li = Vec::with_capacity(row_cnt);
        let mut out_ty = vec![SqlType::Unknown; col_cnt];
        for row_idx in 0..row_cnt {
          let mut row = Vec::with_capacity(col_cnt);
          for (col_idx, col) in col_li.iter().enumerate() {
            let val = col.get(row_idx).cloned().unwrap_or(OwnedDatum::Null);
            if out_ty[col_idx] == SqlType::Unknown
              && let Some(ty) = val.as_datum().sql_type()
            {
              out_ty[col_idx] = ty;
            }
            row.push(val);
          }
          if func.ordinality {
            if let Some(ty_slot) = out_ty.get_mut(col_li.len()) {
              *ty_slot = SqlType::Int8;
            }
            row.push(OwnedDatum::Int8(
              i64::try_from(row_idx + 1).unwrap_or(i64::MAX),
            ));
          }
          while row.len() < col_cnt {
            row.push(OwnedDatum::Null);
          }
          row_li.push(row);
        }
        Ok(Some(Box::new(PhysExec::Values(ValuesExec::new(
          out_ty, row_li,
        )))))
      }
      PlanNode::ViewScan(view) => {
        let Some(entry) = view_li
          .iter()
          .find(|item| item.meta.view_id == view.view_id)
        else {
          return Ok(Some(Box::new(PhysExec::Values(ValuesExec::new(
            Vec::new(),
            Vec::new(),
          )))));
        };
        let out_ty: Vec<SqlType> = entry.meta.col_li.iter().map(|col| col.sql_type).collect();
        let mut base_exec = if entry.materialized
          && let Some(backing_id) = entry.backing_table
          && let Some(backing_meta) = table_map.get(&backing_id).cloned()
        {
          let store = TableStore::new(backing_meta.clone(), handle_col(&backing_meta))
            .map_err(ExecError::Store)?;
          let projection = store.full_projection();
          let col_ty: Vec<SqlType> = projection
            .iter()
            .map(|cid| {
              backing_meta
                .column(*cid)
                .map_or(SqlType::Unknown, |c| c.pg_type)
            })
            .collect();
          PhysExec::Scan(Box::new(ScanExec::Table(TableScanExec::new(
            store,
            Rc::clone(&txn),
            projection,
            col_ty,
          ))))
        } else if !entry.query_sql.is_empty()
          && let Some(catalog) = catalog_opt.as_ref()
        {
          let path_ref_li: Vec<&str> = search_li.iter().map(String::as_str).collect();
          let bind_ctx = BindContext::new(
            auth.tenant_id,
            auth.db_id,
            auth.db_name.as_str(),
            auth.role_name.as_str(),
          )
          .with_search_path(&path_ref_li);
          let role_ctx = RoleContext {
            role_id: auth.role_id,
            is_superuser: auth.is_superuser,
            bypass_rls,
            scope: auth.scope,
          };
          let mut sub_plan = bind_sql(catalog, bind_ctx, role_ctx, &entry.query_sql)
            .map_err(|_err| ExecError::Unsupported("view definition could not bind"))?;
          let _ = prune_columns(&mut sub_plan);
          let sub_rc = Rc::new(sub_plan);
          let sub_leaf = build_sub_leaf(SubLeafCfg {
            plan_rc: &sub_rc,
            table_map: &table_map,
            txn: Rc::clone(&txn),
            catalog_opt: catalog_opt.as_ref(),
            view_li: &view_li,
            auth: &auth,
            sys_ctx: sys_ctx.as_ref(),
            param_owned: &param_owned,
            sys_host: sys_host.clone(),
          });
          let mut compiler = Compiler::<PgDialect, PgSysViewProvider, _>::new_rc(sub_rc, sub_leaf)
            .with_param_li(param_owned.clone());
          if let Some(host) = sys_host.as_ref() {
            compiler = compiler.with_sys_host(Rc::clone(host));
          }
          compiler.build_root()?
        } else {
          PhysExec::Values(ValuesExec::new(out_ty.clone(), Vec::new()))
        };
        if let Some(filter) = view.filter {
          let schema = base_exec.schema().to_vec();
          let pred = Predicate::Bound(ScalarExpr::Bound {
            plan: Rc::clone(&plan_for_leaf),
            expr: filter,
            slot: SlotValue {
              param_li: param_owned.clone(),
              ..SlotValue::default()
            },
          });
          base_exec = PhysExec::Filter(FilterExec::new(Box::new(base_exec), pred, schema));
        }
        Ok(Some(Box::new(base_exec)))
      }
      _ => Ok(None),
    }
  }))
}

struct SubLeafCfg<'a> {
  plan_rc: &'a Rc<PlanIr>,
  table_map: &'a HashMap<TableId, TableMeta>,
  txn: Rc<Mutex<SqlTxn>>,
  catalog_opt: Option<&'a EmbedCatalog>,
  view_li: &'a [ViewEntry],
  auth: &'a SessionIdentity,
  sys_ctx: Option<&'a SysContext>,
  param_owned: &'a [OwnedDatum],
  sys_host: Option<Rc<PgHost>>,
}

fn build_sub_leaf(cfg: SubLeafCfg<'_>) -> Rc<RefCell<impl LeafBuilder + 'static>> {
  let table_map = cfg.table_map.clone();
  let txn = cfg.txn;
  let catalog_opt = cfg.catalog_opt.cloned();
  let view_li = cfg.view_li.to_vec();
  let auth = cfg.auth.clone();
  let sys_ctx = cfg.sys_ctx.cloned();
  let param_owned = cfg.param_owned.to_vec();
  let plan_for_leaf = Rc::clone(cfg.plan_rc);
  let sys_host = cfg.sys_host;
  Rc::new(RefCell::new(move |plan: &PlanRef<'_>, id: PlanId| {
    let Some(node) = plan.node(id) else {
      return Ok(None);
    };
    match node {
      PlanNode::Scan(scan) => {
        let Some(meta) = table_map.get(&scan.table_id).cloned() else {
          return Err(ExecError::Invalid("scanned relation is not in catalog"));
        };
        let handle = handle_col(&meta);
        let store = TableStore::new(meta.clone(), handle).map_err(ExecError::Store)?;
        let projection = extract_col_ref_li(plan, scan.col_li.clone())?;
        let mut out_ty: Vec<SqlType> = projection
          .iter()
          .map(|cid| {
            meta
              .column(*cid)
              .map_or(SqlType::Unknown, |col| col.pg_type)
          })
          .collect();
        for sys in &scan.sys_col_li {
          out_ty.push(sys.sql_type());
        }
        let mut table_scan = TableScanExec::new(store, Rc::clone(&txn), projection.clone(), out_ty)
          .with_sys_col_li(scan.sys_col_li.clone());
        if let Some(used_slot_li) = compute_scan_used_slot_li(
          plan,
          id,
          projection.len().saturating_add(scan.sys_col_li.len()),
        ) && used_slot_li.len() < projection.len().saturating_add(scan.sys_col_li.len())
        {
          table_scan = table_scan.with_decode_slot_li(used_slot_li);
        }
        if let Some(expr) = scan.filter {
          table_scan = table_scan.with_residual(Predicate::Bound(ScalarExpr::Bound {
            plan: Rc::clone(&plan_for_leaf),
            expr,
            slot: SlotValue {
              param_li: param_owned.clone(),
              ..SlotValue::default()
            },
          }));
        }
        Ok(Some(Box::new(PhysExec::Scan(Box::new(ScanExec::Table(
          table_scan,
        ))))))
      }
      PlanNode::SysViewScan(scan) => build_sys_scan_exec(SysScanCfg {
        scan_id: id,
        scan,
        catalog_opt: catalog_opt.as_ref(),
        view_li: &view_li,
        auth: &auth,
        sys_ctx: sys_ctx.as_ref(),
        plan_rc: &plan_for_leaf,
        param_owned: &param_owned,
        sys_host: sys_host.clone(),
      })
      .map(|exec| Some(Box::new(exec))),
      _ => Ok(None),
    }
  }))
}

struct SysScanCfg<'a> {
  scan_id: PlanId,
  scan: &'a SysViewScanNode,
  catalog_opt: Option<&'a EmbedCatalog>,
  view_li: &'a [ViewEntry],
  auth: &'a SessionIdentity,
  sys_ctx: Option<&'a SysContext>,
  plan_rc: &'a Rc<PlanIr>,
  param_owned: &'a [OwnedDatum],
  sys_host: Option<Rc<PgHost>>,
}

fn expr_has_column(ir: &anydb_expr::ExprIr<'_>, id: ExprId) -> bool {
  let Some(node) = ir.node(id) else {
    return false;
  };
  match node {
    ExprNode::Column(_) => true,
    ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
      expr_has_column(ir, *arg)
    }
    ExprNode::Binary { left, right, .. }
    | ExprNode::And(left, right)
    | ExprNode::Or(left, right)
    | ExprNode::IsDistinct { left, right, .. }
    | ExprNode::NullIf(left, right) => expr_has_column(ir, *left) || expr_has_column(ir, *right),
    ExprNode::Case { when_li, default } => {
      ir.arg_slice(when_li.clone())
        .is_some_and(|arg_li| arg_li.iter().any(|child| expr_has_column(ir, *child)))
        || expr_has_column(ir, *default)
    }
    ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => ir
      .arg_slice(range.clone())
      .is_some_and(|arg_li| arg_li.iter().any(|child| expr_has_column(ir, *child))),
    _ => false,
  }
}

fn is_attrelid_col(ir: &ExprIr<'_>, mut expr_id: ExprId) -> bool {
  while let Some(node) = ir.node(expr_id) {
    match node {
      ExprNode::Column(0) => return true,
      ExprNode::Cast {
        arg,
        to:
          SqlType::Oid
          | SqlType::Regclass
          | SqlType::Int4
          | SqlType::Int8
          | SqlType::Uint4
          | SqlType::Uint8,
      } => expr_id = *arg,
      _ => return false,
    }
  }
  false
}

fn collect_scan_pred_li(
  plan: &PlanRef<'_>,
  scan_id: PlanId,
  scan_filter: Option<ExprId>,
) -> Vec<ExprId> {
  let mut pred_li = Vec::new();
  if let Some(filter) = scan_filter {
    pred_li.push(filter);
  }
  for node in plan.node_li {
    if let PlanNode::Filter { input, pred } = node
      && *input == scan_id
    {
      pred_li.push(*pred);
    }
  }
  pred_li
}

/// Collects a scan's predicates paired with the node that owns each of them.
fn collect_scan_pred_owner_li(
  plan: &PlanRef<'_>,
  scan_id: PlanId,
  scan_filter: Option<ExprId>,
) -> Vec<(PlanId, ExprId)> {
  let mut pred_li = Vec::new();
  if let Some(filter) = scan_filter {
    pred_li.push((scan_id, filter));
  }
  for (idx, node) in plan.node_li.iter().enumerate() {
    if let PlanNode::Filter { input, pred } = node
      && *input == scan_id
    {
      let owner = PlanId(u32::try_from(idx).unwrap_or(u32::MAX));
      pred_li.push((owner, *pred));
    }
  }
  pred_li
}

fn collect_conjunct_li(ir: &ExprIr<'_>, pred_li: &[ExprId]) -> Vec<ExprId> {
  let mut out = Vec::new();
  let mut stack: Vec<ExprId> = pred_li.iter().copied().rev().collect();
  while let Some(id) = stack.pop() {
    match ir.node(id) {
      Some(ExprNode::And(left, right)) => {
        stack.push(*right);
        stack.push(*left);
      }
      Some(_) => out.push(id),
      None => {}
    }
  }
  out
}

fn extract_sys_attrelid(
  plan: &PlanRef<'_>,
  scan_id: PlanId,
  scan_filter: Option<ExprId>,
  slot: &SlotValue,
  env: EvalEnv<'_, PgSysViewProvider>,
) -> Option<u32> {
  let pred_li = collect_scan_pred_li(plan, scan_id, scan_filter);
  for expr_id in collect_conjunct_li(&plan.expr, &pred_li) {
    let Some(ExprNode::Binary {
      op: BinaryOp::Eq,
      left,
      right,
    }) = plan.expr.node(expr_id)
    else {
      continue;
    };
    let val_expr = if is_attrelid_col(&plan.expr, *left) {
      *right
    } else if is_attrelid_col(&plan.expr, *right) {
      *left
    } else {
      continue;
    };
    if expr_has_column(&plan.expr, val_expr) {
      continue;
    }
    let Ok(datum) = eval_expr_env(plan, val_expr, &[], slot, env) else {
      continue;
    };
    match datum {
      OwnedDatum::Oid(oid) => return Some(oid),
      OwnedDatum::Int4(v) if v >= 0 => return u32::try_from(v).ok(),
      OwnedDatum::Int8(v) if v >= 0 => return u32::try_from(v).ok(),
      _ => {}
    }
  }
  None
}

fn build_sys_scan_exec(cfg: SysScanCfg<'_>) -> Result<PhysExec, ExecError> {
  let Some(spec) = relation_by_oid(cfg.scan.view_id) else {
    return Err(ExecError::Invalid("virtual relation is not registered"));
  };
  let catalog = cfg
    .catalog_opt
    .ok_or(ExecError::Invalid("catalog snapshot is missing"))?;
  let mut source = cfg.sys_host.as_ref().map_or_else(
    || {
      let mut s = SnapshotSource::new(
        cfg.auth.tenant_id,
        catalog.db_li.clone(),
        catalog.schema_li.clone(),
        catalog.table_li.clone(),
        catalog.view_li.clone(),
        catalog.sequence_li.clone(),
      );
      for view in cfg.view_li {
        s = s.with_view_definition(view.meta.view_id, view.query_sql.clone());
      }
      s
    },
    |host| host.provider.source.clone(),
  );
  if cfg.sys_host.is_none() {
    for view in cfg.view_li {
      source = source.with_view_definition(view.meta.view_id, view.query_sql.clone());
    }
  }
  let attrelid = if cfg.scan.view_id == 1_249 {
    let plan_ref = PlanIr::as_ref(cfg.plan_rc);
    let eval_slot = SlotValue {
      param_li: cfg.param_owned.to_vec(),
      ..SlotValue::default()
    };
    let env = EvalEnv {
      host: cfg.sys_host.as_deref(),
      policy: dialect_policy::<PgDialect>(),
      now_micro: Some(anydb_base::now_us()),
      effect: cfg.sys_host.as_ref().and_then(|host| host.effect()),
    };
    extract_sys_attrelid(&plan_ref, cfg.scan_id, cfg.scan.filter, &eval_slot, env)
  } else {
    None
  };
  let sys_ctx = cfg
    .sys_ctx
    .ok_or(ExecError::Invalid("system context is missing"))?;
  let out_ty: Vec<SqlType> = spec.col_li.iter().map(|col| col.sql_type).collect();
  let provider = PgSysViewProvider::new(sys_ctx.clone(), source);
  let row_li = provider.scan_row_attrelid(cfg.scan.view_id, attrelid)?;
  let scan_exec = SysScanExec::new::<PgSysViewProvider>(cfg.scan.view_id, row_li, out_ty.clone())?;
  let mut exec = PhysExec::Scan(Box::new(ScanExec::Virtual(scan_exec)));
  if let Some(filter) = cfg.scan.filter {
    let pred = Predicate::Bound(ScalarExpr::Bound {
      plan: Rc::clone(cfg.plan_rc),
      expr: filter,
      slot: SlotValue {
        param_li: cfg.param_owned.to_vec(),
        ..SlotValue::default()
      },
    });
    exec = PhysExec::Filter(FilterExec::new(Box::new(exec), pred, out_ty));
  }
  Ok(exec)
}

fn dag_read_mode(read: ReadStrategy) -> ReadMode {
  if !matches!(read.stale_read, StaleRead::None) {
    ReadMode::StaleRead
  } else if read.rc_check_ts {
    ReadMode::RcCheckTs
  } else if matches!(
    read.replica_read,
    ReplicaRead::Follower | ReplicaRead::LeaderAndFollower | ReplicaRead::Learner
  ) {
    ReadMode::Follower
  } else {
    ReadMode::Leader
  }
}

/// Inputs used to assemble a [`PointGetExec`] scan node.
struct PointGetSpec {
  store: TableStore,
  txn: Rc<Mutex<SqlTxn>>,
  handle_li: Vec<Handle>,
  projection: Vec<ColId>,
  out_ty: Vec<SqlType>,
  sys_col_li: Vec<SystemColumn>,
  residual: Option<Predicate>,
  lock: Option<(StoreLockStrength, LockWait)>,
}

/// Builds a [`PointGetExec`] boxed operator with optional residual filter and row locks.
fn build_point_get_exec(spec: PointGetSpec) -> Box<PhysExec> {
  let mut point = PointGetExec::new(
    spec.store,
    spec.txn,
    spec.handle_li,
    spec.projection,
    spec.out_ty,
  )
  .with_sys_col_li(spec.sys_col_li);
  if let Some(pred) = spec.residual {
    point = point.with_residual(pred);
  }
  if let Some((strength, policy)) = spec.lock {
    point = point.with_lock(strength, policy);
  }
  Box::new(PhysExec::Scan(Box::new(ScanExec::Point(point))))
}

/// One GIN candidate set and the conjunct it fully answers.
struct GinCandidate {
  /// Candidate row handles.
  handle_li: Vec<Handle>,
  /// `(owner, conjunct)` when the index reproduces the expression exactly.
  covered: Option<(PlanId, ExprId)>,
}

/// Extracts candidate row handles from any `tsvector @@ tsquery` predicate matching a GIN index.
async fn extract_gin_handle_li(
  store: &mut impl GinStore,
  plan: &PlanRef<'_>,
  scan_id: PlanId,
  pred_li: &[(PlanId, ExprId)],
  table: &TableMeta,
  opt: (&[ColId], &Tier2State, &SlotValue, TimeoutBudget),
) -> Option<GinCandidate> {
  let (projection, tier2, eval_slot, budget) = opt;
  for (owner, root) in pred_li {
    let mut stack = vec![*root];
    while let Some(id) = stack.pop() {
      let Some(node) = plan.expr.node(id) else {
        continue;
      };
      match node {
        ExprNode::And(left, right) => {
          stack.push(*right);
          stack.push(*left);
        }
        ExprNode::FuncCall {
          id: FuncId::TsvectorMatch,
          arg_li,
        } => {
          let Some(arg_slice) = plan.expr.arg_slice(arg_li.clone()) else {
            continue;
          };
          let [vec_expr, query_expr] = arg_slice else {
            continue;
          };
          let Some((col_slot, req_cfg)) = tsvector_col_slot(plan, *vec_expr, eval_slot) else {
            continue;
          };
          let Some(col_id) = resolve_col_id(
            col_slot,
            table,
            (!projection.is_empty()).then_some(projection),
          ) else {
            continue;
          };
          let Some(query) = extract_ts_query(plan, *query_expr, eval_slot) else {
            continue;
          };
          if let Some(Ok(handle_li)) = tier2
            .gin_search_cfg(
              store,
              GinSearchReq {
                table_id: table.table_id.get(),
                col_id,
                cfg: req_cfg,
                query: &query,
                budget,
              },
            )
            .await
          {
            // A stored `tsvector` column has no known build config and a
            // row-security scan must keep its predicate, so both stay as
            // residuals. The guard checks the underlying scan, not the outer
            // `Filter` that owns the conjunct. An expression vector is exact
            // only when the index matched the same config.
            let covered = match req_cfg {
              Some(_) if plan.gin_elision_allowed(scan_id) => Some((*owner, id)),
              _ => None,
            };
            return Some(GinCandidate { handle_li, covered });
          }
        }
        _ => {}
      }
    }
  }
  None
}

/// Whether a SQL type is natively text-searchable.
const fn text_search_type(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Text | SqlType::Varchar | SqlType::Char | SqlType::Bpchar | SqlType::TsVector
  )
}

/// Whether a cast target is part of the text family that can be stripped.
const fn text_cast_type(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Text | SqlType::Varchar | SqlType::Char | SqlType::Bpchar
  )
}

/// Resolves the target column slot and optional text-search config from a `tsvector` expression.
fn tsvector_col_slot(
  plan: &PlanRef<'_>,
  mut expr: ExprId,
  eval_slot: &SlotValue,
) -> Option<(u32, Option<TsConfig>)> {
  while let Some(ExprNode::Cast { arg, to }) = plan.expr.node(expr) {
    // A cast only forwards text-search semantics when the underlying value is
    // natively text/tsvector; `jsonb::text` (or any other cast to text) does
    // not make the column indexable as a text-search vector.
    if matches!(to, SqlType::Text | SqlType::TsVector)
      && text_search_type(plan.expr_ty(*arg).sql_type)
    {
      expr = *arg;
    } else {
      break;
    }
  }
  match plan.expr.node(expr)? {
    ExprNode::Column(slot) if plan.expr_ty(expr).sql_type == SqlType::TsVector => {
      Some((*slot, None))
    }
    ExprNode::FuncCall {
      id: FuncId::ToTsvector,
      arg_li,
    } => {
      let sliced_arg_li = plan.expr.arg_slice(arg_li.clone())?;
      let (cfg_opt, mut col_expr) = match sliced_arg_li {
        [single] => (Some(TsConfig::Auto), *single),
        [cfg_expr, doc] => {
          let cfg_name = eval_const_text(plan, *cfg_expr, eval_slot)?;
          (Some(TsConfig::from_name(pg_config_name(&cfg_name))?), *doc)
        }
        _ => return None,
      };
      while let Some(ExprNode::Cast { arg, to }) = plan.expr.node(col_expr) {
        if text_cast_type(*to) && text_search_type(plan.expr_ty(*arg).sql_type) {
          col_expr = *arg;
        } else {
          break;
        }
      }
      match plan.expr.node(col_expr)? {
        ExprNode::Column(slot) => Some((*slot, cfg_opt)),
        _ => None,
      }
    }
    _ => None,
  }
}

/// Extracts a constant [`TsQuery`] and its tokenizer config from a query-builder function call.
fn extract_ts_query(plan: &PlanRef<'_>, expr: ExprId, eval_slot: &SlotValue) -> Option<TsQuery> {
  let ExprNode::FuncCall { id: func, arg_li } = plan.expr.node(expr)? else {
    return None;
  };
  let sliced_arg_li = plan.expr.arg_slice(arg_li.clone())?;
  let (cfg, raw) = match sliced_arg_li {
    [doc] => (TsConfig::Auto, eval_const_text(plan, *doc, eval_slot)?),
    [cfg_expr, doc] => {
      let cfg_name = eval_const_text(plan, *cfg_expr, eval_slot)?;
      (
        TsConfig::from_name(pg_config_name(&cfg_name))?,
        eval_const_text(plan, *doc, eval_slot)?,
      )
    }
    _ => return None,
  };
  match func {
    FuncId::ToTsquery => to_tsquery(&raw, cfg).ok(),
    FuncId::PlaintoTsquery => Some(plainto_tsquery(&raw, cfg)),
    FuncId::PhrasetoTsquery => Some(phraseto_tsquery(&raw, cfg)),
    FuncId::WebsearchToTsquery => Some(websearch_to_tsquery(&raw, cfg)),
    _ => None,
  }
}

fn eval_slot_val(param_li: &[OwnedDatum]) -> SlotValue {
  SlotValue {
    param_li: param_li.to_vec(),
    ..SlotValue::default()
  }
}

#[derive(Default)]
struct ScanPredContext {
  eq_li: Vec<(ColId, OwnedDatum)>,
  range_li: Vec<(ColId, BinaryOp, OwnedDatum)>,
  in_eq_li: Vec<(ColId, Vec<OwnedDatum>)>,
  direct_pred_li: Vec<ExprId>,
  crossed_join: bool,
}

#[derive(Default)]
struct RangeLimitHint {
  start: Option<Vec<u8>>,
  stop: Option<Vec<u8>>,
  range_li: TableRangeLi,
  limit: Option<u32>,
  reverse: bool,
  eq_prefix_len: usize,
  has_range: bool,
  matches_sort: bool,
}

struct SecondaryIndexPick {
  index: IndexMeta,
  start: Vec<u8>,
  stop: Vec<u8>,
  reverse: bool,
  limit: Option<u32>,
}

pub(crate) struct DmlSecondaryIndex {
  pub index: IndexMeta,
  pub start: Vec<u8>,
  pub stop: Vec<u8>,
}

fn prefix_next(bytes: &[u8]) -> Option<Vec<u8>> {
  let pos = bytes.iter().rposition(|&b| b < 0xff)?;
  let mut out = bytes[..=pos].to_vec();
  out[pos] = out[pos].saturating_add(1);
  Some(out)
}

fn is_plain_btree_index(index: &IndexMeta) -> bool {
  index.state.is_public()
    && index.pred_raw.is_none()
    && index.expr_raw.is_none()
    && index.key_attr_li.iter().all(IndexKeyAttr::is_default)
    && !index.key_col_li.is_empty()
}

/// Whether the index key encoding preserves PostgreSQL ordering.
///
/// JSONB keys use canonical text, which is exact for equality but not for
/// PostgreSQL's structural ordering, so range bounds and ordered scans must
/// not rely on the index for it.
fn index_key_order_preserving(ty: SqlType) -> bool {
  !matches!(ty, SqlType::Jsonb)
}

fn plan_node_width(plan: &PlanRef<'_>, id: PlanId) -> Option<usize> {
  match plan.node(id)? {
    PlanNode::SingleRow => Some(0),
    PlanNode::Scan(scan) => {
      Some((scan.col_li.end - scan.col_li.start) as usize + scan.sys_col_li.len())
    }
    PlanNode::IndexScan(scan) => Some((scan.col_li.end - scan.col_li.start) as usize),
    PlanNode::Values(vals) => Some(vals.col_len as usize),
    PlanNode::TableFunc(tf) => Some(tf.col_len as usize),
    PlanNode::Filter { input, .. }
    | PlanNode::Limit { input, .. }
    | PlanNode::Distinct { input, .. }
    | PlanNode::Sort { input, .. }
    | PlanNode::Lateral { input, .. }
    | PlanNode::CteRef(input) => plan_node_width(plan, *input),
    PlanNode::Project { item_li, .. } => Some((item_li.end - item_li.start) as usize),
    PlanNode::Aggregate(agg) => Some(
      (agg.group_li.end - agg.group_li.start) as usize
        + (agg.agg_li.end - agg.agg_li.start) as usize,
    ),
    PlanNode::Window(win) => {
      Some(win.input_col_len as usize + (win.window_li.end - win.window_li.start) as usize)
    }
    PlanNode::Join(join) => {
      Some(plan_node_width(plan, join.left)? + plan_node_width(plan, join.right)?)
    }
    PlanNode::SetOp { left, .. } => plan_node_width(plan, *left),
    PlanNode::ViewScan(_)
    | PlanNode::SysViewScan(_)
    | PlanNode::Insert(_)
    | PlanNode::Update(_)
    | PlanNode::Delete(_)
    | PlanNode::Merge(_)
    | PlanNode::Copy(_)
    | PlanNode::Ddl(_)
    | PlanNode::Explain(_) => None,
  }
}

fn same_type_family(left: SqlType, right: SqlType) -> bool {
  if left == right {
    return true;
  }
  let int_pair = matches!(
    left,
    SqlType::Int1 | SqlType::Int2 | SqlType::Int4 | SqlType::Int8
  ) && matches!(
    right,
    SqlType::Int1 | SqlType::Int2 | SqlType::Int4 | SqlType::Int8
  );
  let text_pair = matches!(left, SqlType::Text | SqlType::Varchar | SqlType::Char)
    && matches!(right, SqlType::Text | SqlType::Varchar | SqlType::Char);
  int_pair || text_pair
}

fn unwrap_same_family_slot(plan: &PlanRef<'_>, mut expr: ExprId) -> Option<(usize, SqlType)> {
  while let Some(node) = plan.expr.node(expr) {
    match node {
      ExprNode::Column(slot) => return Some((*slot as usize, plan.expr_ty(expr).sql_type)),
      ExprNode::Cast { arg, to } => {
        let from_ty = plan.expr_ty(*arg).sql_type;
        if same_type_family(from_ty, *to) {
          expr = *arg;
        } else {
          return None;
        }
      }
      _ => return None,
    }
  }
  None
}

const fn flip_range_op(op: BinaryOp) -> BinaryOp {
  match op {
    BinaryOp::Lt => BinaryOp::Gt,
    BinaryOp::Le => BinaryOp::Ge,
    BinaryOp::Gt => BinaryOp::Lt,
    BinaryOp::Ge => BinaryOp::Le,
    other => other,
  }
}

fn collect_single_col_or_eq(
  plan: &PlanRef<'_>,
  expr: ExprId,
  slot_offset: usize,
  eval_slot: &SlotValue,
) -> Option<(usize, Vec<OwnedDatum>)> {
  let disjunct_li = collect_disjunct_li(&plan.expr, expr);
  if disjunct_li.len() < 2 || disjunct_li.len() > 64 {
    return None;
  }
  let mut target_slot: Option<usize> = None;
  let mut val_li = Vec::with_capacity(disjunct_li.len());
  for branch in disjunct_li {
    let Some(ExprNode::Binary {
      op: BinaryOp::Eq,
      left,
      right,
    }) = plan.expr.node(branch)
    else {
      return None;
    };
    let (slot_idx, val_expr) = if let Some((s, _)) = unwrap_same_family_slot(plan, *left) {
      (s + slot_offset, *right)
    } else if let Some((s, _)) = unwrap_same_family_slot(plan, *right) {
      (s + slot_offset, *left)
    } else {
      return None;
    };
    if expr_has_column(&plan.expr, val_expr) {
      return None;
    }
    let val = eval_expr(plan, val_expr, &[], eval_slot).ok()?;
    if val.is_null() {
      return None;
    }
    match target_slot {
      Some(prev) if prev != slot_idx => return None,
      Some(_) => {}
      None => target_slot = Some(slot_idx),
    }
    val_li.push(val);
  }
  target_slot.map(|s| (s, val_li))
}

fn collect_scan_context_pred(
  plan: &PlanRef<'_>,
  scan_id: PlanId,
  scan_filter: Option<ExprId>,
  meta: &TableMeta,
  projection: &[ColId],
  slot: &SlotValue,
) -> ScanPredContext {
  let mut frames: Vec<(Vec<ExprId>, usize)> = Vec::new();
  let mut direct_pred_li = Vec::new();
  if let Some(f) = scan_filter {
    frames.push((vec![f], 0));
    direct_pred_li.push(f);
  }
  let mut cur = scan_id;
  let mut cur_offset = 0usize;
  let mut crossed_join = false;
  while let Some(parent_id) = unique_plan_parent(plan, cur) {
    match plan.node(parent_id) {
      Some(PlanNode::Filter { pred, .. }) => {
        if cur == scan_id {
          direct_pred_li.push(*pred);
        }
        frames.push((vec![*pred], cur_offset));
        cur = parent_id;
      }
      Some(PlanNode::Join(join))
        if matches!(join.kind, AstJoinKind::Inner | AstJoinKind::Cross)
          && !matches!(plan.node(join.right), Some(PlanNode::Lateral { .. })) =>
      {
        if join.right == cur {
          let Some(left_len) = plan_node_width(plan, join.left) else {
            break;
          };
          cur_offset = cur_offset.saturating_add(left_len);
        }
        if let Some(on) = join.on {
          frames.push((vec![on], cur_offset));
        }
        crossed_join = true;
        cur = parent_id;
      }
      _ => break,
    }
  }
  let top_offset = cur_offset;
  let scan_width = projection.len();
  let mut const_map: HashMap<usize, OwnedDatum> = HashMap::new();
  let mut eq_pairs: Vec<(usize, usize)> = Vec::new();
  let mut top_ranges: Vec<(usize, BinaryOp, OwnedDatum)> = Vec::new();
  let mut top_in_li: Vec<(usize, Vec<OwnedDatum>)> = Vec::new();

  for (root_li, offset_at_node) in frames {
    let shift = top_offset.saturating_sub(offset_at_node);
    for expr in collect_conjunct_li(&plan.expr, &root_li) {
      if matches!(plan.expr.node(expr), Some(ExprNode::Or(..))) {
        if let Some((slot_idx, vals)) = collect_single_col_or_eq(plan, expr, shift, slot) {
          top_in_li.push((slot_idx, vals));
        }
        continue;
      }
      let Some(ExprNode::Binary { op, left, right }) = plan.expr.node(expr) else {
        continue;
      };
      if *op == BinaryOp::Eq
        && let Some((ls, lt)) = unwrap_same_family_slot(plan, *left)
        && let Some((rs, rt)) = unwrap_same_family_slot(plan, *right)
        && same_type_family(lt, rt)
      {
        let a = ls + shift;
        let b = rs + shift;
        if a != b {
          eq_pairs.push((a, b));
        }
        continue;
      }
      let (norm_op, s_opt, val_expr) = if let Some((s, _)) = unwrap_same_family_slot(plan, *left) {
        (*op, Some(s + shift), *right)
      } else if let Some((s, _)) = unwrap_same_family_slot(plan, *right) {
        (flip_range_op(*op), Some(s + shift), *left)
      } else {
        (BinaryOp::Eq, None, *left)
      };
      let Some(target_slot) = s_opt else {
        continue;
      };
      if !matches!(
        norm_op,
        BinaryOp::Eq | BinaryOp::Ge | BinaryOp::Gt | BinaryOp::Le | BinaryOp::Lt
      ) || expr_has_column(&plan.expr, val_expr)
      {
        continue;
      }
      let Ok(val) = eval_expr(plan, val_expr, &[], slot) else {
        continue;
      };
      if val.is_null() {
        continue;
      }
      if norm_op == BinaryOp::Eq {
        const_map.entry(target_slot).or_insert(val);
      } else {
        top_ranges.push((target_slot, norm_op, val));
      }
    }
  }

  let mut changed = true;
  while changed {
    changed = false;
    for &(a, b) in &eq_pairs {
      if !const_map.contains_key(&a)
        && let Some(v) = const_map.get(&b).cloned()
      {
        const_map.insert(a, v);
        changed = true;
      }
      if !const_map.contains_key(&b)
        && let Some(v) = const_map.get(&a).cloned()
      {
        const_map.insert(b, v);
        changed = true;
      }
    }
  }

  let map_local = |top_slot: usize| -> Option<ColId> {
    let local = top_slot.checked_sub(top_offset)?;
    if local >= scan_width {
      return None;
    }
    resolve_col_id(local as u32, meta, Some(projection))
  };

  let mut eq_li = Vec::new();
  for (s, val) in const_map {
    if let Some(cid) = map_local(s)
      && !eq_li.iter().any(|(existing, _)| *existing == cid)
    {
      eq_li.push((cid, val));
    }
  }
  let mut range_li = Vec::new();
  for (s, op, val) in top_ranges {
    if let Some(cid) = map_local(s) {
      range_li.push((cid, op, val));
    }
  }
  let mut in_eq_li = Vec::new();
  for (s, vals) in top_in_li {
    if let Some(cid) = map_local(s) {
      in_eq_li.push((cid, vals));
    }
  }

  ScanPredContext {
    eq_li,
    range_li,
    in_eq_li,
    direct_pred_li,
    crossed_join,
  }
}

fn eval_const_text(plan: &PlanRef<'_>, expr: ExprId, slot: &SlotValue) -> Option<String> {
  if expr_has_column(&plan.expr, expr) {
    return None;
  }
  let datum = eval_expr(plan, expr, &[], slot).ok()?;
  match datum {
    OwnedDatum::Text(s) => Some(s.as_str().to_owned()),
    _ => None,
  }
}

fn active_col_at(meta: &TableMeta, slot_idx: u32) -> Option<ColId> {
  meta
    .column_li
    .iter()
    .filter(|col| !col.dropped)
    .nth(slot_idx as usize)
    .map(|col| col.col_id)
}

fn resolve_col_id(slot_idx: u32, meta: &TableMeta, projection: Option<&[ColId]>) -> Option<ColId> {
  match projection {
    Some(proj) => proj.get(slot_idx as usize).copied(),
    None => active_col_at(meta, slot_idx),
  }
}

fn unwrap_same_family_col(
  plan: &PlanRef<'_>,
  mut expr: ExprId,
  meta: &TableMeta,
  projection: Option<&[ColId]>,
) -> Option<ColId> {
  while let Some(node) = plan.expr.node(expr) {
    match node {
      ExprNode::Column(slot) => return resolve_col_id(*slot, meta, projection),
      ExprNode::Cast { arg, to } => {
        let from_ty = plan.expr_ty(*arg).sql_type;
        let same_int = matches!(
          from_ty,
          SqlType::Int2 | SqlType::Int4 | SqlType::Int8 | SqlType::Int128
        ) && matches!(
          to,
          SqlType::Int2 | SqlType::Int4 | SqlType::Int8 | SqlType::Int128
        );
        let same_text = matches!(from_ty, SqlType::Text | SqlType::Varchar | SqlType::Char)
          && matches!(to, SqlType::Text | SqlType::Varchar | SqlType::Char);
        if same_int || same_text {
          expr = *arg;
        } else {
          return None;
        }
      }
      _ => return None,
    }
  }
  None
}

const MAX_POINT_GET_KEY_CNT: usize = 1024;

fn collect_disjunct_li(ir: &ExprIr<'_>, expr: ExprId) -> Vec<ExprId> {
  let mut out = Vec::new();
  let mut stack = vec![expr];
  while let Some(id) = stack.pop() {
    match ir.node(id) {
      Some(ExprNode::Or(left, right)) => {
        stack.push(*right);
        stack.push(*left);
      }
      Some(_) => out.push(id),
      None => {}
    }
  }
  out
}

struct PkBranchCtx<'a> {
  plan: &'a PlanRef<'a>,
  meta: &'a TableMeta,
  projection: Option<&'a [ColId]>,
  slot: &'a SlotValue,
  pk_li: &'a [ColId],
}

fn collect_pk_handle_branches(
  ctx: &PkBranchCtx<'_>,
  pred_li: &[ExprId],
  prefix_eq_li: &[(ColId, OwnedDatum)],
  out_li: &mut Vec<Handle>,
) -> bool {
  let PkBranchCtx {
    plan,
    meta,
    projection,
    slot,
    pk_li,
  } = *ctx;
  let mut eq_li = prefix_eq_li.to_vec();
  let mut or_li = Vec::new();
  for expr in collect_conjunct_li(&plan.expr, pred_li) {
    if matches!(plan.expr.node(expr), Some(ExprNode::Or(..))) {
      or_li.push(expr);
      continue;
    }
    let Some(ExprNode::Binary {
      op: BinaryOp::Eq,
      left,
      right,
    }) = plan.expr.node(expr)
    else {
      continue;
    };
    let (cid, val_expr) = if let Some(cid) = unwrap_same_family_col(plan, *left, meta, projection) {
      (cid, *right)
    } else if let Some(cid) = unwrap_same_family_col(plan, *right, meta, projection) {
      (cid, *left)
    } else {
      continue;
    };
    if !pk_li.contains(&cid)
      || eq_li.iter().any(|(existing, _)| *existing == cid)
      || expr_has_column(&plan.expr, val_expr)
    {
      continue;
    }
    let Ok(val) = eval_expr(plan, val_expr, &[], slot) else {
      continue;
    };
    if !val.is_null() {
      eq_li.push((cid, val));
    }
  }
  if pk_li
    .iter()
    .all(|pk| eq_li.iter().any(|(cid, _)| cid == pk))
  {
    if out_li.len() >= MAX_POINT_GET_KEY_CNT {
      return false;
    }
    let Some(handle) = encode_pk_handle(meta, &eq_li) else {
      return false;
    };
    out_li.push(handle);
    return true;
  }
  for or_expr in or_li {
    let branch_li = collect_disjunct_li(&plan.expr, or_expr);
    let mut local_li = Vec::with_capacity(branch_li.len());
    let mut ok = !branch_li.is_empty();
    for branch in branch_li {
      if !collect_pk_handle_branches(ctx, &[branch], &eq_li, &mut local_li)
        || out_li.len().saturating_add(local_li.len()) > MAX_POINT_GET_KEY_CNT
      {
        ok = false;
        break;
      }
    }
    if ok {
      out_li.extend(local_li);
      return true;
    }
  }
  false
}

/// Extracts exact single-column or composite primary-key [`Handle`]s from `AND`/`OR` PK equalities.
pub(crate) fn extract_pk_point_handle_li(
  plan: &PlanRef<'_>,
  pred_li: &[ExprId],
  meta: &TableMeta,
  projection: Option<&[ColId]>,
  slot: &SlotValue,
) -> Option<Vec<Handle>> {
  extract_pk_point_handle_li_with_prefix(plan, pred_li, meta, projection, slot, &[])
}

fn extract_pk_point_handle_li_with_prefix(
  plan: &PlanRef<'_>,
  pred_li: &[ExprId],
  meta: &TableMeta,
  projection: Option<&[ColId]>,
  slot: &SlotValue,
  prefix_eq_li: &[(ColId, OwnedDatum)],
) -> Option<Vec<Handle>> {
  let pk_li = pk_col_li(meta)?;
  let ctx = PkBranchCtx {
    plan,
    meta,
    projection,
    slot,
    pk_li,
  };
  let filtered_prefix: Vec<(ColId, OwnedDatum)> = prefix_eq_li
    .iter()
    .filter(|(cid, _)| pk_li.contains(cid))
    .cloned()
    .collect();
  let mut handle_li = Vec::new();
  if !collect_pk_handle_branches(&ctx, pred_li, &filtered_prefix, &mut handle_li)
    || handle_li.is_empty()
  {
    return None;
  }
  if handle_li.len() > 1 {
    let mut seen = HashSet::with_capacity(handle_li.len());
    handle_li.retain(|handle| seen.insert(handle.clone()));
  }
  Some(handle_li)
}

fn datum_to_i64(val: &OwnedDatum) -> Option<i64> {
  match val {
    OwnedDatum::Int2(v) => Some(i64::from(*v)),
    OwnedDatum::Int4(v) => Some(i64::from(*v)),
    OwnedDatum::Int8(v) => Some(*v),
    _ => None,
  }
}

fn node_consumer_li(plan: &PlanRef<'_>, target: PlanId) -> Vec<PlanId> {
  let mut out = Vec::new();
  for (idx, node) in plan.node_li.iter().enumerate() {
    let uses = match node {
      PlanNode::Filter { input, .. }
      | PlanNode::Project { input, .. }
      | PlanNode::Sort { input, .. }
      | PlanNode::Limit { input, .. }
      | PlanNode::Distinct { input, .. }
      | PlanNode::Lateral { input, .. }
      | PlanNode::CteRef(input) => *input == target,
      PlanNode::Aggregate(agg) => agg.input == target,
      PlanNode::Window(win) => win.input == target,
      PlanNode::Join(join) => join.left == target || join.right == target,
      PlanNode::SetOp { left, right, .. } => *left == target || *right == target,
      _ => false,
    };
    if uses && let Ok(idx_u32) = u32::try_from(idx) {
      out.push(PlanId(idx_u32));
    }
  }
  out
}

struct ScanHintCtx<'a> {
  plan: &'a PlanRef<'a>,
  scan_id: PlanId,
  pred_ctx: &'a ScanPredContext,
  meta: &'a TableMeta,
  projection: &'a [ColId],
  slot: &'a SlotValue,
}

type IndexScore = (usize, bool, bool);
type DmlIndexScore = (usize, bool);

fn resolve_scan_order_limit(
  ctx: &ScanHintCtx<'_>,
  key_cols: &[ColId],
  fixed_prefix_len: usize,
) -> (bool, Option<u32>, bool) {
  let ScanHintCtx {
    plan,
    scan_id,
    pred_ctx,
    meta,
    projection,
    slot,
  } = *ctx;
  let mut slot_map: Vec<Option<usize>> = (0..projection.len()).map(Some).collect();
  let mut cur = scan_id;
  let mut sort_matched: Option<bool> = None;
  let mut has_unmatched_sort = false;
  let mut limit_val: Option<u32> = None;

  loop {
    let consumer_li = node_consumer_li(plan, cur);
    let [next_id] = consumer_li.as_slice() else {
      break;
    };
    match plan.node(*next_id) {
      Some(PlanNode::Filter { .. }) => {
        cur = *next_id;
      }
      Some(PlanNode::Project { item_li, .. }) => {
        let Some(slice) = plan
          .project_item_li
          .get(item_li.start as usize..item_li.end as usize)
        else {
          break;
        };
        let mut next_map = Vec::with_capacity(slice.len());
        for item in slice {
          let mapped = unwrap_same_family_slot(plan, item.expr)
            .and_then(|(s, _)| slot_map.get(s).copied().flatten());
          next_map.push(mapped);
        }
        slot_map = next_map;
        cur = *next_id;
      }
      Some(PlanNode::Sort { key_li, .. }) => {
        let Some(slice) = plan
          .sort_key_li
          .get(key_li.start as usize..key_li.end as usize)
        else {
          has_unmatched_sort = true;
          break;
        };
        let mut dir_opt: Option<bool> = None;
        let mut expected_idx = fixed_prefix_len;
        let mut ok = !slice.is_empty();
        for key in slice {
          let Some(raw_slot) = unwrap_same_family_slot(plan, key.expr).map(|(s, _)| s) else {
            ok = false;
            break;
          };
          let Some(scan_slot) = slot_map.get(raw_slot).copied().flatten() else {
            ok = false;
            break;
          };
          let Some(&cid) = projection.get(scan_slot) else {
            ok = false;
            break;
          };
          if key_cols[..fixed_prefix_len].contains(&cid) {
            continue;
          }
          if key_cols.get(expected_idx) != Some(&cid) {
            ok = false;
            break;
          }
          let Some(col_meta) = meta.column(cid) else {
            ok = false;
            break;
          };
          let is_non_null = col_meta.not_null
            || pred_ctx.eq_li.iter().any(|(c, _)| *c == cid)
            || pred_ctx.range_li.iter().any(|(c, ..)| *c == cid);
          if !is_non_null || !index_key_order_preserving(col_meta.pg_type) {
            ok = false;
            break;
          }
          let key_desc = key.dir == SortDir::Desc;
          match dir_opt {
            Some(prev) if prev != key_desc => {
              ok = false;
              break;
            }
            Some(_) => {}
            None => dir_opt = Some(key_desc),
          }
          expected_idx = expected_idx.saturating_add(1);
        }
        if ok {
          sort_matched = Some(dir_opt.unwrap_or(false));
        } else {
          has_unmatched_sort = true;
        }
        cur = *next_id;
      }
      Some(PlanNode::Limit { limit, offset, .. }) => {
        if let Some(lim_expr) = limit
          && let Ok(val) = eval_expr(plan, *lim_expr, &[], slot)
          && let Some(lim_i64) = datum_to_i64(&val)
          && lim_i64 >= 0
        {
          let off_i64 = match offset {
            Some(off_expr) => eval_expr(plan, *off_expr, &[], slot)
              .ok()
              .and_then(|v| datum_to_i64(&v))
              .unwrap_or(-1),
            None => 0,
          };
          if off_i64 >= 0
            && let Ok(total) = u32::try_from(lim_i64.saturating_add(off_i64))
          {
            limit_val = Some(total.max(1));
          }
        }
        break;
      }
      _ => break,
    }
  }
  if has_unmatched_sort {
    return (false, None, false);
  }
  let reverse = sort_matched.unwrap_or(false);
  let matches_sort = sort_matched.is_some();
  (reverse, limit_val, matches_sort)
}

struct CompositeBounds {
  eq_prefix_len: usize,
  has_range: bool,
  all_bounds_exact: bool,
  upper_only_nullable: bool,
  start: Option<Vec<u8>>,
  stop: Option<Vec<u8>>,
  range_li: TableRangeLi,
}

fn build_composite_key_bounds(
  base_prefix: &[u8],
  key_cols: &[ColId],
  meta: &TableMeta,
  pred_ctx: &ScanPredContext,
  is_pk: bool,
) -> CompositeBounds {
  let mut prefix = IndexKeyBuf::from_slice(base_prefix);
  let mut eq_prefix_len = 0usize;
  let mut all_bounds_exact = true;
  for &cid in key_cols {
    let Some((_, val)) = pred_ctx.eq_li.iter().find(|(c, _)| *c == cid) else {
      break;
    };
    let col_ty = meta.column(cid).map_or(SqlType::Unknown, |c| c.pg_type);
    if encode_pk_col_bytes(val, col_ty, &mut prefix).is_some() {
      eq_prefix_len += 1;
    } else {
      all_bounds_exact = false;
      break;
    }
  }
  if eq_prefix_len == key_cols.len() {
    let start = Some(prefix.to_vec());
    let stop = if is_pk {
      let mut s = prefix.to_vec();
      s.push(0);
      Some(s)
    } else {
      prefix_next(&prefix)
    };
    return CompositeBounds {
      eq_prefix_len,
      has_range: false,
      all_bounds_exact,
      upper_only_nullable: false,
      start,
      stop,
      range_li: Vec::new(),
    };
  }
  let next_cid = key_cols[eq_prefix_len];
  let next_ty = meta
    .column(next_cid)
    .map_or(SqlType::Unknown, |c| c.pg_type);
  let mut local_start: Option<Vec<u8>> = None;
  let mut local_stop: Option<Vec<u8>> = None;
  let mut has_range = false;
  for (cid, op, val) in &pred_ctx.range_li {
    if *cid != next_cid {
      continue;
    }
    if !index_key_order_preserving(next_ty) {
      all_bounds_exact = false;
      continue;
    }
    let mut col_buf = prefix.clone();
    if encode_pk_col_bytes(val, next_ty, &mut col_buf).is_none() {
      all_bounds_exact = false;
      continue;
    }
    has_range = true;
    match op {
      BinaryOp::Ge => {
        let b = col_buf.to_vec();
        if local_start.as_ref().is_none_or(|prev| b > *prev) {
          local_start = Some(b);
        }
      }
      BinaryOp::Gt => {
        if let Some(b) = prefix_next(&col_buf) {
          if local_start.as_ref().is_none_or(|prev| b > *prev) {
            local_start = Some(b);
          }
        } else {
          all_bounds_exact = false;
        }
      }
      BinaryOp::Lt => {
        let b = col_buf.to_vec();
        if local_stop.as_ref().is_none_or(|prev| b < *prev) {
          local_stop = Some(b);
        }
      }
      BinaryOp::Le => {
        if let Some(b) = prefix_next(&col_buf) {
          if local_stop.as_ref().is_none_or(|prev| b < *prev) {
            local_stop = Some(b);
          }
        } else {
          all_bounds_exact = false;
        }
      }
      _ => {}
    }
  }

  let mut multi_li: TableRangeLi = Vec::new();
  if !has_range && let Some((_, val_li)) = pred_ctx.in_eq_li.iter().find(|(c, _)| *c == next_cid) {
    let last_col = eq_prefix_len + 1 == key_cols.len();
    for val in val_li {
      let mut k = prefix.clone();
      if encode_pk_col_bytes(val, next_ty, &mut k).is_none() {
        multi_li.clear();
        all_bounds_exact = false;
        break;
      }
      let start_b = k.to_vec();
      let stop_b = if is_pk && last_col {
        let mut s = start_b.clone();
        s.push(0);
        Some(s)
      } else {
        prefix_next(&start_b)
      };
      multi_li.push((Some(start_b), stop_b));
    }
    if !multi_li.is_empty() {
      multi_li.sort();
      multi_li.dedup();
      has_range = true;
    }
  }

  let upper_only_nullable = local_start.is_none()
    && local_stop.is_some()
    && meta.column(next_cid).is_none_or(|c| !c.not_null);
  let prefix_start = (!prefix.is_empty()).then(|| prefix.to_vec());
  let prefix_stop = if prefix.is_empty() {
    None
  } else {
    prefix_next(&prefix)
  };
  let start = match (prefix_start, local_start) {
    (Some(p), Some(l)) => Some(p.max(l)),
    (Some(p), None) => Some(p),
    (None, l) => l,
  };
  let stop = match (prefix_stop, local_stop) {
    (Some(p), Some(l)) => Some(p.min(l)),
    (Some(p), None) => Some(p),
    (None, l) => l,
  };
  CompositeBounds {
    eq_prefix_len,
    has_range,
    all_bounds_exact,
    upper_only_nullable,
    start,
    stop,
    range_li: multi_li,
  }
}

fn conjuncts_all_covered_by_key(
  ctx: &ScanHintCtx<'_>,
  key_cols: &[ColId],
  covered_len: usize,
  has_or_eq: bool,
) -> bool {
  let ScanHintCtx {
    plan,
    pred_ctx,
    meta,
    projection,
    ..
  } = *ctx;
  for conjunct in collect_conjunct_li(&plan.expr, &pred_ctx.direct_pred_li) {
    if has_or_eq
      && matches!(plan.expr.node(conjunct), Some(ExprNode::Or(..)))
      && let Some((s, _)) = collect_single_col_or_eq(plan, conjunct, 0, &SlotValue::default())
      && let Some(cid) = resolve_col_id(s as u32, meta, Some(projection))
      && key_cols[..covered_len].contains(&cid)
    {
      continue;
    }
    let Some(ExprNode::Binary { op, left, right }) = plan.expr.node(conjunct) else {
      return false;
    };
    if !matches!(
      op,
      BinaryOp::Eq | BinaryOp::Ge | BinaryOp::Gt | BinaryOp::Le | BinaryOp::Lt
    ) {
      return false;
    }
    let cid = if let Some((s, _)) = unwrap_same_family_slot(plan, *left)
      && !expr_has_column(&plan.expr, *right)
    {
      resolve_col_id(s as u32, meta, Some(projection))
    } else if let Some((s, _)) = unwrap_same_family_slot(plan, *right)
      && !expr_has_column(&plan.expr, *left)
    {
      resolve_col_id(s as u32, meta, Some(projection))
    } else {
      None
    };
    let Some(cid) = cid else {
      return false;
    };
    if !key_cols[..covered_len].contains(&cid) {
      return false;
    }
  }
  true
}

fn extract_single_pk_bounds(
  meta: &TableMeta,
  pk_col: ColId,
  pred_ctx: &ScanPredContext,
) -> CompositeBounds {
  let Some(pk_meta) = meta.column(pk_col) else {
    return CompositeBounds {
      eq_prefix_len: 0,
      has_range: false,
      all_bounds_exact: false,
      upper_only_nullable: false,
      start: None,
      stop: None,
      range_li: Vec::new(),
    };
  };
  let is_int_pk = matches!(
    pk_meta.pg_type,
    SqlType::Int2 | SqlType::Int4 | SqlType::Int8
  );
  let is_text_pk = matches!(
    pk_meta.pg_type,
    SqlType::Text | SqlType::Varchar | SqlType::Char
  );
  let mut start: Option<Vec<u8>> = None;
  let mut stop: Option<Vec<u8>> = None;
  let mut all_bounds_exact = true;
  let mut has_range = false;
  let mut eq_prefix_len = 0usize;

  if let Some((_, val)) = pred_ctx.eq_li.iter().find(|(c, _)| *c == pk_col) {
    let h = handle_of(val).encode_handle();
    let mut s = h.clone();
    s.push(0);
    eq_prefix_len = 1;
    start = Some(h);
    stop = Some(s);
  }
  for (cid, op, val) in &pred_ctx.range_li {
    if *cid != pk_col {
      continue;
    }
    if is_int_pk && let Some(num) = datum_to_i64(val) {
      has_range = true;
      match op {
        BinaryOp::Ge => {
          let bound = Handle::Int(num).encode_handle();
          if start.as_ref().is_none_or(|prev| bound > *prev) {
            start = Some(bound);
          }
        }
        BinaryOp::Gt => {
          if let Some(next) = num.checked_add(1) {
            let bound = Handle::Int(next).encode_handle();
            if start.as_ref().is_none_or(|prev| bound > *prev) {
              start = Some(bound);
            }
          } else {
            all_bounds_exact = false;
          }
        }
        BinaryOp::Lt => {
          let bound = Handle::Int(num).encode_handle();
          if stop.as_ref().is_none_or(|prev| bound < *prev) {
            stop = Some(bound);
          }
        }
        BinaryOp::Le => {
          if let Some(next) = num.checked_add(1) {
            let bound = Handle::Int(next).encode_handle();
            if stop.as_ref().is_none_or(|prev| bound < *prev) {
              stop = Some(bound);
            }
          } else {
            all_bounds_exact = false;
          }
        }
        _ => all_bounds_exact = false,
      }
      continue;
    }
    if is_text_pk
      && let OwnedDatum::Text(text) = val
      && text.len() >= 4
      && !text.as_bytes().contains(&0)
      && matches!(op, BinaryOp::Ge | BinaryOp::Gt)
    {
      has_range = true;
      let bound = handle_of(val).encode_handle();
      if start.as_ref().is_none_or(|prev| bound > *prev) {
        start = Some(bound);
      }
      if *op == BinaryOp::Gt {
        all_bounds_exact = false;
      }
      continue;
    }
    all_bounds_exact = false;
  }
  let mut range_li: TableRangeLi = Vec::new();
  if eq_prefix_len == 0
    && !has_range
    && let Some((_, val_li)) = pred_ctx.in_eq_li.iter().find(|(c, _)| *c == pk_col)
  {
    for val in val_li {
      let h = handle_of(val).encode_handle();
      let mut s = h.clone();
      s.push(0);
      range_li.push((Some(h), Some(s)));
    }
    range_li.sort();
    range_li.dedup();
    has_range = !range_li.is_empty();
  }
  CompositeBounds {
    eq_prefix_len,
    has_range,
    all_bounds_exact,
    upper_only_nullable: false,
    start,
    stop,
    range_li,
  }
}

fn extract_pk_range_and_limit_ctx(ctx: &ScanHintCtx<'_>) -> RangeLimitHint {
  let Some(pk_cols) = pk_col_li(ctx.meta) else {
    let limit = if !ctx.pred_ctx.crossed_join && ctx.pred_ctx.direct_pred_li.is_empty() {
      resolve_scan_order_limit(ctx, &[], 0).1
    } else {
      None
    };
    return RangeLimitHint {
      limit,
      ..RangeLimitHint::default()
    };
  };
  let mut bounds = if let [single_pk] = pk_cols {
    extract_single_pk_bounds(ctx.meta, *single_pk, ctx.pred_ctx)
  } else {
    build_composite_key_bounds(&[], pk_cols, ctx.meta, ctx.pred_ctx, true)
  };
  if bounds.eq_prefix_len == 0
    && !bounds.has_range
    && bounds.range_li.is_empty()
    && let Some(range_li) = extract_or_pk_range_li(
      &OrRangeCtx {
        target: PredTarget {
          plan: ctx.plan,
          meta: ctx.meta,
          projection: Some(ctx.projection),
          slot: ctx.slot,
        },
        pk_cols,
        base_ctx: ctx.pred_ctx,
      },
      &ctx.pred_ctx.direct_pred_li,
    )
  {
    bounds.range_li = range_li;
    bounds.has_range = true;
    bounds.all_bounds_exact = false;
  }
  let covered_len = (bounds.eq_prefix_len + usize::from(bounds.has_range)).min(pk_cols.len());
  let all_exact = bounds.all_bounds_exact
    && conjuncts_all_covered_by_key(ctx, pk_cols, covered_len, !bounds.range_li.is_empty());
  let (reverse, limit_opt, matches_sort) =
    if !ctx.pred_ctx.crossed_join && bounds.range_li.len() <= 1 {
      resolve_scan_order_limit(ctx, pk_cols, bounds.eq_prefix_len.min(pk_cols.len()))
    } else {
      (false, None, false)
    };
  let limit = if all_exact { limit_opt } else { None };
  RangeLimitHint {
    start: bounds.start,
    stop: bounds.stop,
    range_li: bounds.range_li,
    limit,
    reverse,
    eq_prefix_len: bounds.eq_prefix_len,
    has_range: bounds.has_range,
    matches_sort,
  }
}

fn build_index_lookup_hint(ctx: &ScanHintCtx<'_>, index: &IndexMeta) -> Option<SecondaryIndexPick> {
  let base_prefix = index_prefix(ctx.meta.phys_table_id, index.index_id, ctx.meta.scope_id).ok()?;
  let bounds = build_composite_key_bounds(
    &base_prefix,
    &index.key_col_li,
    ctx.meta,
    ctx.pred_ctx,
    false,
  );
  let covered_len =
    (bounds.eq_prefix_len + usize::from(bounds.has_range)).min(index.key_col_li.len());
  let all_exact = bounds.all_bounds_exact
    && !bounds.upper_only_nullable
    && bounds.range_li.is_empty()
    && conjuncts_all_covered_by_key(ctx, &index.key_col_li, covered_len, false);
  let (reverse, limit_opt, _matches_sort) =
    if !ctx.pred_ctx.crossed_join && bounds.range_li.is_empty() {
      resolve_scan_order_limit(
        ctx,
        &index.key_col_li,
        bounds.eq_prefix_len.min(index.key_col_li.len()),
      )
    } else {
      (false, None, false)
    };
  Some(SecondaryIndexPick {
    index: index.clone(),
    start: bounds.start.unwrap_or(base_prefix),
    stop: bounds.stop.unwrap_or_default(),
    reverse,
    limit: if all_exact { limit_opt } else { None },
  })
}

fn select_best_secondary_index(
  ctx: &ScanHintCtx<'_>,
  pk_hint: &RangeLimitHint,
) -> Option<SecondaryIndexPick> {
  let pk_score = (
    pk_hint.eq_prefix_len,
    pk_hint.has_range,
    pk_hint.matches_sort,
  );
  let mut best: Option<(IndexScore, SecondaryIndexPick)> = None;
  for index in &ctx.meta.index_li {
    if !is_plain_btree_index(index) {
      continue;
    }
    let Ok(base_prefix) = index_prefix(ctx.meta.phys_table_id, index.index_id, ctx.meta.scope_id)
    else {
      continue;
    };
    let bounds = build_composite_key_bounds(
      &base_prefix,
      &index.key_col_li,
      ctx.meta,
      ctx.pred_ctx,
      false,
    );
    if !bounds.range_li.is_empty() {
      continue;
    }
    let (reverse, limit_opt, matches_sort) = if !ctx.pred_ctx.crossed_join {
      resolve_scan_order_limit(
        ctx,
        &index.key_col_li,
        bounds.eq_prefix_len.min(index.key_col_li.len()),
      )
    } else {
      (false, None, false)
    };
    let score = (bounds.eq_prefix_len, bounds.has_range, matches_sort);
    if score == (0, false, false) || score <= pk_score {
      continue;
    }
    let covered_len =
      (bounds.eq_prefix_len + usize::from(bounds.has_range)).min(index.key_col_li.len());
    let all_exact = bounds.all_bounds_exact
      && !bounds.upper_only_nullable
      && conjuncts_all_covered_by_key(ctx, &index.key_col_li, covered_len, false);
    let pick = SecondaryIndexPick {
      index: index.clone(),
      start: bounds.start.unwrap_or(base_prefix),
      stop: bounds.stop.unwrap_or_default(),
      reverse,
      limit: if all_exact { limit_opt } else { None },
    };
    if best
      .as_ref()
      .is_none_or(|(best_score, _)| score > *best_score)
    {
      best = Some((score, pick));
    }
  }
  best.map(|(_, pick)| pick)
}

struct PredTarget<'a> {
  plan: &'a PlanRef<'a>,
  meta: &'a TableMeta,
  projection: Option<&'a [ColId]>,
  slot: &'a SlotValue,
}

struct OrRangeCtx<'a> {
  target: PredTarget<'a>,
  pk_cols: &'a [ColId],
  base_ctx: &'a ScanPredContext,
}

fn merge_key_range_li(mut range_li: TableRangeLi) -> TableRangeLi {
  range_li.retain(|(start, stop)| match (start, stop) {
    (Some(s), Some(e)) => s < e,
    _ => true,
  });
  range_li.sort_by(|(sa, ea), (sb, eb)| {
    sa.cmp(sb).then_with(|| match (ea, eb) {
      (None, None) => Ordering::Equal,
      (None, Some(_)) => Ordering::Greater,
      (Some(_), None) => Ordering::Less,
      (Some(a), Some(b)) => a.cmp(b),
    })
  });
  let mut merged: TableRangeLi = Vec::with_capacity(range_li.len());
  for (start, stop) in range_li {
    if let Some((_, prev_stop)) = merged.last_mut() {
      let overlap = match (prev_stop.as_ref(), start.as_ref()) {
        (None, _) | (Some(_), None) => true,
        (Some(ps), Some(s)) => s.as_slice() <= ps.as_slice(),
      };
      if overlap {
        *prev_stop = match (prev_stop.take(), stop) {
          (None, _) | (_, None) => None,
          (Some(ps), Some(e)) => Some(if ps >= e { ps } else { e }),
        };
        continue;
      }
    }
    merged.push((start, stop));
  }
  merged
}

fn collect_binary_preds_into(
  target: &PredTarget<'_>,
  root_expr: ExprId,
  eq_li: &mut Vec<(ColId, OwnedDatum)>,
  range_li: &mut Vec<(ColId, BinaryOp, OwnedDatum)>,
) -> bool {
  let PredTarget {
    plan,
    meta,
    projection,
    slot,
  } = *target;
  for expr in collect_conjunct_li(&plan.expr, &[root_expr]) {
    let Some(ExprNode::Binary { op, left, right }) = plan.expr.node(expr) else {
      continue;
    };
    let (norm_op, cid, val_expr) =
      if let Some(cid) = unwrap_same_family_col(plan, *left, meta, projection) {
        (*op, cid, *right)
      } else if let Some(cid) = unwrap_same_family_col(plan, *right, meta, projection) {
        (flip_range_op(*op), cid, *left)
      } else {
        continue;
      };
    if !matches!(
      norm_op,
      BinaryOp::Eq | BinaryOp::Ge | BinaryOp::Gt | BinaryOp::Le | BinaryOp::Lt
    ) || expr_has_column(&plan.expr, val_expr)
    {
      continue;
    }
    let Ok(val) = eval_expr(plan, val_expr, &[], slot) else {
      continue;
    };
    if val.is_null() {
      return false;
    }
    if norm_op == BinaryOp::Eq {
      if !eq_li.iter().any(|(existing, _)| *existing == cid) {
        eq_li.push((cid, val));
      }
    } else {
      range_li.push((cid, norm_op, val));
    }
  }
  true
}

fn extract_or_pk_range_li(ctx: &OrRangeCtx<'_>, pred_li: &[ExprId]) -> Option<TableRangeLi> {
  for expr in collect_conjunct_li(&ctx.target.plan.expr, pred_li) {
    let Some(ExprNode::Or(..)) = ctx.target.plan.expr.node(expr) else {
      continue;
    };
    let branch_li = collect_disjunct_li(&ctx.target.plan.expr, expr);
    if branch_li.is_empty() {
      continue;
    }
    let mut raw_ranges: TableRangeLi = Vec::with_capacity(branch_li.len());
    let mut bounded = true;
    for branch in branch_li {
      let mut eq_li = ctx.base_ctx.eq_li.clone();
      let mut range_li = ctx.base_ctx.range_li.clone();
      if !collect_binary_preds_into(&ctx.target, branch, &mut eq_li, &mut range_li) {
        // An equality/range against NULL makes this OR branch unsatisfiable.
        continue;
      }
      let branch_ctx = ScanPredContext {
        eq_li,
        range_li,
        in_eq_li: Vec::new(),
        direct_pred_li: Vec::new(),
        crossed_join: ctx.base_ctx.crossed_join,
      };
      let bounds = if let [single_pk] = ctx.pk_cols {
        extract_single_pk_bounds(ctx.target.meta, *single_pk, &branch_ctx)
      } else {
        build_composite_key_bounds(&[], ctx.pk_cols, ctx.target.meta, &branch_ctx, true)
      };
      if !bounds.range_li.is_empty() {
        raw_ranges.extend(bounds.range_li);
      } else if bounds.start.is_some() || bounds.stop.is_some() {
        raw_ranges.push((bounds.start, bounds.stop));
      } else {
        bounded = false;
        break;
      }
      if raw_ranges.len() > MAX_POINT_GET_KEY_CNT {
        bounded = false;
        break;
      }
    }
    if bounded && !raw_ranges.is_empty() {
      let merged = merge_key_range_li(raw_ranges);
      if !merged.is_empty() {
        return Some(merged);
      }
    }
  }
  None
}

fn collect_dml_pred_ctx(
  plan: &PlanRef<'_>,
  filter: ExprId,
  meta: &TableMeta,
  slot: &SlotValue,
) -> ScanPredContext {
  let mut eq_li = Vec::new();
  let mut range_li = Vec::new();
  let target = PredTarget {
    plan,
    meta,
    projection: None,
    slot,
  };
  collect_binary_preds_into(&target, filter, &mut eq_li, &mut range_li);
  ScanPredContext {
    eq_li,
    range_li,
    in_eq_li: Vec::new(),
    direct_pred_li: vec![filter],
    crossed_join: false,
  }
}

pub(crate) fn extract_dml_pk_range_li(
  plan: &PlanRef<'_>,
  filter: ExprId,
  meta: &TableMeta,
  slot: &SlotValue,
) -> Option<TableRangeLi> {
  let pk_cols = pk_col_li(meta)?;
  let pred_ctx = collect_dml_pred_ctx(plan, filter, meta, slot);
  let bounds = if let [single_pk] = pk_cols {
    extract_single_pk_bounds(meta, *single_pk, &pred_ctx)
  } else {
    build_composite_key_bounds(&[], pk_cols, meta, &pred_ctx, true)
  };
  if !bounds.range_li.is_empty() {
    let merged = merge_key_range_li(bounds.range_li);
    return (!merged.is_empty()).then_some(merged);
  }
  if bounds.start.is_some() || bounds.stop.is_some() {
    return Some(vec![(bounds.start, bounds.stop)]);
  }
  extract_or_pk_range_li(
    &OrRangeCtx {
      target: PredTarget {
        plan,
        meta,
        projection: None,
        slot,
      },
      pk_cols,
      base_ctx: &pred_ctx,
    },
    &[filter],
  )
}

pub(crate) fn select_dml_secondary_index(
  plan: &PlanRef<'_>,
  filter: ExprId,
  meta: &TableMeta,
  slot: &SlotValue,
) -> Option<DmlSecondaryIndex> {
  let pred_ctx = collect_dml_pred_ctx(plan, filter, meta, slot);
  let mut best: Option<(DmlIndexScore, DmlSecondaryIndex)> = None;
  for index in &meta.index_li {
    if !is_plain_btree_index(index) {
      continue;
    }
    let Ok(base_prefix) = index_prefix(meta.phys_table_id, index.index_id, meta.scope_id) else {
      continue;
    };
    let bounds =
      build_composite_key_bounds(&base_prefix, &index.key_col_li, meta, &pred_ctx, false);
    let score = (bounds.eq_prefix_len, bounds.has_range);
    if score == (0, false) {
      continue;
    }
    let cand = DmlSecondaryIndex {
      index: index.clone(),
      start: bounds.start.unwrap_or(base_prefix),
      stop: bounds.stop.unwrap_or_default(),
    };
    if best
      .as_ref()
      .is_none_or(|(best_score, _)| score > *best_score)
    {
      best = Some((score, cand));
    }
  }
  best.map(|(_, pick)| pick)
}

fn build_splitter_ctx(ctx: &BridgeCtx<'_>, plan: &PlanRef<'_>) -> SplitterCtx {
  let mut out = SplitterCtx::default();
  for node in plan.node_li {
    if let PlanNode::Scan(scan) = node
      && let Ok(meta) = ctx.table_meta(scan.table_id)
    {
      out.tier_policy = meta.tier_policy;
      out.index_meta = meta.index_li.first().cloned();
      break;
    }
  }
  out
}

/// Builds a snapshot [`UsageSnapshot`] merging committed usage with pending table sizes.
pub(crate) fn build_usage_snapshot(
  engine: &EngineCtx,
  tenant_id: TenantId,
  db_id: DatabaseId,
  pending_cpu_us: u64,
) -> UsageSnapshot {
  let committed = engine.committed_usage(tenant_id, db_id);
  UsageSnapshot {
    current_li: vec![UsageCounter {
      tenant_id,
      db_id,
      node_id: engine.node_id,
      // Storage growth and row counts are not measured at the RPC boundary;
      // leaving them zero avoids billing read traffic as stored bytes or
      // write traffic as row writes.
      storage_byte: 0,
      index_byte: 0,
      storage_byte_sec: 0,
      cpu_ms: (committed.sql_cpu_us + committed.tikv_cpu_us + pending_cpu_us) as f64 / 1000.0,
      active_ms: (committed.sql_cpu_us + pending_cpu_us) / 1000,
      query_cnt: committed.read_op_cnt.saturating_add(committed.write_op_cnt),
      txn_commit_cnt: 0,
      txn_rollback_cnt: 0,
      row_read_cnt: committed.read_op_cnt,
      row_write_cnt: committed.write_op_cnt,
      kv_read_byte: committed.processed_byte_cnt,
      kv_write_byte: committed.write_byte_cnt,
      last_rollup_ts: now_sec(),
    }],
    bucket_li: Vec::new(),
    table_li: Vec::new(),
  }
}

/// Resolves `table_id` inside the authenticated session's tenant & database.
pub(crate) fn table_meta_for(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  table_id: TableId,
) -> PgResult<TableMeta> {
  engine
    .dir
    .borrow()
    .table_by_id(auth.tenant_id, auth.db_id, table_id)
    .map(|table| table.meta.clone())
    .ok_or_else(|| {
      pg_error(
        SQLSTATE_UNDEFINED_TABLE,
        format!("relation with table id {} does not exist", table_id.get()),
      )
    })
}

/// Primary key or leading column used as row handle.
#[inline]
pub(crate) fn handle_col(meta: &TableMeta) -> ColId {
  let is_active = |cid: ColId| meta.column(cid).is_some_and(|col| !col.dropped);
  meta
    .constraint_li
    .iter()
    .find(|constraint| constraint.kind == ConstraintKind::PrimaryKey)
    .and_then(|constraint| constraint.col_li.first().copied())
    .filter(|cid| is_active(*cid))
    .or_else(|| {
      meta
        .constraint_li
        .iter()
        .find(|constraint| constraint.kind == ConstraintKind::Unique)
        .and_then(|constraint| constraint.col_li.first().copied())
        .filter(|cid| is_active(*cid))
    })
    .or_else(|| {
      meta
        .index_li
        .iter()
        .find(|index| index.unique)
        .and_then(|index| index.key_col_li.first().copied())
        .filter(|cid| is_active(*cid))
    })
    .or_else(|| {
      meta
        .column_li
        .iter()
        .find(|col| !col.dropped)
        .map(|col| col.col_id)
    })
    .unwrap_or_else(|| ColId::new(1))
}

/// Active primary-key columns of `meta`, if a primary key is declared.
pub(crate) fn pk_col_li(meta: &TableMeta) -> Option<&[ColId]> {
  meta
    .constraint_li
    .iter()
    .find(|constraint| constraint.kind == ConstraintKind::PrimaryKey)
    .map(|constraint| constraint.col_li.as_slice())
    .filter(|col_li| {
      !col_li.is_empty()
        && col_li
          .iter()
          .all(|cid| meta.column(*cid).is_some_and(|col| !col.dropped))
    })
}

/// Encodes a single column value into memcomparable key bytes matching `col_ty`.
pub(crate) fn encode_pk_col_bytes(
  val: &OwnedDatum,
  col_ty: SqlType,
  out: &mut IndexKeyBuf,
) -> Option<()> {
  if val.is_null() {
    return encode_key_col_into(Datum::Null, out).ok();
  }
  let raw_datum = val.as_datum();
  let coerced = match col_ty {
    SqlType::Bool => match datum_to_i64(val) {
      Some(v) => Datum::Bool(v != 0),
      None => raw_datum,
    },
    SqlType::Float4 | SqlType::Float8 => match raw_datum {
      Datum::Float4(v) => Datum::Float8(f64::from(v)),
      Datum::Int1(v) => Datum::Float8(f64::from(v)),
      Datum::Int2(v) => Datum::Float8(f64::from(v)),
      Datum::Int4(v) => Datum::Float8(f64::from(v)),
      Datum::Int8(v) => Datum::Float8(v as f64),
      _ => raw_datum,
    },
    SqlType::Uint1 | SqlType::Uint2 | SqlType::Uint4 | SqlType::Uint8 | SqlType::Oid => {
      match datum_to_i64(val) {
        Some(v) if v >= 0 => Datum::Uint8(v as u64),
        _ => raw_datum,
      }
    }
    SqlType::Date => match raw_datum {
      Datum::Int4(v) => Datum::Date(v),
      _ => raw_datum,
    },
    _ => raw_datum,
  };
  if encode_key_col_into(coerced, out).is_ok() {
    return Some(());
  }
  let text = datum_text(val)?;
  encode_key_col_into(Datum::Bytea(&text), out).ok()
}

/// Encodes the declared primary-key tuple into a storage [`Handle`], or `None` when PK-less.
pub(crate) fn encode_pk_handle(meta: &TableMeta, row: &[(ColId, OwnedDatum)]) -> Option<Handle> {
  let pk_li = pk_col_li(meta)?;
  let mut val_li: Vec<&OwnedDatum> = Vec::with_capacity(pk_li.len());
  for &cid in pk_li {
    let val = row
      .iter()
      .find(|(id, _)| *id == cid)
      .map_or(&OwnedDatum::Null, |(_, v)| v);
    if val.is_null() {
      // A NULL key part cannot form a clustered handle; let the caller use a
      // synthetic handle so NOT NULL validation reports the real error.
      return None;
    }
    val_li.push(val);
  }
  if let [single] = val_li.as_slice() {
    return Some(handle_of(single));
  }
  let mut buf = IndexKeyBuf::with_capacity(pk_li.len() * 12);
  for (&cid, &val) in pk_li.iter().zip(&val_li) {
    let col_ty = meta.column(cid).map_or(SqlType::Unknown, |col| col.pg_type);
    encode_pk_col_bytes(val, col_ty, &mut buf)?;
  }
  if buf.len() == size_of::<i64>() {
    buf.push(0xff);
  }
  Some(Handle::Common(buf.into_vec()))
}

/// Computes the storage [`Handle`] for an inserted row, allocating a synthetic id when PK-less.
pub(crate) async fn row_handle_for_insert(
  engine: &EngineCtx,
  meta: &TableMeta,
  row: &[(ColId, OwnedDatum)],
  budget: TimeoutBudget,
) -> PgResult<Handle> {
  match encode_pk_handle(meta, row) {
    Some(handle) => Ok(handle),
    None => Ok(Handle::Int(
      engine
        .alloc_row_id(meta.tenant_id, meta.db_id, budget)
        .await
        .map_err(store_diag)?,
    )),
  }
}

/// Converts a handle datum into its storage [`Handle`].
///
/// Integers keep TiKV's native `IntHandle`; every other type uses the
/// canonical order-preserving encoding from `sql/exec`, so short text and
/// non-`i64` integers sort identically to the rest of the engine.
pub(crate) fn handle_of(value: &OwnedDatum) -> Handle {
  if let Some(num) = datum_to_i64(value) {
    return Handle::Int(num);
  }
  let col_ty = value.sql_type().unwrap_or(SqlType::Unknown);
  let mut buf = IndexKeyBuf::with_capacity(16);
  if encode_pk_col_bytes(value, col_ty, &mut buf).is_some() {
    if buf.len() == size_of::<i64>() {
      buf.push(0xff);
    }
    return Handle::Common(buf.into_vec());
  }
  let mut lossy = IndexKeyBuf::with_capacity(16);
  let _ = encode_key_col_into(Datum::Null, &mut lossy);
  Handle::Common(lossy.into_vec())
}

/// Converts a row into a full [`RowImage`] ordered by `meta.column_li`.
pub(crate) fn to_row_image(meta: &TableMeta, row: &[(ColId, OwnedDatum)]) -> RowImage {
  let mut val_li = Vec::with_capacity(meta.column_li.len());
  for col in &meta.column_li {
    let val = row
      .iter()
      .find(|(id, _)| *id == col.col_id)
      .map_or(OwnedDatum::Null, |(_, v)| v.clone());
    val_li.push(val);
  }
  RowImage::new(val_li)
}

/// Applies [`RowImage`] modifications back into `(ColId, OwnedDatum)` slice order.
pub(crate) fn from_row_image(meta: &TableMeta, image: &RowImage, out: &mut [(ColId, OwnedDatum)]) {
  for (cid, val) in out.iter_mut() {
    if let Some(updated) = image.get(meta, *cid) {
      *val = updated.clone();
    }
  }
}

pub(crate) fn col_ref_li(plan: &PlanRef<'_>, range: Range<u32>) -> PgResult<Vec<ColId>> {
  plan
    .col_ref_li
    .get(range.start as usize..range.end as usize)
    .map(<[ColId]>::to_vec)
    .ok_or_else(|| internal("column reference range is out of bounds"))
}

pub(crate) fn expr_ref_li(plan: &PlanRef<'_>, range: Range<u32>) -> PgResult<Vec<ExprId>> {
  plan
    .expr_ref_li
    .get(range.start as usize..range.end as usize)
    .map(<[ExprId]>::to_vec)
    .ok_or_else(|| internal("expression range is out of bounds"))
}

pub(crate) fn assignment_li(plan: &PlanRef<'_>, range: Range<u32>) -> PgResult<Vec<Assignment>> {
  plan
    .assignment_li
    .get(range.start as usize..range.end as usize)
    .map(<[Assignment]>::to_vec)
    .ok_or_else(|| internal("assignment range is out of bounds"))
}

fn extract_col_ref_li(plan: &PlanRef<'_>, range: Range<u32>) -> Result<Vec<ColId>, ExecError> {
  plan
    .col_ref_li
    .get(range.start as usize..range.end as usize)
    .map(<[ColId]>::to_vec)
    .ok_or(ExecError::Invalid(
      "column reference range is out of bounds",
    ))
}

fn extract_expr_ref_li(plan: &PlanRef<'_>, range: Range<u32>) -> Result<Vec<ExprId>, ExecError> {
  plan
    .expr_ref_li
    .get(range.start as usize..range.end as usize)
    .map(<[ExprId]>::to_vec)
    .ok_or(ExecError::Invalid("expression range is out of bounds"))
}

const SERIES_LIMIT: usize = 1_000_000;

pub(crate) fn generate_series(arg_li: &[OwnedDatum]) -> Result<Vec<OwnedDatum>, ExecError> {
  let start = arg_li.first().map_or(0, datum_i64);
  let stop = arg_li.get(1).map_or(0, datum_i64);
  let step = arg_li.get(2).map_or(1, datum_i64);
  if step == 0 {
    return Err(ExecError::Invalid("step size cannot equal zero"));
  }
  let mut out = Vec::new();
  let mut value = start;
  while ((step > 0 && value <= stop) || (step < 0 && value >= stop)) && out.len() < SERIES_LIMIT {
    out.push(OwnedDatum::Int8(value));
    value = value.saturating_add(step);
  }
  Ok(out)
}

fn datum_i64(value: &OwnedDatum) -> i64 {
  match value {
    OwnedDatum::Int1(value) => i64::from(*value),
    OwnedDatum::Int2(value) => i64::from(*value),
    OwnedDatum::Int4(value) => i64::from(*value),
    OwnedDatum::Int8(value) => *value,
    OwnedDatum::Uint1(value) => i64::from(*value),
    OwnedDatum::Uint2(value) => i64::from(*value),
    OwnedDatum::Uint4(value) => i64::from(*value),
    OwnedDatum::Uint8(value) => i64::try_from(*value).unwrap_or(i64::MAX),
    _ => 0,
  }
}

pub(crate) fn datum_element_li(value: &OwnedDatum) -> Vec<OwnedDatum> {
  if let OwnedDatum::Array(arr) = value {
    let aref = arr.as_ref();
    return (0..aref.len())
      .map(|idx| aref.get_owned(idx).unwrap_or(OwnedDatum::Null))
      .collect();
  }
  let OwnedDatum::Text(text) = value else {
    return if value.is_null() {
      Vec::new()
    } else {
      vec![value.clone()]
    };
  };
  let raw = text.as_str();
  let Some(inner) = raw
    .strip_prefix('{')
    .and_then(|tail| tail.strip_suffix('}'))
  else {
    return vec![value.clone()];
  };
  super::util::split_top_level(inner, ',')
    .into_iter()
    .map(|part| {
      let trimmed = part.trim();
      if trimmed.eq_ignore_ascii_case("null") {
        OwnedDatum::Null
      } else {
        OwnedDatum::Text(LocalHipStr::from(super::util::unquote(trimmed)))
      }
    })
    .collect()
}

fn datum_text(value: &OwnedDatum) -> Option<Vec<u8>> {
  super::datum_text(value)
}

fn jsonb_doc(value: Option<OwnedDatum>) -> Result<Option<JsonbDoc>, ExecError> {
  match value {
    None | Some(OwnedDatum::Null) => Ok(None),
    Some(OwnedDatum::Jsonb(raw)) => {
      if JsonbRef::from_bytes(raw.as_slice()).is_some() {
        return JsonbDoc::from_raw_bytes(raw)
          .map(Some)
          .ok_or(ExecError::Invalid("corrupt jsonb value"));
      }
      JsonbDoc::from_json_bytes(raw.as_slice())
        .map(Some)
        .map_err(|_| ExecError::Invalid("malformed jsonb value"))
    }
    Some(OwnedDatum::Text(text)) => JsonbDoc::from_json_str(text.as_str())
      .map(Some)
      .map_err(|_| ExecError::Invalid("malformed jsonb text value")),
    Some(_) => Err(ExecError::Invalid(
      "jsonb set-returning function expects a jsonb argument",
    )),
  }
}

pub(crate) fn jsonb_each_col_li(
  func: TableFunc,
  value: Option<OwnedDatum>,
) -> Result<Vec<Vec<OwnedDatum>>, ExecError> {
  let Some(doc) = jsonb_doc(value)? else {
    return Ok(vec![Vec::new(), Vec::new()]);
  };
  let reader = doc.as_ref();
  let count = reader
    .object_len()
    .ok_or(ExecError::Invalid("jsonb_each expects a jsonb object"))?;
  let mut key_li = Vec::with_capacity(count);
  let mut value_li = Vec::with_capacity(count);
  for index in 0..count {
    let (key, val) = reader
      .object_pair(index)
      .ok_or(ExecError::Invalid("corrupt jsonb object"))?;
    key_li.push(OwnedDatum::Text(key.into()));
    value_li.push(if func == TableFunc::JsonbEachText {
      jsonb_val_text(val)
    } else {
      jsonb_val_owned(val)
    });
  }
  Ok(vec![key_li, value_li])
}

pub(crate) fn jsonb_array_element_li(
  func: TableFunc,
  value: Option<OwnedDatum>,
) -> Result<Vec<OwnedDatum>, ExecError> {
  let Some(doc) = jsonb_doc(value)? else {
    return Ok(Vec::new());
  };
  let reader = doc.as_ref();
  let count = reader.array_len().ok_or(ExecError::Invalid(
    "jsonb_array_elements expects a jsonb array",
  ))?;
  let mut out = Vec::with_capacity(count);
  for index in 0..count {
    let val = reader
      .get_index_usize(index)
      .ok_or(ExecError::Invalid("corrupt jsonb array"))?;
    out.push(if func == TableFunc::JsonbArrayElementsText {
      jsonb_val_text(val)
    } else {
      jsonb_val_owned(val)
    });
  }
  Ok(out)
}

pub(crate) fn jsonb_object_key_li(value: Option<OwnedDatum>) -> Result<Vec<OwnedDatum>, ExecError> {
  let Some(doc) = jsonb_doc(value)? else {
    return Ok(Vec::new());
  };
  let reader = doc.as_ref();
  let count = reader.object_len().ok_or(ExecError::Invalid(
    "jsonb_object_keys expects a jsonb object",
  ))?;
  let mut out = Vec::with_capacity(count);
  for index in 0..count {
    let (key, _) = reader
      .object_pair(index)
      .ok_or(ExecError::Invalid("corrupt jsonb object"))?;
    out.push(OwnedDatum::Text(key.into()));
  }
  Ok(out)
}

fn jsonb_val_owned(value: JsonbValRef<'_>) -> OwnedDatum {
  let mut raw = Vec::new();
  value.write_root_bin(&mut raw);
  OwnedDatum::Jsonb(raw.into())
}

fn jsonb_val_text(value: JsonbValRef<'_>) -> OwnedDatum {
  let mut raw = Vec::new();
  if value.write_text(&mut raw) {
    OwnedDatum::Text(String::from_utf8_lossy(&raw).into_owned().into())
  } else {
    OwnedDatum::Null
  }
}

fn build_explain_name_src(engine: &EngineCtx, auth: &SessionIdentity) -> ExplainNameSrc {
  let dir = engine.dir.borrow();
  let relation_li = dir
    .table_li(auth.tenant_id, auth.db_id)
    .map(|(name, table)| {
      let schema = dir
        .schema_by_id(auth.tenant_id, auth.db_id, table.meta.schema_id)
        .map_or("public", |schema| schema.name.as_str());
      (table.meta.table_id, RelationName::new(schema, name))
    })
    .collect();
  let view_li = RELATION_LI
    .iter()
    .map(|spec| (spec.oid, RelationName::new(spec.schema, spec.name)))
    .collect();
  ExplainNameSrc {
    relation_li,
    view_li,
  }
}

struct ExplainNameSrc {
  relation_li: HashMap<TableId, RelationName>,
  view_li: HashMap<u32, RelationName>,
}

impl ExplainName for ExplainNameSrc {
  fn relation(&self, table_id: TableId) -> Option<&RelationName> {
    self.relation_li.get(&table_id)
  }

  fn index_name(&self, _index_id: anydb_base::IndexId) -> Option<&str> {
    None
  }

  fn view(&self, view_id: u32) -> Option<&RelationName> {
    self.view_li.get(&view_id)
  }
}

struct AnalyzeStatSrc {
  stat: Option<NodeStat>,
  root: PlanId,
}

impl ExplainStat for AnalyzeStatSrc {
  fn node(&self, id: PlanId) -> NodeStat {
    if id == self.root {
      self.stat.unwrap_or_default()
    } else {
      NodeStat::default()
    }
  }
}

/// Computes which output slots of `scan_id` are actually referenced by its
/// enclosing filter/project/aggregate chain so unreferenced columns can be skipped
/// during `decode_row`.
fn compute_scan_used_slot_li(
  plan: &PlanRef<'_>,
  scan_id: PlanId,
  scan_width: usize,
) -> Option<Vec<usize>> {
  if plan
    .slot_li
    .iter()
    .any(|slot| matches!(slot, Slot::OuterRef(_)))
  {
    return None;
  }
  let mut used: Vec<usize> = Vec::new();
  if let Some(PlanNode::Scan(scan)) = plan.node(scan_id)
    && let Some(filter) = scan.filter
  {
    collect_expr_col(plan, filter, scan_width, &mut used);
  }
  let mut cur = scan_id;
  loop {
    let parent_id = unique_plan_parent(plan, cur)?;
    match plan.node(parent_id)? {
      PlanNode::Filter { pred, .. } => {
        collect_expr_col(plan, *pred, scan_width, &mut used);
        cur = parent_id;
      }
      PlanNode::Project { item_li, .. } => {
        let slice = plan
          .project_item_li
          .get(item_li.start as usize..item_li.end as usize)?;
        for item in slice {
          collect_expr_col(plan, item.expr, scan_width, &mut used);
        }
        break;
      }
      PlanNode::Aggregate(agg) => {
        let group_slice = plan
          .expr_ref_li
          .get(agg.group_li.start as usize..agg.group_li.end as usize)?;
        for &expr in group_slice {
          collect_expr_col(plan, expr, scan_width, &mut used);
        }
        let agg_ref_slice = plan
          .agg_ref_li
          .get(agg.agg_li.start as usize..agg.agg_li.end as usize)?;
        for &idx in agg_ref_slice {
          let item = plan.agg_item_li.get(idx as usize)?;
          if let Some(arg) = item.arg {
            collect_expr_col(plan, arg, scan_width, &mut used);
          }
          if let Some(delim) = item.delim {
            collect_expr_col(plan, delim, scan_width, &mut used);
          }
          if let Some(filter) = item.filter {
            collect_expr_col(plan, filter, scan_width, &mut used);
          }
        }
        break;
      }
      _ => return None,
    }
  }
  used.sort_unstable();
  used.dedup();
  Some(used)
}

fn unique_plan_parent(plan: &PlanRef<'_>, child: PlanId) -> Option<PlanId> {
  let mut found: Option<PlanId> = None;
  for (idx, node) in plan.node_li.iter().enumerate() {
    let uses_child = match node {
      PlanNode::Filter { input, .. }
      | PlanNode::Project { input, .. }
      | PlanNode::Limit { input, .. }
      | PlanNode::Distinct { input, .. }
      | PlanNode::Sort { input, .. }
      | PlanNode::Lateral { input, .. }
      | PlanNode::CteRef(input) => *input == child,
      PlanNode::Aggregate(agg) => agg.input == child,
      PlanNode::Window(win) => win.input == child,
      PlanNode::Join(join) => join.left == child || join.right == child,
      PlanNode::SetOp { left, right, .. } => *left == child || *right == child,
      PlanNode::Insert(ins) => ins.source_plan == Some(child),
      PlanNode::Update(upd) => plan
        .plan_ref_li
        .get(upd.from_plan_li.start as usize..upd.from_plan_li.end as usize)
        .is_some_and(|slice| slice.contains(&child)),
      PlanNode::Delete(del) => plan
        .plan_ref_li
        .get(del.using_plan_li.start as usize..del.using_plan_li.end as usize)
        .is_some_and(|slice| slice.contains(&child)),
      PlanNode::Merge(m) => m.source == child,
      PlanNode::Copy(c) => c.query == Some(child),
      PlanNode::Explain(e) => e.input == child,
      PlanNode::SingleRow
      | PlanNode::Scan(_)
      | PlanNode::IndexScan(_)
      | PlanNode::ViewScan(_)
      | PlanNode::SysViewScan(_)
      | PlanNode::Values(_)
      | PlanNode::TableFunc(_)
      | PlanNode::Ddl(_) => false,
    };
    if uses_child {
      if found.is_some() {
        return None;
      }
      found = u32::try_from(idx).ok().map(PlanId);
    }
  }
  found
}

fn collect_expr_col(plan: &PlanRef<'_>, root: ExprId, scan_width: usize, out: &mut Vec<usize>) {
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    let Some(node) = plan.expr.node(id) else {
      continue;
    };
    match node {
      ExprNode::Column(slot) => {
        let idx = *slot as usize;
        if idx < scan_width {
          out.push(idx);
        }
      }
      ExprNode::Param(slot) => {
        if let Some(Slot::Subquery(reference)) = plan.slot_li.get(*slot as usize)
          && let Some(left) = reference.left
        {
          stack.push(left);
        }
      }
      ExprNode::Unary { arg, .. } | ExprNode::Not(arg) | ExprNode::Cast { arg, .. } => {
        stack.push(*arg);
      }
      ExprNode::Binary { left, right, .. }
      | ExprNode::And(left, right)
      | ExprNode::Or(left, right)
      | ExprNode::IsDistinct { left, right, .. }
      | ExprNode::NullIf(left, right) => {
        stack.push(*left);
        stack.push(*right);
      }
      ExprNode::Case { when_li, default } => {
        stack.push(*default);
        if let Some(slice) = plan.expr.arg_slice(when_li.clone()) {
          stack.extend_from_slice(slice);
        }
      }
      ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
        if let Some(slice) = plan.expr.arg_slice(range.clone()) {
          stack.extend_from_slice(slice);
        }
      }
      _ => {}
    }
  }
}

pub(crate) fn exec_diag(err: ExecError) -> Box<PgDiag> {
  if let ExecError::Base(base) = &err {
    // The shared error carries neutral `table` wording; PostgreSQL reports
    // the relation form with the exact object name.
    match base {
      Error::UndefinedTable(name) => {
        return Box::new(PgErr::relation_does_not_exist(name));
      }
      Error::DuplicateTable(name) => {
        return Box::new(PgErr::relation_already_exists(name));
      }
      _ => {}
    }
    let diag = PgDialect::map_error(base);
    return pg_error(diag.code, diag.message);
  }
  let diag = err.to_diag();
  pg_error(diag.sqlstate, diag.message)
}

pub(crate) fn store_diag(err: impl fmt::Display) -> Box<PgDiag> {
  pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string())
}

pub(crate) fn internal(message: &str) -> Box<PgDiag> {
  pg_error(SQLSTATE_INTERNAL_ERROR, message)
}

fn plan_diag_err(err: anydb_plan::Error) -> Box<PgDiag> {
  Box::new(err.to_diag())
}

pub(crate) fn now_sec() -> i64 {
  anydb_base::now_us() / 1_000_000
}

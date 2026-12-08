//! Execution context, query compilation and scan DAG planning.

use core::{cell::OnceCell, fmt};
use std::time::Duration;

use anydb_exec::predicate_holds_env;
use anydb_plan::{CatalogView, StmtKind};
use anydb_sysview::GucWrite;

use super::{prelude::*, *};

/// System-view host used by the embedded PostgreSQL engine.
pub(crate) type PgHost = SysEvalHost<PgSysViewProvider>;

/// One half-open storage key span.
pub(super) type KeySpan = (Vec<u8>, Vec<u8>);

/// Storage key spans of one pushed scan.
pub(super) type KeySpanLi = Vec<KeySpan>;

/// Session GUC assignments staged by plugin and `set_config` calls.
pub(crate) type GucUpdateLi = Rc<RefCell<Vec<GucWrite>>>;

/// Shared execution inputs passed from the session into query compilation.
pub(crate) struct BridgeCtx<'a> {
  pub engine: &'a EngineCtx,
  pub auth: &'a SessionIdentity,
  /// Immutable login role name exposed as `session_user` after `SET ROLE`.
  pub login_role_name: &'a str,
  pub bypass_rls: bool,
  pub txn: Rc<Mutex<SqlTxn>>,
  pub overlay_empty: bool,
  pub txn_start_ts: u64,
  /// Wall-clock timestamp captured once at statement entry, in microseconds.
  pub stmt_now_micro: i64,
  /// GIN mutations staged by the current transaction.
  pub gin_pending: Rc<RefCell<GinPending>>,
  /// Whether the GIN index is consistent with this statement's snapshot.
  pub gin_pushdown_ok: bool,
  pub catalog: Option<&'a EmbedCatalog>,
  pub guc: &'a HashMap<String, String>,
  /// Session GUC writes staged by plugins during this statement.
  pub guc_update_li: GucUpdateLi,
  pub budget: TimeoutBudget,
  /// Effective `lock_timeout` of the session, in milliseconds.
  ///
  /// The general statement budget leaves `lock_deadline` unset, so an advisory
  /// lock wait arms its own deadline from this value.
  pub lock_timeout_ms: u64,
  pub abort: &'a hio_sync::AbortToken,
  pub backend_pid: i32,
  /// SQL CPU already accumulated by the current statement.
  pub pending_sql_cpu_us: u64,
  /// Billing snapshot, built on the first system-view evaluation of a statement.
  pub usage_snapshot: OnceCell<UsageSnapshot>,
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
    .with_superuser(self.auth.is_superuser)
    .with_login_user(self.login_role_name);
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
    let role_member_li = self.catalog.map_or_else(Vec::new, |catalog| {
      catalog
        .role_member_li
        .iter()
        .map(|(grant, member)| (grant.to_string(), member.to_string()))
        .collect()
    });
    // `lock_timeout` only counts while a statement waits on a lock, so the
    // statement budget arrives without a lock deadline and the advisory lease
    // store must arm one here from the effective session value.
    let advisory_budget = if self.lock_timeout_ms == 0 {
      self.budget
    } else {
      let deadline = Instant::now().checked_add(Duration::from_millis(self.lock_timeout_ms));
      self.budget.with_lock_deadline(deadline)
    };
    // Billing counters are only read by system views, so a plain data query
    // never pays for the snapshot build.
    let usage = self
      .usage_snapshot
      .get_or_init(|| {
        build_usage_snapshot(
          self.engine,
          self.auth.tenant_id,
          self.auth.db_id,
          self.pending_sql_cpu_us,
        )
      })
      .clone();
    base
      .with_guc_sink(Rc::clone(&self.guc_update_li))
      .with_role_member_li(role_member_li)
      .with_usage(usage)
      .with_advisory_remote(self.engine.advisory_remote(
        self.auth.tenant_id,
        self.auth.db_id,
        advisory_session_of(self.backend_pid),
        advisory_budget,
      ))
      .with_sequence(Rc::clone(&self.engine.sequence))
      .with_sequence_refill(self.engine.sequence_refill_hook(self.budget))
  }
}

/// Pre-resolved executor metadata of a single-table primary-key point select.
///
/// The binder output of `SELECT ... WHERE pk = ...` is stable for the whole
/// catalog epoch, so the table store, the scan projection and the predicate
/// list are resolved once at prepare time. A cache hit then reads the row and
/// projects it without running the splitter, the compiler or a `PhysExec` tree.
pub(crate) struct PointSelectFastPlan {
  /// Store bound to the pinned table descriptor.
  pub store: TableStore,
  /// Scan and post-scan predicates, all of which must hold for the row.
  pub pred_li: Vec<ExprId>,
  /// Columns decoded from the stored row.
  pub projection: Vec<ColId>,
  /// Direct column expressions of the final projection, in output order.
  pub project_expr_li: Vec<ExprId>,
}

impl fmt::Debug for PointSelectFastPlan {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("PointSelectFastPlan")
      .field("table", &self.store.meta().name.as_str())
      .field("col_cnt", &self.projection.len())
      .finish_non_exhaustive()
  }
}

/// Whether `expr` only uses operators a host-free evaluator can run.
fn plain_pred(ir: &ExprIr<'_>, expr: ExprId, depth: u32) -> bool {
  if depth > 64 {
    return false;
  }
  match ir.node(expr) {
    Some(
      ExprNode::Null
      | ExprNode::Bool(_)
      | ExprNode::Int1(_)
      | ExprNode::Uint1(_)
      | ExprNode::Int2(_)
      | ExprNode::Uint2(_)
      | ExprNode::Int4(_)
      | ExprNode::Uint4(_)
      | ExprNode::Int8(_)
      | ExprNode::Uint8(_)
      | ExprNode::Int128(_)
      | ExprNode::Uint128(_)
      | ExprNode::Float4(_)
      | ExprNode::Float8(_)
      | ExprNode::Text(_)
      | ExprNode::Bytea(_)
      | ExprNode::Uuid(_)
      | ExprNode::Column(_)
      | ExprNode::Param(_),
    ) => true,
    Some(ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg)) => {
      plain_pred(ir, *arg, depth.saturating_add(1))
    }
    Some(
      ExprNode::Binary { left, right, .. }
      | ExprNode::And(left, right)
      | ExprNode::Or(left, right)
      | ExprNode::IsDistinct { left, right, .. },
    ) => {
      plain_pred(ir, *left, depth.saturating_add(1))
        && plain_pred(ir, *right, depth.saturating_add(1))
    }
    _ => false,
  }
}

/// Whether every column reference of `expr` addresses the decoded row.
fn slots_within(ir: &ExprIr<'_>, expr: ExprId, col_cnt: usize, depth: u32) -> bool {
  if depth > 64 {
    return false;
  }
  match ir.node(expr) {
    Some(ExprNode::Column(slot)) => (*slot as usize) < col_cnt,
    Some(ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg)) => {
      slots_within(ir, *arg, col_cnt, depth.saturating_add(1))
    }
    Some(
      ExprNode::Binary { left, right, .. }
      | ExprNode::And(left, right)
      | ExprNode::Or(left, right)
      | ExprNode::IsDistinct { left, right, .. },
    ) => {
      slots_within(ir, *left, col_cnt, depth.saturating_add(1))
        && slots_within(ir, *right, col_cnt, depth.saturating_add(1))
    }
    _ => true,
  }
}

impl PointSelectFastPlan {
  /// Recognizes the single-table point-select shape and resolves its metadata.
  pub(crate) fn build(plan: &Rc<PlanIr>, catalog: &EmbedCatalog) -> Option<Rc<Self>> {
    if plan.stmt_kind() != StmtKind::Select
      || !plan.dml_cte_li.is_empty()
      || !plan.lock_li.is_empty()
      || !plan.rls_scan_li.is_empty()
      || !plan.recursive_cte_li.is_empty()
      || !plan.hierarchy_li.is_empty()
      || !plan.sequence_li.is_empty()
      || plan.node_li.len() != 3
    {
      return None;
    }
    let plan_ref = PlanIr::as_ref(plan);
    let PlanNode::Project {
      input: filter_id,
      item_li,
    } = plan.node(plan.root())?
    else {
      return None;
    };
    let PlanNode::Filter {
      input: scan_id,
      pred,
    } = plan.node(*filter_id)?
    else {
      return None;
    };
    let PlanNode::Scan(scan) = plan.node(*scan_id)? else {
      return None;
    };
    if !scan.sys_col_li.is_empty()
      || scan.tier_policy != TierPolicy::HOT_ONLY
      || super::gin::plan_has_tsvector_match(&plan_ref)
      || super::host::plan_uses_ext(&plan_ref)
    {
      return None;
    }
    let projection = extract_col_ref_li(&plan_ref, scan.col_li.clone()).ok()?;
    let item_li = plan
      .project_item_li
      .get(item_li.start as usize..item_li.end as usize)?;
    let mut project_expr_li = Vec::with_capacity(item_li.len());
    for item in item_li {
      // Restrict the projection to plain columns so expression semantics stay
      // with the generic compiler.
      if !matches!(plan_ref.expr.node(item.expr), Some(ExprNode::Column(_))) {
        return None;
      }
      project_expr_li.push(item.expr);
    }
    if project_expr_li.is_empty() {
      return None;
    }
    let mut pred_li = vec![*pred];
    if let Some(extra) = scan.filter {
      pred_li.push(extra);
    }
    // A function call could read session or cluster state that only the full
    // executor binds; keep those predicates on the generic path.
    if !pred_li
      .iter()
      .all(|expr| plain_pred(&plan_ref.expr, *expr, 0))
    {
      return None;
    }
    let col_cnt = projection.len();
    if !pred_li
      .iter()
      .all(|expr| slots_within(&plan_ref.expr, *expr, col_cnt, 0))
      || !project_expr_li
        .iter()
        .all(|expr| slots_within(&plan_ref.expr, *expr, col_cnt, 0))
    {
      return None;
    }
    let meta = &catalog.table_by_id(scan.table_id)?.meta;
    pk_col_li(meta)?;
    let store = TableStore::new(meta.clone(), handle_col(meta)).ok()?;
    Some(Rc::new(Self {
      store,
      pred_li,
      projection,
      project_expr_li,
    }))
  }
}

/// Executes a cached point select, or returns `None` when its parameters do
/// not resolve to exactly one primary key.
pub(crate) async fn execute_point_select_fast(
  ctx: &BridgeCtx<'_>,
  fast: &PointSelectFastPlan,
  plan: &Rc<PlanIr>,
  param_li: &[OwnedDatum],
) -> PgResult<Option<Vec<DataRow>>> {
  let plan_ref = PlanIr::as_ref(plan);
  let slot = SlotValue {
    param_li: param_li.to_vec(),
    ..SlotValue::default()
  };
  let Some(handle_li) = extract_pk_point_handle_li(
    &plan_ref,
    &fast.pred_li,
    fast.store.meta(),
    Some(&fast.projection),
    &slot,
    Some(ctx.stmt_now_micro),
  ) else {
    return Ok(None);
  };
  let [handle] = handle_li.as_slice() else {
    return Ok(None);
  };
  let row = {
    let mut txn = ctx.txn.lock().await;
    fast
      .store
      .get_projected_row(&mut txn, handle, &fast.projection)
      .await
      .map_err(store_diag)?
  };
  let Some(row) = row else {
    return Ok(Some(Vec::new()));
  };
  let env: EvalEnv<'_, NoSysViewProvider> = EvalEnv {
    host: None,
    policy: dialect_policy::<PgDialect>(),
    now_micro: Some(ctx.stmt_now_micro),
    effect: None,
  };
  for pred in &fast.pred_li {
    if !predicate_holds_env(&plan_ref, *pred, &row, &slot, env).map_err(exec_diag)? {
      return Ok(Some(Vec::new()));
    }
  }
  let mut out = Vec::with_capacity(fast.project_expr_li.len());
  for expr in &fast.project_expr_li {
    out.push(eval_expr_env(&plan_ref, *expr, &row, &slot, env).map_err(exec_diag)?);
  }
  Ok(Some(vec![out]))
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
      PlHostCfg {
        full_snapshot: true,
        budget: ctx.budget,
        now_micro: ctx.stmt_now_micro,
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
    let cb: SpiExecFn = Rc::new(move |sql, _read_only, max_row| {
      let outcome = {
        let mut host = pl_ref.borrow_mut();
        host
          .execute_sql(sql, &[])
          .map_err(|err| plugin_err(SQLSTATE_INTERNAL_ERROR, err.to_string()))?
      };
      Ok(sql_outcome_to_plugin(outcome, max_row))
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
pub(super) type ChunkOutcome = Result<Option<DataChunk>, ExecError>;

/// Boxes one executor pull so the embedding session keeps a small debug stack frame.
///
/// `PhysExec::next_chunk` materialises a future of roughly 126 KiB because it
/// dispatches over every operator; constructing it inside the caller's async
/// state machine would reserve that much stack per poll. The helper creates and
/// boxes the future on its own frame, so callers only hold an 8-byte pointer.
#[inline(never)]
pub(super) fn next_chunk_fut<'a>(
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
      let out = Box::pin(run_dml(ctx, &plan_rc, cte_plan, &param_li, false, "")).await?;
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
    // Every operator of the statement observes the same `now()`.
    exec_ctx.now_micro = ctx.stmt_now_micro;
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

pub(super) fn sql_outcome_to_plugin(outcome: SqlOutcome, max_row: u64) -> PluginSqlResult {
  let limit = if max_row == 0 {
    outcome.row_li.len()
  } else {
    usize::try_from(max_row).unwrap_or(usize::MAX)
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

/// Compiles `plan_rc` into a [`PhysExec`] tree backed by live `EngineCtx` leaves.
/// Session state and optimizer products passed to one plan compilation.
pub(super) struct PlanCompileCfg {
  /// Optional PL/SQL and system-view host.
  pub(super) sys_host: Option<Rc<PgHost>>,
  /// Rows already materialized by data-modifying CTEs.
  pub(super) cte_state: CteStateMap,
  /// GIN candidates and the conjuncts they fully cover.
  pub(super) gin: GinPushdown,
  /// Shared DAG runtime counter sink, when the caller collects it.
  pub(super) dag_stat: Option<Rc<RefCell<DagRuntimeStat>>>,
}

pub(super) fn compile_plan_rc_with_spi(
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
pub(super) fn build_scan_dag(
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
pub(super) fn dag_prefix_exec_li(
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
pub(super) fn plan_reads_sys_col(
  plan: &PlanRef<'_>,
  user_col_cnt: usize,
  sys_col_cnt: usize,
) -> bool {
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
pub(super) fn is_identity_projection(
  plan: &PlanRef<'_>,
  expr_li: &[ExprId],
  scan_col_cnt: usize,
) -> bool {
  expr_li.len() == scan_col_cnt
    && expr_li.iter().enumerate().all(|(slot, expr)| {
      matches!(
        plan.expr.node(*expr),
        Some(ExprNode::Column(column)) if usize::try_from(*column).ok() == Some(slot)
      )
    })
}

/// Converts splitter range bound into base-table storage key spans.
///
/// Splitter ranges are memcomparable key-column bound, while a row key uses
/// the storage handle form. An integer handle drops its index tag; a Mode A
/// range drops the leading scope datum; every other handle is already a
/// memcomparable prefix. Bounds that cannot be proven are rejected so the
/// caller keeps the locally derived range.
pub(super) fn pushdown_row_span_li(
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
/// The returned bound are already prefixed with the index key prefix, so
/// [`IndexLookUpExec::with_range`] can intersect them with its own base range.
pub(super) fn pushdown_index_range(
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
pub(super) fn table_has_int_handle(meta: &TableMeta) -> bool {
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
pub(super) fn range_key_suffix(meta: &TableMeta, int_handle: bool, key: &[u8]) -> Option<Vec<u8>> {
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
pub(super) fn index_key_suffix<'a>(meta: &TableMeta, key: &'a [u8]) -> Option<&'a [u8]> {
  match meta.scope_id {
    Some(scope) => key.strip_prefix(scope_prefix(scope).as_slice()),
    None => Some(key),
  }
}

pub(super) fn build_splitter_ctx(ctx: &BridgeCtx<'_>, plan: &PlanRef<'_>) -> SplitterCtx {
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

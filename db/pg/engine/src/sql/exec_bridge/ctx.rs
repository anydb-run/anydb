//! Execution context, query compilation and scan DAG planning.

use core::cell::{Cell, OnceCell};
use std::rc::Rc;

use anydb_kv::{KvClient, TiKvClient};
use anydb_sysview::{GucWrite, SequenceState};

use super::{
  ctx_key::{index_key_suffix, range_key_suffix, table_has_int_handle},
  prelude::*,
  sql_srf::{SqlSrfMap, eval_sql_srf_map},
  *,
};
use crate::{
  engine::{EmbedCatalog, SequenceEvalGuard},
  pl_host::{EmbedRoutineHost, HostReq, SpiCache},
  sql::dml_host::{HnswBuffer, MIN_WORK_MEM, run_dml_cte},
};

/// System-view host used by standalone routine evaluation.
pub(crate) type PgHost = SysEvalHost<PgHostProvider>;
/// System-view host provider used by one compiled statement.
pub(crate) type PgQueryHost<B> = SysEvalHost<PgQueryProvider<B>>;
/// Mounted trigger transition tables keyed by their synthetic [`TableId`].
pub(crate) type TransitionTableMap = HashMap<TableId, (TableMeta, Vec<DataRow>)>;

/// One half-open storage key span.
pub(super) type KeySpan = (Vec<u8>, Vec<u8>);

/// Storage key spans of one pushed scan.
pub(super) type KeySpanLi = Vec<KeySpan>;

/// Session GUC assignments staged by plugin and `set_config` calls.
pub(crate) type GucUpdateLi = Rc<RefCell<Vec<GucWrite>>>;

/// Shared execution inputs passed from the session into query compilation.
pub(crate) struct BridgeCtx<'a, B: KvClient = TiKvClient> {
  pub engine: &'a EngineCtx<B>,
  /// Shared engine handle used to build detached routine hosts.
  pub engine_rc: Rc<EngineCtx<B>>,
  pub auth: &'a SessionIdentity,
  /// Owned identity snapshot used to build detached routine hosts.
  pub auth_clone: SessionIdentity,
  /// Immutable login role name exposed as `session_user` after `SET ROLE`.
  pub login_role_name: &'a str,
  pub bypass_rls: bool,
  pub txn: Rc<Mutex<SqlTxn<B>>>,
  pub overlay_empty: bool,
  /// Whether the statement runs inside a client `BEGIN` block.
  ///
  /// A write whose index lives outside `SqlTxn`, such as HNSW, cannot be
  /// rolled back by the transaction and is therefore rejected in this mode.
  pub explicit_txn: bool,
  /// Snapshot timestamp pinned for this statement.
  ///
  /// `READ COMMITTED` uses the statement snapshot, while repeatable-read and
  /// serializable transactions carry their transaction snapshot. Local reads
  /// and pushed DAGs must both use this value.
  pub txn_start_ts: u64,
  /// Wall-clock timestamp captured once at statement entry, in microseconds.
  pub stmt_now_micro: i64,
  /// GIN mutations staged by the current transaction.
  pub gin_pending: Rc<RefCell<GinPending>>,
  /// HNSW graph mutations staged until the transaction commits.
  pub hnsw_pending: Rc<RefCell<HnswBuffer>>,
  /// Per-session sequence state for `nextval`, `setval`, and `currval`.
  pub sequence: Rc<RefCell<SequenceState>>,
  /// Whether the GIN index is consistent with this statement's snapshot.
  pub gin_pushdown_ok: bool,
  pub catalog: Option<Rc<EmbedCatalog>>,
  /// Mounted trigger transition tables visible inside routine/trigger queries.
  pub transition_table_map: Option<Rc<TransitionTableMap>>,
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
  /// Whether a fast-path commit hit the schema fence.
  ///
  /// The fast update path commits its own autocommit transaction, so it reports
  /// the fence hit to [`EmbedSqlSession`] through this shared flag.
  pub stale_schema: Cell<bool>,
  /// Active `LISTEN` channels of the owning session.
  ///
  /// `pg_listening_channels()` reads them through the system context, so the
  /// executor never has to reach back into the session.
  pub listening_channel_li: Vec<String>,
  /// Tier-2 session identifier owning `LISTEN` state.
  pub tier2_id: u64,
}

impl<B: KvClient> BridgeCtx<'_, B> {
  /// Builds a live routine host over this bridge when a catalog is available.
  pub(crate) fn routine_host(&self) -> Option<EmbedRoutineHost<B>> {
    HostReq::<B>::from_bridge(self).map(EmbedRoutineHost::<B>::new)
  }

  pub fn table_meta(&self, table_id: TableId) -> PgResult<TableMeta> {
    table_meta_for(self.engine, self.auth, table_id)
  }
}

/// Compiles and pulls one query plan through `TiKvPushdownSplitter` + `anydb_exec`.
pub(crate) async fn execute_query_plan<B: KvClient>(
  ctx: &BridgeCtx<'_, B>,
  plan: &PlanIr,
  param_li: Vec<OwnedDatum>,
  root_override: Option<PlanId>,
  dag_stat: Option<Rc<RefCell<DagRuntimeStat>>>,
) -> PgResult<Vec<DataRow>> {
  let effective_plan = match root_override {
    Some(root) => {
      let mut sub_plan = plan.clone().with_root(root);
      sub_plan.dml_cte_li.clear();
      Rc::new(sub_plan)
    }
    None => Rc::new(plan.clone()),
  };
  execute_query_plan_rc_outer(ctx, effective_plan, param_li, dag_stat, None, None).await
}

/// Compiles and pulls one subplan or query plan with optional enclosing row and CTE state.
pub(crate) async fn execute_query_plan_with_cte<B: KvClient>(
  ctx: &BridgeCtx<'_, B>,
  plan: &PlanIr,
  param_li: Vec<OwnedDatum>,
  root_override: Option<PlanId>,
  outer_row: Option<Vec<OwnedDatum>>,
  cte_state: Option<&CteStateMap>,
) -> PgResult<Vec<DataRow>> {
  let effective_plan = match root_override {
    Some(root) => {
      // A subplan pulled out of a statement must not re-run enclosing data-
      // modifying CTEs, yet still resolves `CteRef` nodes whose rows are
      // already materialized in `cte_state`.
      let mut sub_plan = plan.clone().with_root(root);
      match cte_state {
        Some(state) => sub_plan.dml_cte_li.retain(|(id, _)| state.contains_key(id)),
        None => sub_plan.dml_cte_li.clear(),
      }
      Rc::new(sub_plan)
    }
    None => Rc::new(plan.clone()),
  };
  execute_query_plan_rc_outer(
    ctx,
    effective_plan,
    param_li,
    None,
    outer_row.map(|row| Rc::new(RefCell::new(vec![row]))),
    cte_state.cloned(),
  )
  .await
}

/// Builds an optional system-view host when `plan` uses extensions or system
/// views/functions.
///
/// The C-ABI `SPI_execute` callback is armed only for plans that invoke an
/// extension function; `LANGUAGE sql` routines evaluate through their bound
/// expression plans and never need it.
pub(crate) async fn prepare_exec_host<B: KvClient>(
  ctx: &BridgeCtx<'_, B>,
  plan: &PlanRef<'_>,
) -> PgResult<(Option<Rc<PgQueryHost<B>>>, Option<Rc<RefCell<SpiCache<B>>>>)> {
  let spi_cache = if plan_uses_ext(plan) {
    // An extension call must resolve against the real snapshot; a fabricated
    // empty catalog would silently hide the table it needs.
    let catalog = ctx
      .catalog
      .clone()
      .ok_or_else(|| internal("extension execution requires a catalog snapshot"))?;
    Some(Rc::new(RefCell::new(SpiCache::new(
      Rc::clone(&ctx.engine_rc),
      ctx.auth.clone(),
      ctx.bypass_rls,
      catalog,
      ctx.guc.clone(),
      ctx.stmt_now_micro,
    ))))
  } else {
    None
  };
  let sys_host = build_sys_host_if_needed_with_pl(ctx, plan, spi_cache.clone());
  Ok((sys_host, spi_cache))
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
pub(super) fn next_chunk_fut<'a, B: KvClient>(
  exec: &'a mut PhysExec<B>,
  ctx: &'a mut ExecContext<PgDialect, PgQueryProvider<B>, B>,
) -> Pin<Box<impl Future<Output = ChunkOutcome> + 'a>> {
  Box::pin(exec.next_chunk(ctx))
}

/// Compiles and pulls a shared query plan without cloning [`PlanIr`].
pub(crate) async fn execute_query_plan_rc<B: KvClient>(
  ctx: &BridgeCtx<'_, B>,
  plan_rc: Rc<PlanIr>,
  param_li: Vec<OwnedDatum>,
  dag_stat: Option<Rc<RefCell<DagRuntimeStat>>>,
) -> PgResult<Vec<DataRow>> {
  execute_query_plan_rc_outer(ctx, plan_rc, param_li, dag_stat, None, None).await
}

async fn execute_query_plan_rc_outer<B: KvClient>(
  ctx: &BridgeCtx<'_, B>,
  plan_rc: Rc<PlanIr>,
  param_li: Vec<OwnedDatum>,
  dag_stat: Option<Rc<RefCell<DagRuntimeStat>>>,
  outer: Option<OuterRowCell>,
  cte_state: Option<CteStateMap>,
) -> PgResult<Vec<DataRow>> {
  Box::pin(async move {
    // Privileges are enforced before any data-modifying CTE can touch storage,
    // so no execution path can write a row and only then report a denial.
    check_billing_privilege(&plan_rc, ctx.auth)?;
    check_plan_table_priv_with_transition(
      ctx.engine,
      ctx.auth,
      ctx.catalog.as_deref(),
      &plan_rc,
      ctx.transition_table_map.as_deref(),
    )?;
    // Data-modifying CTEs must run once in order, seeding each step into
    // `cte_state` so later CTEs and subqueries can read earlier `RETURNING` rows.
    let mut cte_state = cte_state.unwrap_or_default();
    for (cte_plan, _) in plan_rc.dml_cte_li.clone() {
      if cte_state.contains_key(&cte_plan) {
        continue;
      }
      let out = Box::pin(run_dml_cte(ctx, &plan_rc, cte_plan, &param_li, &cte_state)).await?;
      cte_state.insert(cte_plan, Rc::new(RefCell::new(Some(out.row_li))));
    }
    let (plan_rc, _) = stats::optimize_query_plan(ctx, plan_rc).await;
    let (sys_host, spi_cache) = {
      let plan_ref = PlanIr::as_ref(&plan_rc);
      pinned(|| prepare_exec_host(ctx, &plan_ref)).await?
    };
    let sql_srf = eval_sql_srf_map(ctx, &plan_rc, &param_li, sys_host.as_ref()).await?;
    // A native extension may call `SPI_execute` with a relation the statement
    // did not name: the first attempt records those relations and returns
    // empty rows, the single replay below loads exactly them and re-pulls the
    // plan. The replay is an idempotent re-read, not a second execution:
    // sequence cursors rewind so `nextval` and `setval` replay the reserved
    // values, and staged effects are discarded so notifications and sleeps
    // apply exactly once.
    let mut replayed = false;
    let _seq_scope = SequenceEvalGuard::new(Rc::clone(&ctx.sequence));
    loop {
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
        cte_state: cte_state.clone(),
        gin,
        dag_stat: dag_stat.clone(),
        outer: outer.clone(),
        sql_srf: sql_srf.clone(),
      };
      let mut exec = compile_plan_rc_with_spi(ctx, Rc::clone(&plan_rc), &param_li, compile_cfg)?;
      let work_mem = ctx.engine.runtime.work_mem.max(MIN_WORK_MEM);
      let mut exec_ctx = ExecContext::<PgDialect, PgQueryProvider<B>, B>::new_in(ctx.budget)
        .with_abort(ctx.abort.clone())
        .with_effect(Rc::clone(&ctx.effect))
        .with_work_mem(work_mem)
        .with_spill_work_mem(work_mem);
      // Every operator of the statement observes the same `now()`.
      exec_ctx.now_micro = ctx.stmt_now_micro;
      if let Some(host) = sys_host.clone() {
        exec_ctx = exec_ctx.with_sys_host(host);
      }
      if let Some(stat) = dag_stat.clone() {
        exec_ctx = exec_ctx.with_dag_stat(stat);
      }
      let mut row_li = Vec::new();
      while let Some(chunk) = next_chunk_fut(&mut exec, &mut exec_ctx)
        .await
        .map_err(exec_diag)?
      {
        for row in 0..chunk.row_len() {
          let mut value_li = Vec::with_capacity(chunk.col_len());
          for col in 0..chunk.col_len() {
            value_li.push(chunk.owned(row, col).unwrap_or(OwnedDatum::Null));
          }
          row_li.push(value_li);
        }
      }
      drop(exec);
      drop(exec_ctx);
      if let Some(cache) = &spi_cache
        && cache.borrow().needs_reload()
      {
        if replayed {
          // The replay still reports unloaded relations, so the cache cannot
          // serve them: fail instead of spinning or returning silently empty
          // rows.
          return Err(internal("SPI relation could not be loaded for replay"));
        }
        let (missing, catalog) = {
          let guard_cache = cache.borrow();
          (guard_cache.missing_table_li(), guard_cache.catalog())
        };
        let mut guard = ctx.txn.lock().await;
        for table_id in missing {
          if !cache.borrow().has_table(table_id) {
            let (meta, row_li) = SpiCache::fetch_table(&catalog, &mut guard, table_id).await?;
            cache.borrow_mut().insert_table(table_id, meta, row_li);
          }
        }
        drop(guard);
        cache.borrow_mut().clear_missing();
        replayed = true;
        ctx.sequence.borrow_mut().reset_eval_cursor();
        let mut effect = ctx.effect.borrow_mut();
        effect.notify_li.clear();
        effect.sleep_sec = 0.0;
        continue;
      }
      return Ok(row_li);
    }
  })
  .await
}

/// Optional pipeline operator produced by a leaf builder.
type OptionalExec<B> = Option<Box<PhysExec<B>>>;

/// Executes a scan over an ephemeral mounted trigger transition table.
pub(super) fn transition_scan_exec<B: KvClient>(
  map: &TransitionTableMap,
  plan_rc: &Rc<PlanIr>,
  param_owned: &[OwnedDatum],
  plan: &PlanRef<'_>,
  scan: &anydb_plan::ScanNode,
) -> Result<OptionalExec<B>, ExecError> {
  let Some((meta, row_li)) = map.get(&scan.table_id) else {
    return Ok(None);
  };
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
  let idx_li: Vec<Option<usize>> = projection
    .iter()
    .map(|cid| {
      meta
        .column_li
        .iter()
        .position(|c| !c.dropped && c.col_id == *cid)
    })
    .collect();
  let mut projected = Vec::with_capacity(row_li.len());
  for raw in row_li {
    let mut row = Vec::with_capacity(out_ty.len());
    for pos in &idx_li {
      row.push(
        pos
          .and_then(|i| raw.get(i))
          .cloned()
          .unwrap_or(OwnedDatum::Null),
      );
    }
    for _ in &scan.sys_col_li {
      row.push(OwnedDatum::Null);
    }
    projected.push(row);
  }
  let mut exec = PhysExec::Values(ValuesExec::new(out_ty.clone(), projected));
  if let Some(expr) = scan.filter {
    let pred = Predicate::Bound(ScalarExpr::Bound(Box::new(anydb_exec::BoundScalar {
      plan: Rc::clone(plan_rc),
      expr,
      slot: Rc::new(SlotValue {
        param_li: param_owned.to_vec(),
        ..SlotValue::default()
      }),
    })));
    exec = PhysExec::Filter(FilterExec::new(Box::new(exec), pred, out_ty));
  }
  Ok(Some(Box::new(exec)))
}

/// Compiles `plan_rc` into a [`PhysExec<B>`] tree backed by live `EngineCtx` leaves.
/// Session state and optimizer products passed to one plan compilation.
pub(super) struct PlanCompileCfg<B: KvClient = TiKvClient> {
  /// Optional PL/SQL and system-view host.
  pub(super) sys_host: Option<Rc<PgQueryHost<B>>>,
  /// Rows already materialized by data-modifying CTEs.
  pub(super) cte_state: CteStateMap,
  /// GIN candidates and the conjuncts they fully cover.
  pub(super) gin: GinPushdown,
  /// Shared DAG runtime counter sink, when the caller collects it.
  pub(super) dag_stat: Option<Rc<RefCell<DagRuntimeStat>>>,
  /// Enclosing row stack when the plan is itself a correlated subquery.
  pub(super) outer: Option<OuterRowCell>,
  /// Pre-evaluated async `LANGUAGE sql` SRF outputs keyed by `TableFunc` node ID.
  pub(super) sql_srf: SqlSrfMap,
}

pub(super) fn compile_plan_rc_with_spi<B: KvClient>(
  ctx: &BridgeCtx<'_, B>,
  plan_rc: Rc<PlanIr>,
  param_li: &[OwnedDatum],
  cfg: PlanCompileCfg<B>,
) -> PgResult<PhysExec<B>> {
  let PlanCompileCfg {
    sys_host,
    cte_state,
    gin,
    dag_stat,
    outer,
    sql_srf,
  } = cfg;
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
  let leaf_li = TiKvPushdownSplitter::<PgDialect>::new(plan_ref, SplitterCtx::default())
    .split_per_leaf_with(plan_rc.root(), |leaf| {
      build_splitter_ctx_for_leaf(ctx, &plan_ref, leaf)
    })
    .map_err(plan_diag_err)?;
  let mut pushdown_map = HashMap::with_capacity(leaf_li.len());
  for leaf in &leaf_li {
    if let Some(scan_id) = leaf.plan.scan_plan_id {
      pushdown_map.insert(scan_id, leaf.plan.clone());
    }
  }
  let scan_dag_map = build_scan_dag_map(ctx, &plan_rc, &leaf_li)?;

  let leaf = make_leaf_fn(
    ctx,
    LeafPlan {
      plan_rc: &plan_rc,
      pushdown_map,
      scan_dag_map,
      sql_srf,
    },
    param_li,
    sys_host.clone(),
    gin.cand_map,
  );
  let mut compiler =
    Compiler::<PgDialect, PgQueryProvider<B>, _, B>::new_rc(Rc::clone(&plan_rc), leaf)
      .with_param_li(param_li.to_vec())
      .with_cte_state(cte_state)
      .with_effect(Rc::clone(&ctx.effect))
      .with_spill_work_mem(ctx.engine.runtime.work_mem.max(MIN_WORK_MEM));
  if let Some(outer) = outer {
    compiler = compiler.with_outer_shared(outer);
  }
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
pub(super) fn build_scan_dag_map<B: KvClient>(
  ctx: &BridgeCtx<'_, B>,
  plan_rc: &Rc<PlanIr>,
  leaf_li: &[LeafPushdown],
) -> PgResult<HashMap<PlanId, CompiledDag>> {
  let mut out = HashMap::with_capacity(leaf_li.len());
  for leaf in leaf_li {
    if let Some((scan_id, compiled)) = build_scan_dag(ctx, plan_rc, &leaf.plan)? {
      out.insert(scan_id, compiled);
    }
  }
  Ok(out)
}

/// Compiles the splitter's DAG of one leaf when its pushed pipeline is safe.
fn build_scan_dag<B: KvClient>(
  ctx: &BridgeCtx<'_, B>,
  plan_rc: &Rc<PlanIr>,
  pushdown: &PushdownPlan,
) -> PgResult<Option<(PlanId, CompiledDag)>> {
  if !pushdown.has_tikv()
    || !ctx.overlay_empty
    || pushdown.has_join
    || !matches!(pushdown.scan_route, ScanRoute::HotTiKv)
    || (ctx.engine.store.real_transport.is_none() && ctx.engine.store.copr_client.is_none())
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
  let Some((exec_li, logical_cnt)) = dag_prefix_exec_li(&plan, pushdown, scan_col_cnt) else {
    return Ok(None);
  };
  let mut prefix = pushdown.clone();
  prefix.exec_li = exec_li;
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

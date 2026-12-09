//! Execution context, query compilation and scan DAG planning.

use core::cell::{Cell, OnceCell};
use std::time::Duration;

use anydb_sysview::GucWrite;

use super::{prelude::*, *};
use crate::{
  engine::EmbedCatalog,
  pl_host::{EmbedRoutineHost, HostReq, SpiCache},
};

/// System-view host provider used by embedded execution.
pub(crate) type PgHostProvider = PgSysViewProvider;
/// System-view host used by the embedded PostgreSQL engine.
pub(crate) type PgHost = SysEvalHost<PgSysViewProvider>;
/// Mounted trigger transition tables keyed by their synthetic [`TableId`].
pub(crate) type TransitionTableMap = HashMap<TableId, (TableMeta, Vec<DataRow>)>;

/// One half-open storage key span.
pub(super) type KeySpan = (Vec<u8>, Vec<u8>);

/// Storage key spans of one pushed scan.
pub(super) type KeySpanLi = Vec<KeySpan>;

/// Session GUC assignments staged by plugin and `set_config` calls.
pub(crate) type GucUpdateLi = Rc<RefCell<Vec<GucWrite>>>;

/// Shared execution inputs passed from the session into query compilation.
pub(crate) struct BridgeCtx<'a> {
  pub engine: &'a EngineCtx,
  /// Shared engine handle used to build detached routine hosts.
  pub engine_rc: Rc<EngineCtx>,
  pub auth: &'a SessionIdentity,
  /// Owned identity snapshot used to build detached routine hosts.
  pub auth_clone: SessionIdentity,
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

impl BridgeCtx<'_> {
  /// Builds a live routine host over this bridge when a catalog is available.
  pub(crate) fn routine_host(&self) -> Option<EmbedRoutineHost> {
    HostReq::from_bridge(self).map(EmbedRoutineHost::new)
  }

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
    let role_member_li = self.catalog.as_deref().map_or_else(Vec::new, |catalog| {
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
      .with_listening_channel_li(self.listening_channel_li.clone())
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

/// Compiles and pulls one expression subquery with its enclosing row bound.
///
/// `outer_row` populates the subquery's depth-1 `OuterRef` stack, so a scalar
/// subquery inside a DML assignment can read the row being written.
pub(crate) async fn execute_query_plan_outer(
  ctx: &BridgeCtx<'_>,
  plan: &PlanIr,
  param_li: Vec<OwnedDatum>,
  root: PlanId,
  outer_row: Vec<OwnedDatum>,
) -> PgResult<Vec<DataRow>> {
  let mut sub_plan = plan.clone().with_root(root);
  sub_plan.dml_cte_li.clear();
  execute_query_plan_rc_outer(
    ctx,
    Rc::new(sub_plan),
    param_li,
    None,
    Some(Rc::new(RefCell::new(vec![outer_row]))),
  )
  .await
}

/// Builds an optional system-view host when `plan` uses extensions or system
/// views/functions.
///
/// The C-ABI `SPI_execute` callback is armed only for plans that invoke an
/// extension function; `LANGUAGE sql` routines evaluate through their bound
/// expression plans and never need it.
pub(crate) async fn prepare_exec_host(
  ctx: &BridgeCtx<'_>,
  plan: &PlanRef<'_>,
) -> PgResult<(Option<Rc<PgHost>>, Option<Rc<RefCell<SpiCache>>>)> {
  let spi_cache = plan_uses_ext(plan).then(|| {
    Rc::new(RefCell::new(SpiCache::new(
      ctx.auth.clone(),
      ctx
        .catalog
        .clone()
        .unwrap_or_else(|| Rc::new(EmbedCatalog::default())),
      ctx.guc.clone(),
      ctx.stmt_now_micro,
    )))
  });
  let spi_cb = spi_cache.as_ref().map(|cache| {
    let cache = Rc::clone(cache);
    let cb: SpiExecFn = Rc::new(move |sql, read_only, max_row| {
      let mut cache = cache.borrow_mut();
      cache.exec(sql, read_only, max_row)
    });
    cb
  });
  let sys_host = build_sys_host_if_needed_with_pl(ctx, plan, spi_cb);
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
  execute_query_plan_rc_outer(ctx, plan_rc, param_li, dag_stat, None).await
}

async fn execute_query_plan_rc_outer(
  ctx: &BridgeCtx<'_>,
  plan_rc: Rc<PlanIr>,
  param_li: Vec<OwnedDatum>,
  dag_stat: Option<Rc<RefCell<DagRuntimeStat>>>,
  outer: Option<OuterRowCell>,
) -> PgResult<Vec<DataRow>> {
  Box::pin(async move {
    // Data-modifying CTEs must run once, before the statement that reads
    // their `RETURNING` rows.
    let mut cte_state: CteStateMap = HashMap::default();
    for (cte_plan, _) in plan_rc.dml_cte_li.clone() {
      let out = Box::pin(run_dml(ctx, &plan_rc, cte_plan, &param_li, false, "")).await?;
      cte_state.insert(cte_plan, Rc::new(RefCell::new(Some(out.row_li))));
    }
    let (sys_host, spi_cache) = {
      let plan_ref = PlanIr::as_ref(&plan_rc);
      pinned(|| prepare_exec_host(ctx, &plan_ref)).await?
    };
    // A native extension may call `SPI_execute` with a relation the statement
    // did not name. The first pass records those relations and returns empty
    // rows; the replay below loads exactly them and reruns the statement.
    for _pass in 0..2 {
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
      };
      let mut exec = compile_plan_rc_with_spi(ctx, Rc::clone(&plan_rc), &param_li, compile_cfg)?;
      let mut exec_ctx = ExecContext::<PgDialect, PgSysViewProvider>::new_in(ctx.budget)
        .with_abort(ctx.abort.clone())
        .with_effect(Rc::clone(&ctx.effect));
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
        row_li.extend(chunk.into_row_li());
      }
      drop(exec);
      drop(exec_ctx);
      if let Some(cache) = &spi_cache
        && cache.borrow().needs_reload()
      {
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
        continue;
      }
      return Ok(row_li);
    }
    Ok(Vec::new())
  })
  .await
}

/// Executes a scan over an ephemeral mounted trigger transition table.
pub(super) fn transition_scan_exec(
  map: &TransitionTableMap,
  plan_rc: &Rc<PlanIr>,
  param_owned: &[OwnedDatum],
  plan: &PlanRef<'_>,
  scan: &anydb_plan::ScanNode,
) -> Result<Option<Box<PhysExec>>, ExecError> {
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
    let pred = Predicate::Bound(ScalarExpr::Bound {
      plan: Rc::clone(plan_rc),
      expr,
      slot: SlotValue {
        param_li: param_owned.to_vec(),
        ..SlotValue::default()
      },
    });
    exec = PhysExec::Filter(FilterExec::new(Box::new(exec), pred, out_ty));
  }
  Ok(Some(Box::new(exec)))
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
  /// Enclosing row stack when the plan is itself a correlated subquery.
  pub(super) outer: Option<OuterRowCell>,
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
    outer,
  } = cfg;
  check_billing_privilege(&plan_rc, ctx.auth)?;
  check_plan_table_priv(ctx.engine, ctx.auth, ctx.catalog.as_deref(), &plan_rc)?;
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

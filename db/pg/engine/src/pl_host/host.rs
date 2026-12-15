//! Live `RoutineHostSpi` implementation over the session transaction.

use core::{
  cell::{Cell, OnceCell},
  future::Future,
  pin::Pin,
};
use std::{cell::RefCell, mem::replace, rc::Rc, time::Instant};

use anydb_base::{OwnedDatum, TableId, TimeoutBudget, cpu};
use anydb_catalog::TableMeta;
use anydb_engine_spi::SessionIdentity;
use anydb_exec::DataRow;
use anydb_expr::EvalEffect;
use anydb_kv::{KvClient, TiKvClient};
use anydb_pg_binder::bind_sql;
use anydb_pg_err::SQLSTATE_UNDEFINED_DATABASE;
use anydb_pg_proto::{PgResult, pg_error};
use anydb_plan::{BindContext, PlanIr, RoleContext, StmtKind, TableSnapshot};
use anydb_plpgsql::{Error as PlError, NoticeLevel, Result as PlResult};
use anydb_sql_dialect::PgDialect;
use anydb_sql_vm::{Diagnostic, HostOp, Result as VmResult, RoutineHostSpi};
use anydb_store::{IsolationLevel, SqlTxn};
use anydb_sysview::{GucWrite, SequenceState};
use hio::sync::Mutex;
use hio_sync::AbortToken;
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt};

use super::{
  EmbedCursor, EmbedRowEval, RowEvalHost, SqlOutcome,
  util::{bind_context, column_desc, is_pl_utility_ddl, pl_diag, vm_error},
};
use crate::{
  engine::{DEFAULT_SCHEMA_ID, EmbedCatalog, EngineCtx},
  sql::{
    ddl::{PluginDdl, try_exec_ddl},
    dml_host::{HnswBuffer, run_dml},
    exec_bridge::{
      BridgeCtx, StreamInit, TransitionTableMap, check_plan_table_priv_with_transition,
      execute_query_plan_rc, prepare_query_stream_rc,
    },
  },
  tier2::GinPending,
};

pub(super) mod sp_mark;

/// Inputs copied from one session or bridge context to build a live host.
pub(crate) struct HostReq<B: KvClient = TiKvClient> {
  pub(crate) engine: Rc<EngineCtx<B>>,
  pub(crate) auth: SessionIdentity,
  pub(crate) login_role_name: String,
  pub(crate) bypass_rls: bool,
  pub(crate) catalog: Rc<EmbedCatalog>,
  pub(crate) txn: Rc<Mutex<SqlTxn<B>>>,
  pub(crate) gin_pending: Rc<RefCell<GinPending>>,
  pub(crate) hnsw_pending: Rc<RefCell<HnswBuffer>>,
  /// Whether the caller runs inside a client `BEGIN` block.
  pub(crate) explicit_txn: bool,
  pub(crate) sequence: Rc<RefCell<SequenceState>>,
  pub(crate) guc: HashMap<String, String>,
  pub(crate) guc_update_li: Rc<RefCell<Vec<GucWrite>>>,
  pub(crate) effect: Rc<RefCell<EvalEffect>>,
  pub(crate) listening_channel_li: Vec<String>,
  pub(crate) backend_pid: i32,
  pub(crate) tier2_id: u64,
  pub(crate) stmt_now_micro: i64,
  pub(crate) budget: TimeoutBudget,
  pub(crate) abort: AbortToken,
  pub(crate) lock_timeout_ms: u64,
  pub(crate) isolation: IsolationLevel,
  pub(crate) txn_start_ts: u64,
  pub(crate) overlay_empty: bool,
}

impl<B: KvClient> HostReq<B> {
  /// Copies the live execution inputs of one bridge context.
  pub(crate) fn from_bridge(ctx: &BridgeCtx<'_, B>) -> Option<Self> {
    Some(Self {
      engine: Rc::clone(&ctx.engine_rc),
      auth: ctx.auth_clone.clone(),
      login_role_name: ctx.login_role_name.to_owned(),
      bypass_rls: ctx.bypass_rls,
      catalog: ctx.catalog.clone()?,
      txn: Rc::clone(&ctx.txn),
      gin_pending: Rc::clone(&ctx.gin_pending),
      hnsw_pending: Rc::clone(&ctx.hnsw_pending),
      explicit_txn: ctx.explicit_txn,
      sequence: Rc::clone(&ctx.sequence),
      guc: ctx.guc.clone(),
      guc_update_li: Rc::clone(&ctx.guc_update_li),
      effect: Rc::clone(&ctx.effect),
      listening_channel_li: ctx.listening_channel_li.clone(),
      backend_pid: ctx.backend_pid,
      tier2_id: ctx.tier2_id,
      stmt_now_micro: ctx.stmt_now_micro,
      budget: ctx.budget,
      abort: ctx.abort.clone(),
      lock_timeout_ms: ctx.lock_timeout_ms,
      isolation: IsolationLevel::ReadCommitted,
      txn_start_ts: ctx.txn_start_ts,
      overlay_empty: ctx.overlay_empty,
    })
  }
}

/// Live PL/pgSQL, trigger and SQL-routine execution host.
pub(crate) struct EmbedRoutineHost<B: KvClient = TiKvClient> {
  pub(crate) engine: Rc<EngineCtx<B>>,
  pub(crate) auth: SessionIdentity,
  pub(crate) login_role_name: String,
  pub(crate) bypass_rls: bool,
  pub(crate) base_catalog: Rc<EmbedCatalog>,
  pub(crate) catalog: Rc<EmbedCatalog>,
  pub(crate) bind_ctx: BindContext<PgDialect>,
  pub(crate) role_ctx: RoleContext,
  pub(crate) txn: Rc<Mutex<SqlTxn<B>>>,
  pub(crate) gin_pending: Rc<RefCell<GinPending>>,
  pub(crate) hnsw_pending: Rc<RefCell<HnswBuffer>>,
  /// Whether the caller runs inside a client `BEGIN` block.
  pub(crate) explicit_txn: bool,
  pub(crate) sequence: Rc<RefCell<SequenceState>>,
  pub(crate) guc: HashMap<String, String>,
  pub(crate) guc_update_li: Rc<RefCell<Vec<GucWrite>>>,
  pub(crate) effect: Rc<RefCell<EvalEffect>>,
  pub(crate) listening_channel_li: Vec<String>,
  pub(crate) backend_pid: i32,
  pub(crate) tier2_id: u64,
  pub(crate) stmt_now_micro: i64,
  pub(crate) budget: TimeoutBudget,
  pub(crate) abort: AbortToken,
  pub(crate) lock_timeout_ms: u64,
  pub(crate) isolation: IsolationLevel,
  /// Statement timestamp at host construction, forwarded to every bridge.
  pub(crate) txn_start_ts: u64,
  pub(crate) overlay_empty: bool,
  pub(crate) notice_li: Vec<(NoticeLevel, String)>,
  pub(crate) savepoint_li: Vec<sp_mark::SpMark>,
  pub(crate) next_sp_id: u32,
  pub(crate) txn_ended: bool,
  /// Whether any utility DDL executed through this host invalidated cached snapshots.
  pub(crate) ddl_changed: bool,
  /// Transition tables mounted by the active trigger invocation.
  pub(crate) transition_map: HashMap<String, (TableMeta, Vec<DataRow>)>,
  pub(crate) transition_table_map: Option<Rc<TransitionTableMap>>,
  pub(crate) next_transition_id: u64,
  pub(crate) plan_cache: HashMap<String, usize>,
  /// Prepared plans kept behind shared handles so execution never deep-copies.
  pub(crate) plan_li: Vec<Rc<PlanIr>>,
  pub(crate) row_eval: EmbedRowEval,
}

impl<B: KvClient> EmbedRoutineHost<B> {
  /// Builds a host over one live session transaction.
  pub(crate) fn new(req: HostReq<B>) -> Self {
    let bind_ctx = bind_context(&req.auth, &req.guc);
    let role_ctx = RoleContext {
      role_id: req.auth.role_id,
      is_superuser: req.auth.is_superuser,
      bypass_rls: req.bypass_rls,
      scope: req.auth.scope,
    };
    let row_eval = EmbedRowEval::new(RowEvalHost {
      engine: Rc::clone(&req.engine),
      auth: req.auth.clone(),
      bypass_rls: req.bypass_rls,
      catalog: Rc::clone(&req.catalog),
      sequence: Rc::clone(&req.sequence),
      guc: req.guc.clone(),
      guc_update_li: Some(Rc::clone(&req.guc_update_li)),
      listening_channel_li: req.listening_channel_li.clone(),
      backend_pid: req.backend_pid,
      now_micro: req.stmt_now_micro,
    });
    Self {
      engine: req.engine,
      auth: req.auth,
      login_role_name: req.login_role_name,
      bypass_rls: req.bypass_rls,
      base_catalog: Rc::clone(&req.catalog),
      catalog: req.catalog,
      bind_ctx,
      role_ctx,
      txn: req.txn,
      gin_pending: req.gin_pending,
      hnsw_pending: req.hnsw_pending,
      explicit_txn: req.explicit_txn,
      sequence: req.sequence,
      guc: req.guc,
      guc_update_li: req.guc_update_li,
      effect: req.effect,
      listening_channel_li: req.listening_channel_li,
      backend_pid: req.backend_pid,
      tier2_id: req.tier2_id,
      stmt_now_micro: req.stmt_now_micro,
      budget: req.budget,
      abort: req.abort,
      lock_timeout_ms: req.lock_timeout_ms,
      isolation: req.isolation,
      txn_start_ts: req.txn_start_ts,
      overlay_empty: req.overlay_empty,
      notice_li: Vec::new(),
      savepoint_li: Vec::new(),
      next_sp_id: 0,
      txn_ended: false,
      ddl_changed: false,
      transition_map: HashMap::new(),
      transition_table_map: None,
      next_transition_id: u64::MAX - 1,
      plan_cache: HashMap::new(),
      plan_li: Vec::new(),
      row_eval,
    }
  }

  /// Swaps the execution identity of this host, keeping the session state.
  ///
  /// A `SECURITY DEFINER` trigger routine runs under this identity and the
  /// caller must restore the invoker afterwards, including on failure.
  ///
  /// Row-security predicates are frozen into the plan at bind time, so every
  /// cached plan belongs to the identity that bound it. Keeping the cache
  /// across an identity switch would let a later invoker statement reuse a
  /// definer plan and silently bypass or over-filter rows.
  pub(crate) fn switch_identity(&mut self, auth: &SessionIdentity, bypass_rls: bool) {
    self.auth = auth.clone();
    self.bypass_rls = bypass_rls;
    self.plan_cache.clear();
    self.plan_li.clear();
    self.bind_ctx = bind_context(auth, &self.guc);
    self.role_ctx = RoleContext {
      role_id: auth.role_id,
      is_superuser: auth.is_superuser,
      bypass_rls,
      scope: auth.scope,
    };
    self.row_eval = EmbedRowEval::new(RowEvalHost {
      engine: Rc::clone(&self.engine),
      auth: auth.clone(),
      bypass_rls,
      catalog: Rc::clone(&self.catalog),
      sequence: Rc::clone(&self.sequence),
      guc: self.guc.clone(),
      guc_update_li: Some(Rc::clone(&self.guc_update_li)),
      listening_channel_li: self.listening_channel_li.clone(),
      backend_pid: self.backend_pid,
      now_micro: self.stmt_now_micro,
    });
  }

  /// Borrows this host as a statement execution bridge.
  pub(crate) fn bridge(&self) -> BridgeCtx<'_, B> {
    BridgeCtx {
      engine: self.engine.as_ref(),
      engine_rc: Rc::clone(&self.engine),
      auth: &self.auth,
      auth_clone: self.auth.clone(),
      login_role_name: self.login_role_name.as_str(),
      bypass_rls: self.bypass_rls,
      txn: Rc::clone(&self.txn),
      overlay_empty: self.overlay_empty,
      // A routine inherits the caller's transaction state, so an HNSW write
      // nested through a function or trigger is rejected in an explicit block.
      explicit_txn: self.explicit_txn,
      txn_start_ts: self.txn_start_ts,
      stmt_now_micro: self.stmt_now_micro,
      gin_pending: Rc::clone(&self.gin_pending),
      hnsw_pending: Rc::clone(&self.hnsw_pending),
      sequence: Rc::clone(&self.sequence),
      gin_pushdown_ok: false,
      catalog: Some(Rc::clone(&self.catalog)),
      transition_table_map: self.transition_table_map.clone(),
      guc: &self.guc,
      guc_update_li: Rc::clone(&self.guc_update_li),
      budget: self.budget,
      lock_timeout_ms: self.lock_timeout_ms,
      abort: &self.abort,
      backend_pid: self.backend_pid,
      pending_sql_cpu_us: 0,
      usage_snapshot: OnceCell::new(),
      effect: Rc::clone(&self.effect),
      stale_schema: Cell::new(false),
      listening_channel_li: self.listening_channel_li.clone(),
      tier2_id: self.tier2_id,
    }
  }

  /// Refreshes the bound catalog after a DDL statement.
  pub(crate) fn refresh_catalog(&mut self, catalog: Rc<EmbedCatalog>) {
    self.base_catalog = catalog;
    self.rebuild_transition_catalog();
    self.plan_cache.clear();
    self.plan_li.clear();
  }

  /// Binds one SQL statement, caching the compiled plan by text.
  pub(crate) fn prepare_sql(&mut self, sql: &str) -> PlResult<usize> {
    if let Some(&id) = self.plan_cache.get(sql) {
      return Ok(id);
    }
    let plan = bind_sql(
      self.catalog.as_ref(),
      self.bind_ctx.clone(),
      self.role_ctx,
      sql,
    )
    .map_err(|err| PlError::raise(err.sqlstate(), err.to_string()))?;
    let id = self.plan_li.len();
    self.plan_li.push(Rc::new(plan));
    self.plan_cache.insert(sql.to_owned(), id);
    Ok(id)
  }

  /// Executes one prepared statement with bound parameters.
  pub(crate) async fn execute_plan(
    &mut self,
    plan_id: usize,
    param_li: &[OwnedDatum],
  ) -> PlResult<SqlOutcome> {
    let Some(plan) = self.plan_li.get(plan_id).cloned() else {
      return Err(PlError::raise("XX000", "unknown PL/pgSQL prepared plan"));
    };
    self.execute_bound(plan, param_li).await
  }

  /// Executes one bound plan against the live transaction.
  pub(crate) fn execute_bound<'a>(
    &'a mut self,
    plan: Rc<PlanIr>,
    param_li: &'a [OwnedDatum],
  ) -> Pin<Box<impl Future<Output = PlResult<SqlOutcome>> + 'a>> {
    // Table privileges are enforced before the plan reaches storage. A plan
    // may pre-run data-modifying CTEs, so checking inside the executor would
    // let an unauthorized target be written before the violation surfaced.
    let priv_res = check_plan_table_priv_with_transition(
      &self.engine,
      &self.auth,
      Some(self.catalog.as_ref()),
      &plan,
      self.transition_table_map.as_deref(),
    )
    .map_err(pl_diag);
    Box::pin(async move {
      priv_res?;
      let ctx = self.bridge();
      match plan.stmt_kind() {
        StmtKind::Select => {
          let output_li = plan.output_li().to_vec();
          let name_li = plan.name_li().to_vec();
          let row_li = execute_query_plan_rc(&ctx, plan, param_li.to_vec(), None)
            .await
            .map_err(pl_diag)?;
          let column_li = column_desc(&output_li, &name_li);
          let tag = format!("SELECT {}", row_li.len());
          Ok(SqlOutcome {
            tag,
            column_li,
            row_li,
          })
        }
        StmtKind::Insert | StmtKind::Update | StmtKind::Delete | StmtKind::Merge => {
          let root = plan.root();
          let raw = String::new();
          let out = run_dml(&ctx, &plan, root, param_li, false, &raw)
            .await
            .map_err(pl_diag)?;
          let column_li = column_desc(plan.output_li(), plan.name_li());
          let tag = match plan.stmt_kind() {
            StmtKind::Insert => format!("INSERT 0 {}", out.affected_cnt),
            StmtKind::Update => format!("UPDATE {}", out.affected_cnt),
            StmtKind::Delete => format!("DELETE {}", out.affected_cnt),
            StmtKind::Merge => format!("MERGE {}", out.affected_cnt),
            _ => out.tag,
          };
          Ok(SqlOutcome {
            tag,
            column_li,
            row_li: out.row_li,
          })
        }
        StmtKind::Ddl => Err(PlError::raise(
          "0A000",
          "DDL plan reached the routine execution path",
        )),
        StmtKind::Explain => Err(PlError::raise(
          "0A000",
          "EXPLAIN is not supported inside a routine",
        )),
        StmtKind::Copy => Err(PlError::raise(
          "0A000",
          "COPY is not supported inside a routine",
        )),
      }
    })
  }

  /// Reloads the database scope and refreshes the cached binder catalog when evicted.
  async fn ensure_live_catalog(&mut self) -> PlResult<()> {
    let cold = self
      .engine
      .ensure_db_loaded(self.auth.tenant_id, self.auth.db_id, self.budget)
      .await
      .map_err(|err| PlError::raise("XX000", err.to_string()))?;
    if cold {
      let catalog = self.reload_catalog().map_err(pl_diag)?;
      self.refresh_catalog(catalog);
      return Ok(());
    }
    // A loader that finds no stored descriptor evicts the scope and reports
    // `false`; skipping the check here would misreport the removed database as
    // a missing object or routine.
    if self
      .engine
      .catalog
      .dir
      .borrow()
      .database_meta(self.auth.tenant_id, self.auth.db_id)
      .is_none()
    {
      return Err(pl_diag(self.undefined_db_error()));
    }
    Ok(())
  }

  /// Executes one SQL statement, including utility commands.
  pub(crate) async fn execute_sql(
    &mut self,
    sql: &str,
    param_li: &[OwnedDatum],
  ) -> PlResult<SqlOutcome> {
    self.ensure_live_catalog().await?;
    if is_pl_utility_ddl(sql) {
      return self.execute_ddl(sql).await;
    }
    let plan_id = self.prepare_sql(sql)?;
    self.execute_plan(plan_id, param_li).await
  }

  /// Executes one DDL/utility statement through the shared DDL dispatcher.
  fn execute_ddl<'a>(
    &'a mut self,
    sql: &'a str,
  ) -> Pin<Box<impl Future<Output = PlResult<SqlOutcome>> + 'a>> {
    Box::pin(async move {
      let ctx = self.bridge();
      let plugin = PluginDdl {
        engine: self.engine.as_ref(),
        auth: &self.auth,
        txn: None,
        budget: self.budget,
      };
      let tag = try_exec_ddl(
        plugin,
        Some(Rc::clone(&self.txn)),
        self.catalog.as_ref(),
        Some(&ctx),
        sql,
        true,
      )
      .await
      .map_err(pl_diag)?
      .ok_or_else(|| PlError::raise("0A000", "unsupported utility statement in routine"))?;
      self.ddl_changed = true;
      // A same-transaction DDL may advance descriptors, so reload the catalog
      // before binding later statements against stale metadata. A reload
      // failure is a real database error, not a stale catalog to ignore.
      let catalog = self.reload_catalog().map_err(pl_diag)?;
      self.refresh_catalog(catalog);
      Ok(SqlOutcome::tagged(tag))
    })
  }

  /// Rebuilds the binder catalog from the live directory.
  ///
  /// The caller has already run `ensure_db_loaded`, so the authoritative
  /// `DatabaseMeta` is resident; a missing row is a real database error rather
  /// than a reason to fabricate a default descriptor.
  fn reload_catalog(&self) -> PgResult<Rc<EmbedCatalog>> {
    let db = self
      .engine
      .catalog
      .dir
      .borrow()
      .database_meta(self.auth.tenant_id, self.auth.db_id)
      .cloned()
      .ok_or_else(|| self.undefined_db_error())?;
    Ok(Rc::new(self.engine.build_catalog_snapshot(
      self.auth.tenant_id,
      self.auth.db_id,
      db,
      self.auth.role_id,
      u32::try_from(self.backend_pid).ok().filter(|pid| *pid != 0),
    )))
  }

  /// The `3D000` diagnostic for a database missing from the live directory.
  fn undefined_db_error(&self) -> Box<anydb_pg_err::PgDiag> {
    pg_error(
      SQLSTATE_UNDEFINED_DATABASE,
      format!("database \"{}\" does not exist", self.auth.db_name),
    )
  }

  /// Opens the live streaming cursor of one query.
  pub(crate) fn open_query_cursor<'a>(
    &'a mut self,
    sql: &'a str,
    param_li: &'a [OwnedDatum],
  ) -> Pin<Box<impl Future<Output = PlResult<EmbedCursor<B>>> + 'a>> {
    Box::pin(async move {
      self.ensure_live_catalog().await?;
      let plan = Rc::new(
        bind_sql(
          self.catalog.as_ref(),
          self.bind_ctx.clone(),
          self.role_ctx,
          sql,
        )
        .map_err(|err| PlError::raise(err.sqlstate(), err.to_string()))?,
      );
      if plan.stmt_kind() != StmtKind::Select {
        let outcome = self.execute_bound(plan, param_li).await?;
        return Ok(EmbedCursor::rows(outcome));
      }
      // The stream pre-runs data-modifying CTEs before compiling the query, so
      // the privilege guard must run before the stream is built.
      check_plan_table_priv_with_transition(
        &self.engine,
        &self.auth,
        Some(self.catalog.as_ref()),
        &plan,
        self.transition_table_map.as_deref(),
      )
      .map_err(pl_diag)?;
      let col_name_li = Rc::new(
        plan
          .output_li()
          .iter()
          .map(|out| {
            plan
              .name_li()
              .get(out.name_id as usize)
              .map_or_else(String::new, |name| name.as_str().to_owned())
          })
          .collect::<Vec<_>>(),
      );
      let col_ty_li = Rc::new(
        plan
          .output_li()
          .iter()
          .map(|out| out.sql_type)
          .collect::<Vec<_>>(),
      );
      let col_tymod_li = Rc::new(
        plan
          .output_li()
          .iter()
          .map(|out| out.type_mod)
          .collect::<Vec<_>>(),
      );
      let ctx = self.bridge();
      let stream = prepare_query_stream_rc(
        &ctx,
        plan,
        param_li.to_vec(),
        StreamInit {
          explicit: true,
          max_row: None,
          schema_fence: None,
          fence_armed: false,
          col_name_li: Rc::clone(&col_name_li),
          col_ty_li,
          col_tymod_li,
        },
      )
      .await
      .map_err(pl_diag)?;
      Ok(EmbedCursor::stream(stream, col_name_li))
    })
  }

  /// Evaluates one `HostOp` with already evaluated arguments.
  pub(crate) async fn eval_op(
    &mut self,
    op: &HostOp,
    arg_li: &[OwnedDatum],
  ) -> PlResult<OwnedDatum> {
    super::row_expr::eval_host_op(self, op, arg_li).await
  }

  /// Evaluates one trigger `WHEN` or `CHECK` expression.
  pub(crate) fn eval_row_expr(
    &mut self,
    meta: &TableMeta,
    expr_sql: &str,
    old: Option<&anydb_trigger::RowImage>,
    new: Option<&anydb_trigger::RowImage>,
  ) -> PlResult<OwnedDatum> {
    self.row_eval.eval(meta, expr_sql, old, new)
  }

  /// Mounts one transition alias on this host.
  pub(crate) fn mount_transition_table(
    &mut self,
    alias: &str,
    base_meta: &TableMeta,
    row_li: Vec<DataRow>,
  ) {
    let lower = alias.to_ascii_lowercase();
    let table_id = if let Some((existing, _)) = self.transition_map.get(&lower) {
      existing.table_id
    } else {
      let id = TableId::new(self.next_transition_id);
      self.next_transition_id = self.next_transition_id.saturating_sub(1);
      id
    };
    let mut meta = base_meta.clone();
    meta.name = LocalHipStr::from(lower.as_str());
    meta.schema_id = DEFAULT_SCHEMA_ID;
    meta.table_id = table_id;
    self.transition_map.insert(lower, (meta, row_li));
    self.rebuild_transition_catalog();
    self.plan_cache.clear();
    self.plan_li.clear();
  }

  /// Removes one transition alias.
  pub(crate) fn unmount_transition_table(&mut self, alias: &str) {
    self.transition_map.remove(&alias.to_ascii_lowercase());
    self.rebuild_transition_catalog();
    self.plan_cache.clear();
    self.plan_li.clear();
  }

  fn rebuild_transition_catalog(&mut self) {
    if self.transition_map.is_empty() {
      self.catalog = Rc::clone(&self.base_catalog);
      self.transition_table_map = None;
      return;
    }
    // Reuse the resident copy while this host owns it exclusively, so repeated
    // mounts patch `table_li` in place instead of deep-copying the base catalog;
    // a copy held by a live bridge forks from the base snapshot once.
    let resident = replace(&mut self.catalog, Rc::clone(&self.base_catalog));
    let mut next_catalog = Rc::unwrap_or_clone(resident);
    let mut table_map = HashMap::default();
    for (meta, row_li) in self.transition_map.values() {
      next_catalog
        .table_li
        .retain(|snap| snap.meta.table_id != meta.table_id);
      next_catalog
        .table_li
        .push(TableSnapshot::from_meta(meta.clone()));
      table_map.insert(meta.table_id, (meta.clone(), row_li.clone()));
    }
    self.catalog = Rc::new(next_catalog);
    self.transition_table_map = Some(Rc::new(table_map));
  }

  /// Current savepoint depth.
  pub(crate) fn sp_depth(&self) -> usize {
    self.savepoint_li.len()
  }

  /// Reserves distributed sequence batches required by a PL/pgSQL host operation.
  pub(crate) async fn refill_sequence_pending(&self) -> PlResult<()> {
    if self.abort.is_aborted() {
      return Err(PlError::raise(
        "57014",
        "canceling statement due to user request",
      ));
    }
    self
      .engine
      .refill_sequence_pending_for(&self.sequence, self.budget)
      .await
      .map_err(|err| PlError::raise("XX000", err.to_string()))?;
    self.sequence.borrow_mut().reset_eval_cursor();
    Ok(())
  }
}

impl<B: KvClient> RoutineHostSpi for EmbedRoutineHost<B> {
  type Cursor = EmbedCursor<B>;
  type Plan = usize;

  async fn prepare(&mut self, sql: &str, _arg_li: &[OwnedDatum]) -> VmResult<Self::Plan> {
    self.prepare_sql(sql).map_err(vm_error)
  }

  async fn exec_plan(&mut self, plan: &Self::Plan) -> VmResult<u64> {
    loop {
      match self.execute_plan(*plan, &[]).await {
        Ok(outcome) => return Ok(u64::try_from(outcome.row_count()).unwrap_or(u64::MAX)),
        Err(PlError::SequenceRefill) => self.refill_sequence_pending().await.map_err(vm_error)?,
        Err(err) => return Err(vm_error(err)),
      }
    }
  }

  async fn open_cursor_plan(&mut self, plan: Self::Plan) -> VmResult<Self::Cursor> {
    let Some(bound) = self.plan_li.get(plan).cloned() else {
      return Err(vm_error(PlError::raise("XX000", "unknown prepared plan")));
    };
    loop {
      match self.execute_bound(bound.clone(), &[]).await {
        Ok(outcome) => return Ok(EmbedCursor::rows(outcome)),
        Err(PlError::SequenceRefill) => self.refill_sequence_pending().await.map_err(vm_error)?,
        Err(err) => return Err(vm_error(err)),
      }
    }
  }

  async fn exec_sql(&mut self, sql: &str, arg_li: &[OwnedDatum]) -> VmResult<u64> {
    loop {
      match self.execute_sql(sql, arg_li).await {
        Ok(outcome) => return Ok(u64::try_from(outcome.row_count()).unwrap_or(u64::MAX)),
        Err(PlError::SequenceRefill) => self.refill_sequence_pending().await.map_err(vm_error)?,
        Err(err) => return Err(vm_error(err)),
      }
    }
  }

  async fn open_cursor(&mut self, sql: &str, arg_li: &[OwnedDatum]) -> VmResult<Self::Cursor> {
    loop {
      match self.open_query_cursor(sql, arg_li).await {
        Ok(cursor) => return Ok(cursor),
        Err(PlError::SequenceRefill) => self.refill_sequence_pending().await.map_err(vm_error)?,
        Err(err) => return Err(vm_error(err)),
      }
    }
  }

  async fn close_cursor(&mut self, _cursor: Self::Cursor) -> VmResult<()> {
    Ok(())
  }

  async fn eval_host_op(&mut self, op: &HostOp, arg_li: &[OwnedDatum]) -> VmResult<OwnedDatum> {
    loop {
      match self.eval_op(op, arg_li).await {
        Ok(val) => return Ok(val),
        Err(PlError::SequenceRefill) => self.refill_sequence_pending().await.map_err(vm_error)?,
        Err(err) => return Err(vm_error(err)),
      }
    }
  }

  async fn push_savepoint(&mut self) -> VmResult<()> {
    self.push_live_sp().await.map_err(vm_error)
  }

  async fn release_savepoint(&mut self) -> VmResult<()> {
    self.release_live_sp().await.map_err(vm_error)
  }

  async fn rollback_savepoint(&mut self) -> VmResult<()> {
    self.rollback_live_sp().await.map_err(vm_error)
  }

  fn savepoint_depth(&self) -> usize {
    self.sp_depth()
  }

  async fn commit(&mut self) -> VmResult<()> {
    self.commit_live_txn().await.map_err(vm_error)
  }

  async fn rollback(&mut self) -> VmResult<()> {
    self.rollback_live_txn().await.map_err(vm_error)
  }

  async fn emit_notice(&mut self, diagnostic: Diagnostic) -> VmResult<()> {
    let level = anydb_plpgsql::notice_level(diagnostic.sqlstate.to_string().as_str());
    self
      .notice_li
      .push((level, diagnostic.message.as_str().to_owned()));
    Ok(())
  }

  async fn checkpoint(&mut self) -> VmResult<()> {
    if self.abort.is_aborted() {
      return Err(vm_error(PlError::raise(
        "57014",
        "canceling statement due to user request",
      )));
    }
    cpu::checkpoint().map_err(|err| vm_error(PlError::raise(err.sqlstate(), err.to_string())))?;
    if let Some(kind) = self.budget.expired_kind(Instant::now()) {
      return Err(vm_error(PlError::raise(kind.sqlstate(), kind.message())));
    }
    // A long PL loop runs entirely on one core, so hand the scheduler a slice
    // boundary instead of freezing sibling OLTP traffic.
    if hio::need_preempt() {
      hio::maybe_yield().await;
    }
    Ok(())
  }
}

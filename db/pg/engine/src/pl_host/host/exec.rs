//! SQL preparation, plan execution and utility statement dispatch.

use core::mem::size_of;

use anydb_base::DatabaseId;
use anydb_plan::PlanNode;
use hio_exec::cold_pin;

use super::{spi::is_set_constraints_sql, *};
#[cfg(feature = "cron")]
use crate::sql::dml_host::try_exec_pl_cron_run_details_delete;
use crate::{
  engine::{OrgId, RoleId},
  sql::{
    cold_boxed,
    dml_host::{try_exec_pl_view_dml, view_dml_describe_sql},
  },
};

fn plan_weight_bytes(sql: &str, kind: &CachedPlanKind) -> usize {
  let base = size_of::<u64>()
    .saturating_add(size_of::<CachedPlan>())
    .saturating_add(sql.len());
  match kind {
    CachedPlanKind::Bound(plan) => base
      .saturating_add(size_of::<Rc<PlanIr>>())
      .saturating_add(size_of::<PlanIr>())
      .saturating_add(plan.node_li.len().saturating_mul(size_of::<PlanNode>()))
      .saturating_add(plan.expr_node_li.len().saturating_mul(24)),
    CachedPlanKind::SqlText(text) => base.saturating_add(text.len()),
  }
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> EmbedRoutineHost<B, P> {
  /// Clones this host without requiring `P: Clone` (shared state sits behind `Rc`).
  pub(crate) fn clone_host(&self) -> Self {
    Self {
      engine: Rc::clone(&self.engine),
      auth: Rc::clone(&self.auth),
      outer_superuser: self.outer_superuser,
      login_role_name: Rc::clone(&self.login_role_name),
      bypass_rls: Rc::clone(&self.bypass_rls),
      base_catalog: Rc::clone(&self.base_catalog),
      catalog: Rc::clone(&self.catalog),
      bind_ctx: Rc::clone(&self.bind_ctx),
      role_ctx: Rc::clone(&self.role_ctx),
      txn: self.txn.clone(),
      gin_pending: Rc::clone(&self.gin_pending),
      hnsw_pending: Rc::clone(&self.hnsw_pending),
      fk_ref_cache: Rc::clone(&self.fk_ref_cache),
      explicit_txn: self.explicit_txn,
      sequence: Rc::clone(&self.sequence),
      guc: Rc::clone(&self.guc),
      guc_update_li: Rc::clone(&self.guc_update_li),
      effect: Rc::clone(&self.effect),
      listening_channel_li: Rc::clone(&self.listening_channel_li),
      backend_pid: self.backend_pid,
      tier2_id: self.tier2_id,
      stmt_now_micro: self.stmt_now_micro,
      budget: self.budget,
      abort: self.abort.clone(),
      lock_timeout_ms: self.lock_timeout_ms,
      isolation: self.isolation,
      txn_start_ts: self.txn_start_ts,
      overlay_empty: self.overlay_empty,
      notice_li: Rc::clone(&self.notice_li),
      savepoint_li: Rc::clone(&self.savepoint_li),
      next_sp_id: Rc::clone(&self.next_sp_id),
      txn_ended: Rc::clone(&self.txn_ended),
      ddl_changed: Rc::clone(&self.ddl_changed),
      transition_map: Rc::clone(&self.transition_map),
      transition_table_map: Rc::clone(&self.transition_table_map),
      next_transition_id: Rc::clone(&self.next_transition_id),
      after_trigger: Rc::clone(&self.after_trigger),
      plugin_txn: Rc::clone(&self.plugin_txn),
      index_overlay: Rc::clone(&self.index_overlay),
      plan_cache: Rc::clone(&self.plan_cache),
      next_plan_id: Rc::clone(&self.next_plan_id),
      row_eval: Rc::clone(&self.row_eval),
      trampoline: self.trampoline.clone(),
      call_depth: Rc::clone(&self.call_depth),
    }
  }

  fn next_plan_handle_id(&self) -> u64 {
    let id = self.next_plan_id.get();
    self.next_plan_id.set(id.wrapping_add(1).max(1));
    id
  }

  fn insert_cached_plan(&self, sql: &str, kind: CachedPlanKind) -> EmbedPlanHandle {
    let sql_hash = hash64(sql.as_bytes());
    let id = self.next_plan_handle_id();
    let weight = plan_weight_bytes(sql, &kind);
    let entry = CachedPlan {
      id,
      sql: sql.to_owned(),
      kind,
    };
    let mut slot = self.plan_cache.borrow_mut();
    let cache = match slot.as_mut() {
      Some(cache) => cache,
      None => {
        let Ok(created) = WSieve::try_new(PLAN_CACHE_CAP, PLAN_CACHE_BYTE_CAP) else {
          return EmbedPlanHandle { sql_hash, id };
        };
        slot.insert(created)
      }
    };
    if weight > cache.max_weight() {
      cache.remove(&sql_hash);
    } else {
      let _ = cache.insert_on_evict(sql_hash, entry, weight, |_, _, _| {});
    }
    EmbedPlanHandle { sql_hash, id }
  }

  fn cached_plan(&self, sql: &str) -> Option<Rc<PlanIr>> {
    let sql_hash = hash64(sql.as_bytes());
    let mut slot = self.plan_cache.borrow_mut();
    let entry = slot.as_mut()?.get(&sql_hash)?;
    if entry.sql != sql {
      return None;
    }
    match &entry.kind {
      CachedPlanKind::Bound(plan) => Some(Rc::clone(plan)),
      CachedPlanKind::SqlText(_) => None,
    }
  }

  pub(in crate::pl_host) fn has_valid_plan(&self, handle: &EmbedPlanHandle) -> bool {
    self
      .plan_cache
      .borrow()
      .as_ref()
      .and_then(|cache| cache.peek(&handle.sql_hash))
      .is_some_and(|entry| entry.id == handle.id)
  }

  pub(in crate::pl_host) fn lookup_handle(
    &self,
    handle: &EmbedPlanHandle,
  ) -> Option<CachedPlanKind> {
    let mut slot = self.plan_cache.borrow_mut();
    slot
      .as_mut()?
      .get(&handle.sql_hash)
      .filter(|entry| entry.id == handle.id)
      .map(|entry| entry.kind.clone())
  }

  pub(in crate::pl_host) fn prepare_handle(&self, sql: &str) -> PlResult<EmbedPlanHandle> {
    let sql_hash = hash64(sql.as_bytes());
    {
      let mut slot = self.plan_cache.borrow_mut();
      if let Some(entry) = slot.as_mut().and_then(|cache| cache.get(&sql_hash))
        && entry.sql == sql
      {
        return Ok(EmbedPlanHandle {
          sql_hash,
          id: entry.id,
        });
      }
    }
    let is_view_dml = {
      let catalog = self.catalog.borrow();
      let auth = self.auth.borrow();
      let guc = self.guc.borrow();
      view_dml_describe_sql(&self.engine, &catalog, &auth, &guc, sql).is_some()
    };
    if is_set_constraints_sql(sql)
      || is_pl_utility_ddl(sql)
      || self.is_nested_routine_candidate(sql)
      || is_view_dml
    {
      return Ok(self.insert_cached_plan(sql, CachedPlanKind::SqlText(sql.to_owned())));
    }
    self.prepare_sql(sql).map(|(handle, _)| handle)
  }

  /// Binds one SQL statement, caching the compiled plan in `WSieve`.
  pub(crate) fn prepare_sql(&self, sql: &str) -> PlResult<(EmbedPlanHandle, Rc<PlanIr>)> {
    let sql_hash = hash64(sql.as_bytes());
    {
      let mut slot = self.plan_cache.borrow_mut();
      if let Some(entry) = slot.as_mut().and_then(|cache| cache.get(&sql_hash))
        && entry.sql == sql
        && let CachedPlanKind::Bound(plan) = &entry.kind
      {
        return Ok((
          EmbedPlanHandle {
            sql_hash,
            id: entry.id,
          },
          Rc::clone(plan),
        ));
      }
    }
    let plan = {
      let catalog = Rc::clone(&self.catalog.borrow());
      let bind_ctx = self.bind_ctx.borrow().clone();
      let role_ctx = self.role_ctx.get();
      bind_sql(catalog.as_ref(), bind_ctx, role_ctx, sql)
    }
    .map_err(|err| PlError::raise(err.sqlstate(), err.to_string()))?;
    let plan_rc = Rc::new(plan);
    let handle = self.insert_cached_plan(sql, CachedPlanKind::Bound(Rc::clone(&plan_rc)));
    Ok((handle, plan_rc))
  }

  /// Executes one bound plan against the live transaction on the trampoline.
  pub(crate) async fn execute_bound(
    &self,
    plan: Rc<PlanIr>,
    param_li: Vec<OwnedDatum>,
  ) -> PlResult<SqlOutcome> {
    // Table privileges are enforced before the plan reaches storage. A plan
    // may pre-run data-modifying CTEs, so checking inside the executor would
    // let an unauthorized target be written before the violation surfaced.
    {
      let auth = self.auth.borrow();
      let catalog = self.catalog.borrow();
      let transition = self.transition_table_map.borrow();
      check_plan_table_priv_with_transition(
        &self.engine,
        &auth,
        Some(catalog.as_ref()),
        &plan,
        transition.as_deref(),
        self.backend_pid,
      )
      .map_err(pl_diag)?;
    }
    let owned = self.owned_bridge();
    let trampoline = self.trampoline.clone();
    // Single heap boundary required by `RoutineTrampoline::run_boxed` (`Pin<Box<dyn Future>>`
    // up to 256 nested frames); `cold_boxed` keeps the unboxed temporary off the debug frame.
    trampoline
      .run_boxed(cold_boxed(move || async move {
        let ctx = owned.as_bridge();
        match plan.stmt_kind() {
          StmtKind::Select => {
            let output_li = plan.output_li().to_vec();
            let name_li = plan.name_li().to_vec();
            let row_li = execute_query_plan_rc(&ctx, plan, param_li, None)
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
            let out = run_dml(&ctx, &plan, root, &param_li, false)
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
      }))
      .await
  }

  /// Reloads the database scope and refreshes the cached binder catalog when evicted.
  #[inline(never)]
  pub(super) async fn ensure_live_catalog(&self) -> PlResult<()> {
    let (org_id, db_id) = {
      let auth = self.auth.borrow();
      (
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
      )
    };
    let cold = cold_pin(|| self.engine.ensure_db_loaded(org_id, db_id, self.budget))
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
      .database_meta(org_id, db_id)
      .is_none()
    {
      return Err(pl_diag(self.undefined_db_error()));
    }
    Ok(())
  }

  /// Executes one SQL statement, including utility commands and nested routines.
  #[inline(never)]
  pub(crate) async fn execute_sql(
    &mut self,
    sql: &str,
    param_li: &[OwnedDatum],
  ) -> PlResult<SqlOutcome> {
    cold_pin(|| self.ensure_live_catalog()).await?;
    if let Some(plan) = self.cached_plan(sql) {
      return self.execute_bound(plan, param_li.to_vec()).await;
    }
    if is_set_constraints_sql(sql) {
      return cold_pin(|| self.execute_set_constraints(sql.to_owned())).await;
    }
    if is_pl_utility_ddl(sql) {
      return cold_pin(|| self.execute_ddl(sql.to_owned())).await;
    }
    if let Some(outcome) = cold_pin(|| self.try_execute_nested_routine(sql, param_li)).await? {
      return Ok(outcome);
    }
    #[cfg(feature = "cron")]
    {
      let owned = self.owned_bridge();
      let ctx = owned.as_bridge();
      let catalog = Rc::clone(&self.catalog.borrow());
      if let Some(outcome) =
        cold_pin(|| try_exec_pl_cron_run_details_delete(self, &ctx, &catalog, sql, param_li))
          .await
          .map_err(pl_diag)?
      {
        return Ok(outcome);
      }
    }
    {
      let owned = self.owned_bridge();
      let ctx = owned.as_bridge();
      let catalog = Rc::clone(&self.catalog.borrow());
      if let Some(outcome) = cold_pin(|| try_exec_pl_view_dml(self, &ctx, &catalog, sql, param_li))
        .await
        .map_err(pl_diag)?
      {
        return Ok(outcome);
      }
    }
    let (_, plan) = self.prepare_sql(sql)?;
    self.execute_bound(plan, param_li.to_vec()).await
  }

  /// Executes `SET CONSTRAINTS ...` inside a PL/pgSQL routine or trigger.
  async fn execute_set_constraints(&self, sql: String) -> PlResult<SqlOutcome> {
    let mut host = self.clone_host();
    let trampoline = self.trampoline.clone();
    // Single heap boundary required by `RoutineTrampoline::run_boxed` (`Pin<Box<dyn Future>>`
    // up to 256 nested frames); `cold_boxed` keeps the unboxed temporary off the debug frame.
    trampoline
      .run_boxed(cold_boxed(move || async move {
        let engine = Rc::clone(&host.engine);
        let after_trigger = Rc::clone(&host.after_trigger);
        let (org_id, db_id) = {
          let auth = host.auth.borrow();
          (
            OrgId::new(auth.tenant_id.get()),
            DatabaseId::new(auth.db_id.get()),
          )
        };
        let budget = host.budget;
        let abort = host.abort.clone();
        engine
          .tier2
          .apply_set_constraints(
            &engine,
            SetConstraintsReq {
              org_id,
              db_id,
              after_trigger: &after_trigger,
              host: &mut host,
              sql: &sql,
              budget,
              abort: &abort,
            },
          )
          .await
          .map_err(|err| PlError::raise(err.sqlstate_code(), err.to_string()))?;
        Ok(SqlOutcome::tagged("SET CONSTRAINTS"))
      }))
      .await
  }

  /// Executes one DDL/utility statement through the shared DDL dispatcher.
  async fn execute_ddl(&self, sql: String) -> PlResult<SqlOutcome> {
    let host = self.clone_host();
    let in_subtxn = !host.savepoint_li.borrow().is_empty();
    let owned = self.owned_bridge();
    let trampoline = self.trampoline.clone();
    // Single heap boundary required by `RoutineTrampoline::run_boxed` (`Pin<Box<dyn Future>>`
    // up to 256 nested frames); `cold_boxed` keeps the unboxed temporary off the debug frame.
    trampoline
      .run_boxed(cold_boxed(move || async move {
        let ctx = owned.as_bridge();
        if in_subtxn
          && !is_subtxn_ddl_safe(
            ctx.engine,
            OrgId::new(ctx.auth.tenant_id.get()),
            DatabaseId::new(ctx.auth.db_id.get()),
            &sql,
          )
        {
          return Err(PlError::raise(
            "0A000",
            "DDL statement is not supported inside a PL/pgSQL EXCEPTION subtransaction",
          ));
        }
        let plugin = PluginDdl {
          engine: ctx.engine,
          auth: ctx.auth,
          txn: Some(&owned.plugin_txn),
          budget: ctx.budget,
        };
        let (tag, effect) = try_exec_ddl(
          plugin,
          Some(ctx.txn.clone()),
          owned.catalog.as_ref(),
          (Some(&ctx), Some(&owned.index_overlay)),
          &sql,
          true,
        )
        .await
        .map_err(pl_diag)?
        .ok_or_else(|| PlError::raise("0A000", "unsupported utility statement in routine"))?;
        if effect.publishes() {
          host.ddl_changed.set(true);
        }
        host.fk_ref_cache.borrow_mut().clear();
        // A same-transaction DDL may advance descriptors, so reload the catalog
        // before binding later statements against stale metadata. A reload
        // failure is a real database error, not a stale catalog to ignore.
        let catalog = host.reload_catalog().map_err(pl_diag)?;
        host.refresh_catalog(catalog);
        Ok(SqlOutcome::tagged(tag))
      }))
      .await
  }

  /// Rebuilds the binder catalog from the live directory.
  ///
  /// The caller has already run `ensure_db_loaded`, so the authoritative
  /// `DatabaseMeta` is resident; a missing row is a real database error rather
  /// than a reason to fabricate a default descriptor.
  pub(in crate::pl_host) fn reload_catalog(&self) -> PgResult<Rc<EmbedCatalog>> {
    let (org_id, db_id, role_id) = {
      let auth = self.auth.borrow();
      (
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        RoleId::new(auth.principal_id.get()),
      )
    };
    let db = self
      .engine
      .catalog
      .dir
      .borrow()
      .database_meta(org_id, db_id)
      .cloned()
      .ok_or_else(|| self.undefined_db_error())?;
    let mut catalog = self.engine.build_catalog_snapshot(
      org_id,
      db_id,
      db,
      role_id,
      u32::try_from(self.backend_pid).ok().filter(|pid| *pid != 0),
    );
    self
      .index_overlay
      .borrow()
      .apply_to(org_id, db_id, &mut catalog)?;
    Ok(Rc::new(catalog))
  }

  /// The `3D000` diagnostic for a database missing from the live directory.
  fn undefined_db_error(&self) -> Box<anydb_base::PgDiag> {
    let db_name = self.auth.borrow().db_name.clone();
    pg_error(
      SQLSTATE_UNDEFINED_DATABASE,
      format!("database \"{db_name}\" does not exist"),
    )
  }

  /// Opens a cursor (streaming for `Select`, materialized for non-`Select`) from a bound plan.
  #[inline(never)]
  pub(crate) async fn open_cursor_for_plan(
    &self,
    plan: Rc<PlanIr>,
    param_li: Vec<OwnedDatum>,
  ) -> PlResult<EmbedCursor<B, P>> {
    if plan.stmt_kind() != StmtKind::Select {
      let outcome = self.execute_bound(plan, param_li).await?;
      return Ok(EmbedCursor::rows(outcome));
    }
    let host = self.clone_host();
    let trampoline = self.trampoline.clone();
    // Single heap boundary required by `RoutineTrampoline::run_boxed` (`Pin<Box<dyn Future>>`
    // up to 256 nested frames); `cold_boxed` keeps the unboxed temporary off the debug frame.
    trampoline
      .run_boxed(cold_boxed(move || async move {
        // The stream pre-runs data-modifying CTEs before compiling the query, so
        // the privilege guard must run before the stream is built.
        {
          let auth = host.auth.borrow();
          let catalog = host.catalog.borrow();
          let transition = host.transition_table_map.borrow();
          check_plan_table_priv_with_transition(
            &host.engine,
            &auth,
            Some(catalog.as_ref()),
            &plan,
            transition.as_deref(),
            host.backend_pid,
          )
          .map_err(pl_diag)?;
        }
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
        let owned = host.owned_bridge();
        let ctx = owned.as_bridge();
        let stream = prepare_query_stream_rc(
          &ctx,
          plan,
          param_li,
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
      }))
      .await
  }

  /// Opens the live streaming cursor of one query, reusing the cached plan when present.
  #[inline(never)]
  pub(crate) async fn open_query_cursor(
    &self,
    sql: &str,
    param_li: &[OwnedDatum],
  ) -> PlResult<EmbedCursor<B, P>> {
    let mut host = self.clone_host();
    cold_pin(|| host.ensure_live_catalog()).await?;
    if let Some(plan) = host.cached_plan(sql) {
      return host.open_cursor_for_plan(plan, param_li.to_vec()).await;
    }
    let param_owned = param_li.to_vec();
    if let Some(outcome) = cold_pin(|| host.try_execute_nested_routine(sql, &param_owned)).await? {
      return Ok(EmbedCursor::rows(outcome));
    }
    let (_, plan) = host.prepare_sql(sql)?;
    host.open_cursor_for_plan(plan, param_owned).await
  }
}

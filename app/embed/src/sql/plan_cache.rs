//! Bound plan cache and plan lookup over the shared `anydb_plan` cache.

use anydb_base::{EngineKind, SQLSTATE_UNDEFINED_SCHEMA};

use super::{prelude::*, tier2::Tier2ExecReq, *};

impl EmbedSqlSession {
  pub(super) fn ensure_plan_cache(&mut self, epoch: u64) {
    if self.plan_cache.is_none() || self.plan_cache_epoch != epoch {
      self.plan_cache = Some(shared_plan_cache(PLAN_CACHE_CAP));
      self.plan_cache_epoch = epoch;
    }
  }

  pub(super) fn effective_time_zone(&self) -> String {
    self
      .guc
      .get("timezone")
      .cloned()
      .unwrap_or_else(|| self.default_guc("timezone"))
  }

  /// Session facts that make a cached plan invalid when they change.
  fn plan_scope(&self, epoch: u64) -> PlanScope {
    let search_path = self
      .guc
      .get("search_path")
      .map_or("\"$user\", public", String::as_str);
    let tz = self.guc.get("timezone").map_or(TIME_ZONE, String::as_str);
    PlanScope::new(
      EngineKind::Pg,
      epoch,
      self.auth.tenant_id,
      self.auth.db_id,
      self.auth.role_id,
      self.bypass_rls,
    )
    .with_path(search_path)
    .with_time_zone(tz)
  }

  fn plan_key(&self, epoch: u64, sql: &str) -> PlanKey {
    PlanKey::new(self.plan_scope(epoch), Vec::new(), sql)
  }

  pub(super) fn lookup_plan_cache(&mut self, epoch: u64, sql: &str) -> Option<Rc<CachedPlanEntry>> {
    self.ensure_plan_cache(epoch);
    let key = self.plan_key(epoch, sql);
    self.lookup_plan_cache_key(&key)
  }

  fn lookup_plan_cache_key(&self, key: &PlanKey) -> Option<Rc<CachedPlanEntry>> {
    self
      .plan_cache
      .as_ref()
      .and_then(|cache| cache.borrow_mut().get(key))
  }

  pub(super) fn build_cached_entry(
    &self,
    sql: &str,
    plan: Rc<PlanIr>,
    can_fast_exec: bool,
    catalog: &EmbedCatalog,
  ) -> Rc<CachedPlanEntry> {
    let point_fast = PointSelectFastPlan::build(&plan, catalog, &self.engine);
    let point_update = PointUpdateFastPlan::build(&plan, catalog, &self.engine, &self.auth);
    let name_li = plan.name_li();
    let col_name_li: Vec<String> = plan
      .output_li()
      .iter()
      .map(|out| {
        name_li
          .get(out.name_id as usize)
          .map_or_else(String::new, |col_name| col_name.as_str().to_owned())
      })
      .collect();
    let col_ty_li: Vec<SqlType> = plan.output_li().iter().map(|out| out.sql_type).collect();
    let col_tymod_li: Vec<i32> = plan.output_li().iter().map(|out| out.type_mod).collect();
    let inferred_param_li: Vec<u32> = plan
      .param_li()
      .iter()
      .map(|info| {
        if info.sql_type == SqlType::Unknown {
          OidMap::oid(SqlType::Text).0
        } else {
          OidMap::oid(info.sql_type).0
        }
      })
      .collect();
    Rc::new(CachedPlanEntry {
      trimmed_sql: Rc::from(sql),
      plan,
      point_fast,
      point_update,
      col_name_li: Rc::new(col_name_li),
      col_ty_li: Rc::new(col_ty_li),
      col_tymod_li: Rc::new(col_tymod_li),
      inferred_param_li: Rc::new(inferred_param_li),
      can_fast_exec,
    })
  }

  pub(super) fn bind_cached(
    &mut self,
    catalog: &EmbedCatalog,
    sql: &str,
  ) -> PgResult<Rc<CachedPlanEntry>> {
    let epoch = self.catalog_epoch();
    self.ensure_plan_cache(epoch);
    let key = self.plan_key(epoch, sql);
    if let Some(hit) = self.lookup_plan_cache_key(&key) {
      return Ok(hit);
    }
    let search_li = util::effective_search_path(Some(&self.guc));
    let path_ref_li: Vec<&str> = search_li.iter().map(String::as_str).collect();
    let tz = self.effective_time_zone();
    let ctx = BindContext::new(
      self.auth.tenant_id,
      self.auth.db_id,
      self.auth.db_name.as_str(),
      self.auth.role_name.as_str(),
    )
    .with_search_path(&path_ref_li)
    .with_time_zone(&tz);
    let role = RoleContext {
      role_id: self.auth.role_id,
      is_superuser: self.auth.is_superuser,
      bypass_rls: self.bypass_rls,
      scope: self.auth.scope,
    };
    // `session_user` must keep following the login role even after `SET ROLE`;
    // the binder would otherwise fold it to the effective role.
    let rewritten = rewrite_session_user(sql);
    let mut raw_plan = bind_sql(catalog, ctx, role, rewritten.as_ref()).map_err(plan_diag)?;
    let _ = prune_columns(&mut raw_plan);
    util::fold_literal_cast(&mut raw_plan);
    let plan = Rc::new(raw_plan);
    let can_fast_exec = is_query_or_dml_plan(&plan)
      && !is_simple_select_call(sql)
      && try_exec_repl_pub_query(&self.engine, &self.auth, sql).is_none();
    let entry = self.build_cached_entry(sql, plan, can_fast_exec, catalog);
    if let Some(cache) = self.plan_cache.as_ref() {
      cache.borrow_mut().insert(key, Rc::clone(&entry));
    }
    Ok(entry)
  }

  pub(super) async fn exec_planned(&mut self, req: DispatchReq<'_>) -> PgResult<()> {
    let DispatchReq {
      sql,
      budget,
      abort,
      max_row,
      param_li,
      result_fmt_li,
    } = req;
    let mut catalog = pinned(|| self.catalog_snapshot(budget)).await?;
    let entry = match self.bind_cached(&catalog, sql) {
      Ok(entry) => entry,
      Err(diag)
        if self.engine.real_client.is_some()
          && self.txn_state == TransactionStatus::Idle
          && (diag.sqlstate == SQLSTATE_UNDEFINED_TABLE
            || diag.sqlstate == SQLSTATE_UNDEFINED_COLUMN
            || diag.sqlstate == SQLSTATE_UNDEFINED_FUNCTION
            || diag.sqlstate == SQLSTATE_UNDEFINED_SCHEMA) =>
      {
        let _ = self
          .engine
          .reload_db(self.auth.tenant_id, self.auth.db_id, budget)
          .await;
        self.cached_catalog = None;
        if diag.sqlstate == SQLSTATE_UNDEFINED_FUNCTION
          && is_tier2_candidate(sql)
          && pinned(|| {
            self.exec_tier2(Tier2ExecReq {
              text: sql,
              budget,
              abort,
              param_li: &param_li,
              result_fmt_li,
            })
          })
          .await?
        {
          return Ok(());
        }
        catalog = pinned(|| self.catalog_snapshot(budget)).await?;
        self.bind_cached(&catalog, sql)?
      }
      Err(diag) => return Err(diag),
    };
    // Only an autocommit statement on a real cluster replays after a stale
    // schema fence; an explicit transaction must surface its own `40001`.
    let retry_param_li = (self.engine.real_client.is_some()
      && self.txn_state == TransactionStatus::Idle
      && !param_li.is_empty())
    .then(|| param_li.clone());
    let outcome = self
      .run_plan(PlanRunReq {
        sql,
        plan: Rc::clone(&entry.plan),
        point_fast: entry.point_fast.clone(),
        point_update: entry.point_update.clone(),
        col_name_li: Some(Rc::clone(&entry.col_name_li)),
        col_ty_li: Some(Rc::clone(&entry.col_ty_li)),
        col_tymod_li: Some(Rc::clone(&entry.col_tymod_li)),
        budget,
        abort,
        max_row,
        param_li,
        result_fmt_li,
        catalog: Rc::clone(&catalog),
      })
      .await;
    if outcome.is_err()
      && self.engine.real_client.is_some()
      && self.txn_state == TransactionStatus::Idle
      && self.stale_schema_hit
    {
      self.stale_schema_hit = false;
      self.cached_catalog = None;
      let _ = self
        .engine
        .reload_db(self.auth.tenant_id, self.auth.db_id, budget)
        .await;
      let catalog = pinned(|| self.catalog_snapshot(budget)).await?;
      let entry = self.bind_cached(&catalog, sql)?;
      self.reset_output();
      return self
        .run_plan(PlanRunReq {
          sql,
          plan: Rc::clone(&entry.plan),
          point_fast: entry.point_fast.clone(),
          point_update: entry.point_update.clone(),
          col_name_li: Some(Rc::clone(&entry.col_name_li)),
          col_ty_li: Some(Rc::clone(&entry.col_ty_li)),
          col_tymod_li: Some(Rc::clone(&entry.col_tymod_li)),
          budget,
          abort,
          max_row,
          param_li: retry_param_li.unwrap_or_default(),
          result_fmt_li,
          catalog,
        })
        .await;
    }
    outcome
  }
}

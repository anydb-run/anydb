//! Bound plan cache and plan lookup.

use super::{prelude::*, *};

impl EmbedSqlSession {
  pub(super) fn ensure_plan_cache(&mut self, epoch: u64) {
    if self.plan_cache_epoch != epoch {
      self.plan_cache = BoundedLru::new(PLAN_CACHE_CAP).ok();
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

  pub(super) fn format_plan_key(&mut self, sql: &str) {
    self.plan_key_buf.clear();
    let search_path = self
      .guc
      .get("search_path")
      .map_or("\"$user\", public", String::as_str);
    let tz = self.guc.get("timezone").map_or(TIME_ZONE, String::as_str);
    let _ = write!(
      self.plan_key_buf,
      "{}:{}:{}:{}:{}",
      self.auth.role_id.get(),
      u8::from(self.bypass_rls),
      search_path,
      tz,
      sql
    );
  }

  pub(super) fn lookup_plan_cache(&mut self, epoch: u64, sql: &str) -> Option<Rc<CachedPlanEntry>> {
    self.ensure_plan_cache(epoch);
    self.format_plan_key(sql);
    self
      .plan_cache
      .as_ref()
      .and_then(|cache| cache.get(&self.plan_key_buf))
  }

  pub(super) fn build_cached_entry(
    &self,
    sql: &str,
    plan: Rc<PlanIr>,
    can_fast_exec: bool,
    catalog: &EmbedCatalog,
  ) -> Rc<CachedPlanEntry> {
    let point_fast = PointSelectFastPlan::build(&plan, catalog);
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
    let epoch = self.engine.catalog_epoch();
    if let Some(hit) = self.lookup_plan_cache(epoch, sql) {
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
    let plan = Rc::new(raw_plan);
    let can_fast_exec = is_query_or_dml_plan(&plan)
      && !is_simple_select_call(sql)
      && try_exec_repl_pub_query(&self.engine, &self.auth, sql).is_none();
    let entry = self.build_cached_entry(sql, plan, can_fast_exec, catalog);
    if let Some(cache) = self.plan_cache.as_ref() {
      cache.insert(self.plan_key_buf.clone(), Rc::clone(&entry));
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
    let catalog = pinned(|| self.catalog_snapshot(budget)).await?;
    let entry = self.bind_cached(&catalog, sql)?;
    self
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
        catalog,
      })
      .await
  }
}

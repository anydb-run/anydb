//! Bound plan cache and plan lookup over the shared `anydb_plan` cache.

use anydb_base::{DatabaseId, SchemaId, TableId};
use anydb_exec::dialect_policy;
use anydb_expr::ExprNode;
use anydb_pg_binder::Binder;
use anydb_plan::{
  PlanNode,
  opt::OptimizerPipeline,
  plan_cache::{NormalizedSql, PlanKey, PlanScope, PlanScopeRef, normalize_sql_key},
};
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::{CapMask, TenantPlaneSpi};
use anydb_spi_type::EngineId;
use anydb_sql_dialect::{MariaDbSqlMode, PgDialect, SQL_MODE_VAR};

use super::{prelude::*, tier2::Tier2ExecReq, *};
use crate::engine::{OrgId, RoleId};

/// Epoch component for exact/prepared keys in this core-local cache.
///
/// Database-wide epochs no longer discard the cache; precise table versions
/// carried by each plan drive invalidation instead.
const PLAN_KEY_EPOCH: u64 = 0;

/// Epoch component for auto-parameterized literal keys (`normalize_sql_key`),
/// separating them from explicit `$1` prepared entries without string prefixing.
const AUTO_PARAM_KEY_EPOCH: u64 = 1;

/// One bound plan plus the literal parameters extracted for execution.
type PlannedEntry = (Rc<CachedPlanEntry>, Option<Vec<OwnedDatum>>);

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> EmbedSqlSession<B, P> {
  #[inline]
  pub(super) fn effective_time_zone_str(&self) -> &str {
    self
      .guc
      .map
      .get("timezone")
      .map_or(TIME_ZONE, String::as_str)
  }

  pub(super) fn effective_time_zone(&self) -> String {
    self.effective_time_zone_str().to_owned()
  }

  /// Search path component of the plan key.
  ///
  /// A session without temporary tables drops the empty implicit
  /// `pg_temp_<pid>` prefix so sessions share plans; a session that owns
  /// temporary relations keeps its private schema in the key.
  fn plan_search_path(&self) -> &str {
    let path = self
      .guc
      .map
      .get("search_path")
      .map_or("\"$user\", public", String::as_str);
    if self.plan.has_temp_table {
      return path;
    }
    if let Some(rest) = path.strip_prefix("pg_temp_")
      && let Some(pos) = rest.find(',')
    {
      let suffix = &rest[pos + 1..];
      return suffix.trim_start();
    }
    path
  }

  /// Session facts that make a cached plan invalid when they change, borrowed
  /// from session state so a lookup never allocates.
  fn plan_scope_ref_with_epoch(&self, epoch: u64) -> PlanScopeRef<'_> {
    let search_path = self.plan_search_path();
    let time_zone = self
      .guc
      .map
      .get("timezone")
      .map_or(TIME_ZONE, String::as_str);
    let mode_bits = self
      .guc
      .map
      .get(SQL_MODE_VAR)
      .map_or(0, |text| u64::from(MariaDbSqlMode::parse(text).0.bits()));
    PlanScopeRef {
      engine: EngineId::PG,
      epoch,
      org_id: OrgId::new(self.identity.auth.tenant_id.get()),
      db_id: DatabaseId::new(self.identity.auth.db_id.get()),
      role_id: RoleId::new(self.identity.auth.principal_id.get()),
      bypass_rls: self.identity.bypass_rls,
      mode_bits,
      schema_path: search_path,
      time_zone,
    }
  }

  fn plan_scope_owned_with_epoch(&self, epoch: u64) -> PlanScope {
    let s = self.plan_scope_ref_with_epoch(epoch);
    PlanScope::new(
      s.engine,
      s.epoch,
      s.org_id,
      s.db_id,
      s.role_id,
      s.bypass_rls,
    )
    .with_mode_bits(s.mode_bits)
    .with_path(s.schema_path)
    .with_time_zone(s.time_zone)
  }

  fn plan_key_with_epoch(
    &self,
    sql: &str,
    param_type_li: &[SqlType],
    table_ver_li: &[(TableId, u64)],
    epoch: u64,
  ) -> PlanKey {
    let scope = self.plan_scope_owned_with_epoch(epoch);
    PlanKey::new(scope, param_type_li.to_vec(), sql).with_table_ver_li(table_ver_li.iter().copied())
  }

  /// Whether `entry`'s scoped generations and pinned table versions are fresh.
  fn entry_is_fresh(&self, entry: &CachedPlanEntry) -> bool {
    let org_id = OrgId::new(self.identity.auth.tenant_id.get());
    let db_id = DatabaseId::new(self.identity.auth.db_id.get());
    if entry.cache_gen != self.engine.plan_cache_gen()
      || entry.org_plan_gen != self.engine.org_plan_gen(org_id)
      || entry.db_plan_gen != self.engine.db_plan_gen(org_id, db_id)
    {
      return false;
    }
    if entry.table_ver_li.is_empty() {
      return true;
    }
    let dir = self.engine.catalog.dir.borrow();
    entry.table_ver_li.iter().all(|(table_id, version)| {
      dir
        .table_by_id(org_id, db_id, *table_id)
        .is_some_and(|table| table.meta.table_version == *version)
    })
  }

  /// Captures one shared plan entry alongside the session facts it depends on.
  pub(super) fn make_cached_plan(&self, entry: Rc<CachedPlanEntry>) -> CachedPlan {
    CachedPlan {
      entry,
      cache_gen: self.engine.plan_cache_gen(),
      role_id: RoleId::new(self.identity.auth.principal_id.get()),
      bypass_rls: self.identity.bypass_rls,
      search_path: self.plan_search_path().to_owned(),
      time_zone: self.effective_time_zone_str().to_owned(),
    }
  }

  /// Returns `prepared`'s cached plan when session facts and table versions match.
  pub(super) fn cached_plan_entry(&self, prepared: &Prepared) -> Option<Rc<CachedPlanEntry>> {
    if !self.txn.index_overlay.borrow().is_empty() {
      return None;
    }
    let cached = prepared.cached_plan.as_ref()?;
    if cached.cache_gen != self.engine.plan_cache_gen()
      || cached.role_id != RoleId::new(self.identity.auth.principal_id.get())
      || cached.bypass_rls != self.identity.bypass_rls
      || cached.search_path != self.plan_search_path()
      || cached.time_zone != self.effective_time_zone_str()
    {
      return None;
    }
    self
      .entry_is_fresh(&cached.entry)
      .then(|| Rc::clone(&cached.entry))
  }

  /// Zero-allocation probe of the core-shared cache.
  ///
  /// A hit whose scoped generation or table versions no longer match the
  /// resident directory is reported as a miss.
  pub(super) fn lookup_plan_cache(
    &self,
    normalized_sql: &str,
    param_type_li: &[SqlType],
  ) -> Option<Rc<CachedPlanEntry>> {
    self.lookup_plan_cache_with_epoch(normalized_sql, param_type_li, PLAN_KEY_EPOCH)
  }

  fn lookup_plan_cache_with_epoch(
    &self,
    normalized_sql: &str,
    param_type_li: &[SqlType],
    epoch: u64,
  ) -> Option<Rc<CachedPlanEntry>> {
    if !self.txn.index_overlay.borrow().is_empty() {
      return None;
    }
    let scope = self.plan_scope_ref_with_epoch(epoch);
    let key = scope.key_ref(param_type_li, normalized_sql, &[]);
    let entry = {
      let mut cache = self.engine.plan_cache().borrow_mut();
      cache.get_ref(key)
    }?;
    self.entry_is_fresh(&entry).then_some(entry)
  }

  pub(super) fn build_cached_entry(
    &self,
    sql: &str,
    plan: Rc<PlanIr>,
    can_fast_exec: bool,
    catalog: &EmbedCatalog,
    parsed: Option<(&Parsed<'_>, StmtId)>,
  ) -> Rc<CachedPlanEntry> {
    let point_fast = PointSelectFastPlan::build(&plan, catalog, &self.engine);
    let point_update =
      PointUpdateFastPlan::build(&plan, catalog, &self.engine, &self.identity.auth);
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
    let mut table_ver_li: Vec<(TableId, u64)> = plan
      .source_li()
      .iter()
      .filter(|source| catalog.table_by_id(source.table_id).is_some())
      .map(|source| (source.table_id, source.schema_sig))
      .collect();
    table_ver_li.sort_unstable_by_key(|(table_id, _)| table_id.get());
    table_ver_li.dedup_by_key(|(table_id, _)| table_id.get());
    let table_locks = if can_fast_exec {
      match parsed {
        Some((parsed, stmt_id)) => self.build_cached_table_lock_meta_parsed(parsed, stmt_id),
        None => self.build_cached_table_lock_meta(sql),
      }
    } else {
      lock_table::CachedTableLockMeta::default()
    };
    let org_id = OrgId::new(self.identity.auth.tenant_id.get());
    let db_id = DatabaseId::new(self.identity.auth.db_id.get());
    Rc::new(CachedPlanEntry {
      trimmed_sql: Rc::from(sql),
      plan,
      point_fast,
      point_update,
      col_name_li: Rc::new(col_name_li),
      col_ty_li: Rc::new(col_ty_li),
      col_tymod_li: Rc::new(col_tymod_li),
      inferred_param_li: Rc::new(inferred_param_li),
      table_ver_li,
      cache_gen: self.engine.plan_cache_gen(),
      org_plan_gen: self.engine.org_plan_gen(org_id),
      db_plan_gen: self.engine.db_plan_gen(org_id, db_id),
      table_locks,
      can_fast_exec,
    })
  }

  /// Binds one statement text into a fresh cache entry without storing it.
  fn bind_plan(
    &self,
    catalog: &EmbedCatalog,
    bind_text: &str,
    original_sql: &str,
    parsed: Option<(&Parsed<'_>, StmtId)>,
  ) -> PgResult<Rc<CachedPlanEntry>> {
    let (ctx, role) = self.binder_inputs();
    let raw_plan = bind_sql(catalog, ctx, role, bind_text).map_err(plan_diag)?;
    Ok(self.finish_bind_plan(catalog, original_sql, raw_plan, parsed))
  }

  /// Builds the binder context and role snapshot of this session.
  fn binder_inputs(&self) -> (BindContext<PgDialect>, RoleContext) {
    let search_li = util::effective_search_path(Some(&self.guc.map));
    let path_ref_li: Vec<&str> = search_li.iter().map(String::as_str).collect();
    let tz = self.effective_time_zone_str();
    let ctx = BindContext::new(
      OrgId::new(self.identity.auth.tenant_id.get()),
      DatabaseId::new(self.identity.auth.db_id.get()),
      self.identity.auth.db_name.as_ref(),
      self.identity.auth.principal_name.as_ref(),
    )
    .with_search_path(&path_ref_li)
    .with_time_zone(tz);
    let role = RoleContext {
      role_id: RoleId::new(self.identity.auth.principal_id.get()),
      is_superuser: self.identity.auth.is_superuser,
      bypass_rls: self.identity.bypass_rls,
      cap_mask: if self.identity.auth.is_superuser {
        CapMask::ALL
      } else {
        CapMask::from_raw(0)
      },
    };
    (ctx, role)
  }

  /// Optimizes and caches one freshly bound plan through the unified logical
  /// pipeline.
  fn finish_bind_plan(
    &self,
    catalog: &EmbedCatalog,
    original_sql: &str,
    mut raw_plan: PlanIr,
    parsed: Option<(&Parsed<'_>, StmtId)>,
  ) -> Rc<CachedPlanEntry> {
    let _ = OptimizerPipeline::optimize_logical(&mut raw_plan, dialect_policy::<PgDialect>());
    let plan = Rc::new(raw_plan);
    let repl_candidate =
      plan.stmt_kind() == StmtKind::Select && super::repl_pub::is_repl_pub_candidate(original_sql);
    let can_fast_exec =
      is_query_or_dml_plan(&plan) && !is_single_row_routine_call_plan(&plan) && !repl_candidate;
    self.build_cached_entry(original_sql, plan, can_fast_exec, catalog, parsed)
  }

  fn cache_insert_with_epoch(
    &self,
    key_sql: &str,
    param_type_li: &[SqlType],
    entry: &Rc<CachedPlanEntry>,
    epoch: u64,
  ) {
    if !self.txn.index_overlay.borrow().is_empty() {
      return;
    }
    let key = self.plan_key_with_epoch(key_sql, param_type_li, &entry.table_ver_li, epoch);
    self
      .engine
      .plan_cache()
      .borrow_mut()
      .insert(key, Rc::clone(entry));
  }

  fn cache_insert(&self, key_sql: &str, param_type_li: &[SqlType], entry: &Rc<CachedPlanEntry>) {
    self.cache_insert_with_epoch(key_sql, param_type_li, entry, PLAN_KEY_EPOCH);
  }

  /// Binds a statement whose key carries explicit parameter types.
  pub(super) fn bind_cached_typed(
    &mut self,
    catalog: &EmbedCatalog,
    sql: &str,
    param_type_li: &[SqlType],
  ) -> PgResult<Rc<CachedPlanEntry>> {
    if let Some(hit) = self.lookup_plan_cache(sql, param_type_li) {
      return Ok(hit);
    }
    let entry = if param_type_li.is_empty() {
      self.bind_plan(catalog, sql, sql, None)?
    } else {
      let (ctx, role) = self.binder_inputs();
      let raw_plan =
        Binder::bind_sql_typed(catalog, ctx, role, sql, param_type_li).map_err(plan_diag)?;
      self.finish_bind_plan(catalog, sql, raw_plan, None)
    };
    self.cache_insert(sql, param_type_li, &entry);
    Ok(entry)
  }

  /// Binds one SQL `PREPARE` statement, reusing the shared plan cache.
  pub(super) fn bind_cached_prepared(
    &mut self,
    catalog: &EmbedCatalog,
    sql: &str,
    param_type_li: &[SqlType],
    declared_cnt: Option<usize>,
  ) -> PgResult<Rc<CachedPlanEntry>> {
    if let Some(hit) = self.lookup_plan_cache(sql, param_type_li) {
      let types_match = declared_cnt.is_none()
        || (hit.plan.param_li().len() == param_type_li.len()
          && hit
            .plan
            .param_li()
            .iter()
            .zip(param_type_li)
            .all(|(info, ty)| *ty == SqlType::Unknown || info.sql_type == *ty));
      if types_match {
        return Ok(hit);
      }
    }
    let (ctx, role) = self.binder_inputs();
    let raw_plan = Binder::bind_sql_prepared(catalog, ctx, role, sql, param_type_li, declared_cnt)
      .map_err(plan_diag)?;
    let entry = self.finish_bind_plan(catalog, sql, raw_plan, None);
    self.cache_insert(sql, param_type_li, &entry);
    Ok(entry)
  }

  /// Binds a statement for execution, auto-parameterizing literal-only SQL
  /// when the bound plan can run entirely from the extracted literal values.
  pub(super) fn bind_planned(
    &mut self,
    catalog: &EmbedCatalog,
    sql: &str,
    param_li: &[OwnedDatum],
  ) -> PgResult<PlannedEntry> {
    self.bind_planned_parsed(catalog, sql, param_li, None)
  }

  /// Binds a statement for execution while reusing a caller-parsed AST on miss.
  pub(super) fn bind_planned_parsed(
    &mut self,
    catalog: &EmbedCatalog,
    sql: &str,
    param_li: &[OwnedDatum],
    parsed: Option<(&Parsed<'_>, StmtId)>,
  ) -> PgResult<PlannedEntry> {
    if param_li.is_empty() {
      let mut checked_raw = false;
      if !is_explain_sql(sql) {
        let key_normalized = normalize_sql_key(sql);
        if key_normalized.text != sql {
          if let Some(hit) = self.lookup_plan_cache_with_epoch(
            &key_normalized.text,
            &key_normalized.param_type_li,
            AUTO_PARAM_KEY_EPOCH,
          ) && let Some(literal_li) = literal_param_li(&key_normalized, &hit.plan)
          {
            return Ok((hit, Some(literal_li)));
          }
          checked_raw = true;
          if let Some(hit) = self.lookup_plan_cache(sql, &[]) {
            return Ok((hit, None));
          }
          if let Ok(entry) = self.bind_plan(catalog, &key_normalized.text, sql, parsed)
            && entry.plan.stmt_kind() != StmtKind::Explain
            && let Some(literal_li) = literal_param_li(&key_normalized, &entry.plan)
          {
            self.cache_insert_with_epoch(
              &key_normalized.text,
              &key_normalized.param_type_li,
              &entry,
              AUTO_PARAM_KEY_EPOCH,
            );
            return Ok((entry, Some(literal_li)));
          }
        }
      }
      if !checked_raw && let Some(hit) = self.lookup_plan_cache(sql, &[]) {
        return Ok((hit, None));
      }
      let entry = self.bind_plan(catalog, sql, sql, parsed)?;
      self.cache_insert(sql, &[], &entry);
      return Ok((entry, None));
    }
    let param_type_li = param_datum_type_li(param_li);
    if let Some(hit) = self.lookup_plan_cache(sql, &param_type_li) {
      return Ok((hit, None));
    }
    let entry = self.bind_plan(catalog, sql, sql, parsed)?;
    self.cache_insert(sql, &param_type_li, &entry);
    Ok((entry, None))
  }

  pub(super) fn entry_plan_run_req<'a>(
    entry: &CachedPlanEntry,
    catalog: Rc<EmbedCatalog>,
    req: DispatchReq<'a>,
  ) -> PlanRunReq<'a> {
    PlanRunReq {
      sql: req.sql,
      plan: Rc::clone(&entry.plan),
      point_fast: entry.point_fast.clone(),
      point_update: entry.point_update.clone(),
      col_name_li: Some(Rc::clone(&entry.col_name_li)),
      col_ty_li: Some(Rc::clone(&entry.col_ty_li)),
      col_tymod_li: Some(Rc::clone(&entry.col_tymod_li)),
      budget: req.budget,
      abort: req.abort,
      max_row: req.max_row,
      param_li: req.param_li,
      result_fmt_li: req.result_fmt_li,
      catalog,
    }
  }

  /// Runs a prebound plan and replays once on a stale-schema fence hit.
  pub(super) async fn run_prebound_planned(
    &mut self,
    req: PlanRunReq<'_>,
    literal_li_bound: bool,
  ) -> PgResult<()> {
    let (sql, budget, abort, max_row, result_fmt_li) = (
      req.sql,
      req.budget,
      req.abort,
      req.max_row,
      req.result_fmt_li,
    );
    // Only an autocommit statement replays after a stale schema fence; an
    // explicit transaction must surface its own `40001`.
    let retry_param_li = (self.txn.state == TransactionStatus::Idle && !req.param_li.is_empty())
      .then(|| req.param_li.clone());
    let outcome = self.run_plan_cancellable(req).await;
    if outcome.is_err() && self.take_stale_schema_retry() {
      let catalog = pinned(|| self.refresh_stale_catalog(budget)).await?;
      let retry_input = if literal_li_bound {
        &[][..]
      } else {
        retry_param_li.as_deref().unwrap_or(&[])
      };
      let (entry, literal_li) = self.bind_planned(&catalog, sql, retry_input)?;
      let retry_param_li = literal_li.or(retry_param_li).unwrap_or_default();
      self.reset_output();
      return self
        .run_plan_cancellable(Self::entry_plan_run_req(
          &entry,
          catalog,
          DispatchReq {
            sql,
            budget,
            abort,
            max_row,
            param_li: retry_param_li,
            result_fmt_li,
          },
        ))
        .await;
    }
    outcome
  }

  pub(super) async fn exec_planned_parsed(
    &mut self,
    parsed: Option<(&Parsed<'_>, StmtId)>,
    req: DispatchReq<'_>,
  ) -> PgResult<()> {
    let DispatchReq {
      sql,
      budget,
      abort,
      max_row,
      mut param_li,
      result_fmt_li,
    } = req;
    let mut literal_li_bound = false;
    let mut catalog = pinned(|| self.catalog_snapshot(budget)).await?;
    let entry = match self.bind_planned_parsed(&catalog, sql, &param_li, parsed) {
      Ok((entry, literal_li)) => {
        if let Some(literal_li) = literal_li {
          param_li = literal_li;
          literal_li_bound = true;
        }
        entry
      }
      Err(diag) if self.stale_bind_retry(&diag) => {
        let undefined_function = diag.sqlstate == SQLSTATE_UNDEFINED_FUNCTION;
        catalog = pinned(|| self.refresh_stale_catalog(budget)).await?;
        if undefined_function {
          let tier2_req = Tier2ExecReq {
            text: sql,
            budget,
            abort,
            param_li: &param_li,
            result_fmt_li,
          };
          let ran = match parsed {
            Some((ast, id)) if is_tier2_stmt(ast, id, sql) => {
              pinned(|| self.exec_tier2_parsed(ast, id, tier2_req)).await?
            }
            None if is_tier2_candidate(sql) => pinned(|| self.exec_tier2(tier2_req)).await?,
            _ => false,
          };
          if ran {
            return Ok(());
          }
        }
        let (entry, literal_li) = self.bind_planned_parsed(&catalog, sql, &param_li, parsed)?;
        if let Some(literal_li) = literal_li {
          param_li = literal_li;
          literal_li_bound = true;
        }
        entry
      }
      Err(diag) => return Err(diag),
    };
    let run_req = Self::entry_plan_run_req(
      &entry,
      catalog,
      DispatchReq {
        sql,
        budget,
        abort,
        max_row,
        param_li,
        result_fmt_li,
      },
    );
    self.run_prebound_planned(run_req, literal_li_bound).await
  }
}

/// Whether `plan` is a single-row `SELECT fn(...)` routine projection whose
/// execution may be intercepted on the Tier-2 path.
fn is_single_row_routine_call_plan(plan: &PlanIr) -> bool {
  if plan.stmt_kind() != StmtKind::Select
    || !plan.source_li().is_empty()
    || plan.output_li().len() != 1
  {
    return false;
  }
  let Some(PlanNode::Project { input, item_li }) = plan.node_li.get(plan.root.index()) else {
    return false;
  };
  if !matches!(plan.node_li.get(input.index()), Some(PlanNode::SingleRow)) || item_li.len() != 1 {
    return false;
  }
  let Some(item) = plan.project_item_li.get(item_li.start as usize) else {
    return false;
  };
  matches!(
    plan.expr_node_li.get(item.expr.index()),
    Some(ExprNode::FuncCall { .. } | ExprNode::SqlUdf(_))
  )
}

/// Whether `sql` starts with the `EXPLAIN` keyword so literal statistics remain intact.
fn is_explain_sql(sql: &str) -> bool {
  let trimmed = sql.trim_start();
  let word = trimmed
    .split(|ch: char| ch.is_whitespace() || ch == '(')
    .next()
    .unwrap_or("");
  word.eq_ignore_ascii_case("EXPLAIN")
}

/// Real parameter types of already decoded bind parameters.
fn param_datum_type_li(param_li: &[OwnedDatum]) -> Vec<SqlType> {
  param_li
    .iter()
    .map(|value| value.sql_type().unwrap_or(SqlType::Unknown))
    .collect()
}

/// Decodes the extracted literal values of a normalized statement against the
/// plan's inferred parameter types.
///
/// Returns `None` when the plan cannot be executed from the literal values
/// alone, so the caller binds the original statement text instead.
fn literal_param_li(normalized: &NormalizedSql, plan: &PlanIr) -> Option<Vec<OwnedDatum>> {
  if normalized.param_text_li.len() != plan.param_li().len() {
    return None;
  }
  if plan
    .output_li()
    .iter()
    .any(|output| output.sql_type == SqlType::Unknown)
  {
    return None;
  }
  let mut out = Vec::with_capacity(normalized.param_text_li.len());
  let mut buf = DecodeBuf::new();
  for (index, raw) in normalized.param_text_li.iter().enumerate() {
    let ty = plan.param_li().get(index)?.sql_type;
    let literal_ty = normalized
      .param_type_li
      .get(index)
      .copied()
      .unwrap_or(SqlType::Unknown);
    if !literal_param_type_allowed(literal_ty, ty) || !literal_float_in_range(ty, literal_ty, raw) {
      return None;
    }
    let datum = buf.decode_text(ty, raw.as_bytes()).ok()?;
    out.push(OwnedDatum::from(datum));
  }
  Some(out)
}

fn literal_float_in_range(ty: SqlType, literal_ty: SqlType, raw: &str) -> bool {
  let nz = |s: &str| {
    s.split_once(['e', 'E'])
      .map_or(s, |(head, _)| head)
      .bytes()
      .any(|b| matches!(b, b'1'..=b'9'))
  };
  let f64_ok = |s: &str| {
    s.parse::<f64>()
      .is_ok_and(|v| v.is_finite() && (v != 0.0 || !nz(s)))
  };
  let f32_ok = |s: &str| {
    s.parse::<f32>()
      .is_ok_and(|v| v.is_finite() && (v != 0.0 || !nz(s)))
  };
  match (ty, literal_ty) {
    (SqlType::Float8, SqlType::Int8 | SqlType::Float8) => f64_ok(raw),
    (SqlType::Float4, SqlType::Int8 | SqlType::Float8) => f32_ok(raw),
    (SqlType::Float8Array, SqlType::Int8Array | SqlType::Float8Array) => raw
      .strip_prefix('{')
      .and_then(|s| s.strip_suffix('}'))
      .is_some_and(|inner| inner.split(',').all(f64_ok)),
    _ => true,
  }
}

/// Whether `literal_ty` produced by `normalize_sql_key` can be safely decoded
/// as `inferred_ty` without changing comparison or overload semantics.
fn literal_param_type_allowed(literal_ty: SqlType, inferred_ty: SqlType) -> bool {
  use SqlType as T;
  if inferred_ty.is_array() {
    let (Some(lit_elem), Some(elem_ty)) = (literal_ty.array_element(), inferred_ty.array_element())
    else {
      return false;
    };
    return match lit_elem {
      T::Int8 => {
        matches!(
          elem_ty,
          T::Int1 | T::Uint1 | T::Int2 | T::Uint2 | T::Int4 | T::Uint4
        ) || matches!(
          elem_ty,
          T::Int8 | T::Uint8 | T::Oid | T::Float8 | T::Numeric
        )
      }
      T::Float8 => matches!(elem_ty, T::Float8 | T::Numeric),
      T::Text => elem_ty == T::Varchar || is_supported_literal_scalar(elem_ty),
      _ => false,
    };
  }
  if literal_ty.is_array() || !is_supported_literal_scalar(inferred_ty) {
    return false;
  }
  // A numeric literal bound to a `numeric` or `text` slot changes overload or
  // arithmetic typing, so fall back to binding the original SQL.
  !(matches!(literal_ty, T::Int8 | T::Float8) && matches!(inferred_ty, T::Numeric | T::Text))
}

fn is_supported_literal_scalar(ty: SqlType) -> bool {
  use SqlType as T;
  let int = matches!(
    ty,
    T::Bool | T::Int1 | T::Uint1 | T::Int2 | T::Uint2 | T::Int4 | T::Uint4 | T::Int8 | T::Uint8
  );
  let num_txt = matches!(ty, T::Float4 | T::Float8 | T::Numeric | T::Text | T::Oid);
  let dt_uuid = matches!(
    ty,
    T::Date | T::Timestamp | T::TimestampTz | T::Time | T::TimeTz | T::Uuid
  );
  int || num_txt || dt_uuid
}

/// Whether the live table layout adds, drops, renames or moves a table.
///
/// A pure in-place descriptor version bump can prune just the affected plans;
/// any layout change can change name resolution, so every plan must be dropped.
pub(super) fn table_layout_changed<'a, 'b, A, B>(prev: A, next: B) -> bool
where
  A: IntoIterator<Item = (TableId, SchemaId, &'a str)>,
  B: IntoIterator<Item = (TableId, SchemaId, &'b str)>,
{
  let prev_iter = prev.into_iter();
  let (lower, _) = prev_iter.size_hint();
  let mut prev_map = HashMap::with_capacity(lower);
  for (table_id, schema_id, name) in prev_iter {
    prev_map.insert(table_id, (schema_id, name));
  }
  let mut next_cnt = 0_usize;
  for (table_id, schema_id, name) in next {
    next_cnt = next_cnt.saturating_add(1);
    let Some(&(prev_schema_id, prev_name)) = prev_map.get(&table_id) else {
      return true;
    };
    if prev_schema_id != schema_id || prev_name != name {
      return true;
    }
  }
  next_cnt != prev_map.len()
}

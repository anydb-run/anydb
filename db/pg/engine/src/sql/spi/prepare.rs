//! Prepared statement parsing and plan cache binding.

use anydb_base::{DatabaseId, SQLSTATE_PROGRAM_LIMIT_EXCEEDED};
use anydb_spi_tenant::TenantPlaneSpi;
use anydb_sql_dialect::SQL_MODE_VAR;

use super::{super::plan_cache::param_type_li_from_oid_li, *};
use crate::{engine::OrgId, sql::dml_host::view_dml_describe_sql};

/// Stack capacity for raw parameter OID conversion without heap allocation.
const STACK_OID_CAP: usize = 16;

/// Copies `param_oid_li` into a stack buffer for typical parameter counts.
fn copy_raw_oid_li<'a>(
  param_oid_li: &[Oid],
  stack: &'a mut [u32; STACK_OID_CAP],
  heap: &'a mut Vec<u32>,
) -> &'a [u32] {
  if param_oid_li.is_empty() {
    return &[];
  }
  if param_oid_li.len() <= stack.len() {
    for (dst, oid) in stack.iter_mut().zip(param_oid_li) {
      *dst = oid.get();
    }
    return &stack[..param_oid_li.len()];
  }
  heap.reserve(param_oid_li.len());
  heap.extend(param_oid_li.iter().map(|oid| oid.get()));
  heap.as_slice()
}

/// Whether `slot` matches `param_oid_li` without allocating or mutating session state.
fn prepared_params_match(slot: &Prepared, param_oid_li: &[Oid]) -> bool {
  if param_oid_li.is_empty() {
    return slot.cache_param_type_li.is_empty()
      && (slot.param_oid_li.is_empty()
        || slot.cached_plan.as_ref().is_some_and(|cached| {
          cached.entry.inferred_param_li.as_ref() == slot.param_oid_li.as_ref()
        }));
  }
  if slot.cache_param_type_li.len() != param_oid_li.len() {
    return false;
  }
  param_oid_li
    .iter()
    .zip(slot.cache_param_type_li.iter())
    .enumerate()
    .all(|(idx, (oid, &cached_ty))| {
      let raw = oid.get();
      let ty = OidMap::from_oid(*oid).unwrap_or(SqlType::Unknown);
      ty == cached_ty && (raw == 0 || slot.param_oid_li.get(idx).copied() == Some(raw))
    })
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> EmbedSqlSession<B, P> {
  pub(super) async fn parse_inner(
    &mut self,
    name: &str,
    sql: &str,
    param_oid_li: &[Oid],
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<()> {
    if abort.is_aborted() {
      return Err(pg_error(SQLSTATE_QUERY_CANCELED, "canceling statement"));
    }
    if !self.plan.prepared.contains_key(name) && self.plan.prepared.len() >= PREPARED_CAP {
      return Err(pg_error(
        SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
        "too many prepared statements in this session",
      ));
    }
    self.sync_plugin_scope();
    let stripped = strip_comment(sql);
    let text = stripped.trim().trim_end_matches(';').trim();
    let org_id = OrgId::new(self.identity.auth.tenant_id.get());
    let db_id = DatabaseId::new(self.identity.auth.db_id.get());
    self
      .engine
      .ensure_db_loaded(org_id, db_id, timeout)
      .await
      .map_err(engine_diag)?;
    diag::check_deadline(timeout)?;
    if !self.txn.host_batch
      && self.txn.state != TransactionStatus::FailedTransaction
      && self.guc.map.get(SQL_MODE_VAR).is_none()
      && self.plan.cached_catalog.is_some()
      && self.plan.cached_epoch == self.engine.db_epoch(org_id, db_id)
      && self.plan.cached_org_epoch == self.engine.sys_org_epoch()
      && self.plan.prepared.get(name).is_some_and(|slot| {
        slot.trimmed_sql.as_ref() == text
          && prepared_params_match(slot, param_oid_li)
          && self.cached_plan_entry(slot).is_some()
      })
    {
      if let Some(slot) = self.plan.prepared.get_mut(name) {
        slot.from_sql = false;
      }
      return Ok(());
    }
    let mut stack_oid_li = [0_u32; STACK_OID_CAP];
    let mut heap_oid_li = Vec::new();
    let param_oid_li = copy_raw_oid_li(param_oid_li, &mut stack_oid_li, &mut heap_oid_li);
    // Decide once, at prepare time, whether execution must refresh the cluster
    // view; every later `Execute` reuses the flag instead of rescanning the SQL.
    let needs_cluster_view = Self::needs_cluster_view(text);
    let (key_sql, param_type_li) = if param_oid_li.is_empty() {
      (text, Vec::new())
    } else if normalize_sql(text).text == text {
      (text, param_type_li_from_oid_li(param_oid_li))
    } else {
      (text, Vec::new())
    };
    let cached = self.lookup_plan_cache(key_sql, &param_type_li);
    // Cached portals may execute directly without simple-statement dispatch.
    let parsed_stmt = if text.is_empty() || (cached.is_some() && !self.txn.host_batch) {
      None
    } else {
      Some(parse(text).map_err(|err| pg_error(SQLSTATE_SYNTAX_ERROR, err.to_string()))?)
    };
    if self.txn.host_batch {
      self.check_host_batch_stmt(parsed_stmt.as_ref())?;
    }
    if let Some(entry) = cached {
      let merged_param_oid_li = merge_param_oid_li(param_oid_li, &entry.inferred_param_li);
      let cached_plan = Some(self.make_cached_plan(Rc::clone(&entry)));
      if let Some(slot) = self.plan.prepared.get_mut(name) {
        slot.trimmed_sql = Rc::clone(&entry.trimmed_sql);
        slot.can_fast_exec = entry.can_fast_exec;
        slot.from_sql = false;
        slot.needs_cluster_view = needs_cluster_view;
        slot.param_oid_li = merged_param_oid_li;
        slot.cache_param_type_li = param_type_li;
        slot.col_name_li = Rc::clone(&entry.col_name_li);
        slot.col_ty_li = Rc::clone(&entry.col_ty_li);
        slot.col_tymod_li = Rc::clone(&entry.col_tymod_li);
        slot.cached_plan = cached_plan;
      } else {
        self.plan.prepared.insert(
          name.to_owned(),
          Prepared {
            trimmed_sql: Rc::clone(&entry.trimmed_sql),
            can_fast_exec: entry.can_fast_exec,
            from_sql: false,
            needs_cluster_view,
            param_oid_li: merged_param_oid_li,
            cache_param_type_li: param_type_li,
            col_name_li: Rc::clone(&entry.col_name_li),
            col_ty_li: Rc::clone(&entry.col_ty_li),
            col_tymod_li: Rc::clone(&entry.col_tymod_li),
            cached_plan,
          },
        );
      }
      return Ok(());
    }

    let is_query_or_dml = parsed_stmt.as_ref().is_some_and(|parsed| {
      parsed.stmt_li.first().is_some_and(|&stmt_id| {
        matches!(
          parsed.stmt(stmt_id),
          Stmt::Select(_)
            | Stmt::Insert(_)
            | Stmt::Update(_)
            | Stmt::Delete(_)
            | Stmt::Merge(_)
            | Stmt::Copy(_)
        )
      })
    });
    let _ = needs_cluster_view;
    let mut catalog = self.catalog_snapshot(timeout).await?;
    if let Some(desc) = self.pl_select_describe(text) {
      self.store_pl_select_prepared(name, text, needs_cluster_view, param_oid_li, desc);
      return Ok(());
    }
    if let Some((describe_sql, has_returning)) = view_dml_describe_sql(
      &self.engine,
      &catalog,
      &self.identity.auth,
      &self.guc.map,
      text,
    ) {
      let mut bind_res = self.bind_cached_typed(&catalog, &describe_sql, &param_type_li);
      if let Err(diag) = &bind_res
        && self.stale_bind_retry(diag)
      {
        catalog = self.refresh_stale_catalog(timeout).await?;
        bind_res = self.bind_cached_typed(&catalog, &describe_sql, &param_type_li);
      }
      let entry = bind_res?;
      diag::check_deadline(timeout)?;
      let merged_param_oid_li = merge_param_oid_li(param_oid_li, &entry.inferred_param_li);
      let (col_name_li, col_ty_li, col_tymod_li) = if has_returning {
        (
          Rc::clone(&entry.col_name_li),
          Rc::clone(&entry.col_ty_li),
          Rc::clone(&entry.col_tymod_li),
        )
      } else {
        (
          Rc::new(Vec::new()),
          Rc::new(Vec::new()),
          Rc::new(Vec::new()),
        )
      };
      let slot_data = Prepared {
        trimmed_sql: Rc::from(text),
        can_fast_exec: false,
        from_sql: false,
        needs_cluster_view,
        param_oid_li: merged_param_oid_li,
        cache_param_type_li: param_type_li,
        col_name_li,
        col_ty_li,
        col_tymod_li,
        cached_plan: None,
      };
      self.plan.prepared.insert(name.to_owned(), slot_data);
      return Ok(());
    }
    let mut bind_res = self.bind_cached_typed(&catalog, key_sql, &param_type_li);
    // A plan cached before a remote DDL can name a dropped or newly created
    // object (including routines). The shared recovery marks the scope stale,
    // reloads it atomically and re-resolves the statement once.
    if let Err(diag) = &bind_res
      && self.stale_bind_retry(diag)
    {
      let undefined_function = diag.sqlstate == SQLSTATE_UNDEFINED_FUNCTION;
      catalog = self.refresh_stale_catalog(timeout).await?;
      if undefined_function && let Some(desc) = self.pl_select_describe(text) {
        self.store_pl_select_prepared(name, text, needs_cluster_view, param_oid_li, desc);
        return Ok(());
      }
      bind_res = self.bind_cached_typed(&catalog, key_sql, &param_type_li);
    }
    let (
      trimmed_sql,
      col_name_li,
      col_ty_li,
      col_tymod_li,
      inferred_param_li,
      can_fast_exec,
      cached_plan,
    ) = match bind_res {
      Ok(entry) => {
        let cached = Some(self.make_cached_plan(Rc::clone(&entry)));
        (
          Rc::clone(&entry.trimmed_sql),
          Rc::clone(&entry.col_name_li),
          Rc::clone(&entry.col_ty_li),
          Rc::clone(&entry.col_tymod_li),
          Rc::clone(&entry.inferred_param_li),
          entry.can_fast_exec,
          cached,
        )
      }
      Err(diag) if is_query_or_dml => return Err(diag),
      Err(_) => (
        Rc::from(text),
        Rc::new(Vec::new()),
        Rc::new(Vec::new()),
        Rc::new(Vec::new()),
        Rc::new(Vec::new()),
        false,
        None,
      ),
    };
    diag::check_deadline(timeout)?;
    let merged_param_oid_li = merge_param_oid_li(param_oid_li, &inferred_param_li);
    if let Some(slot) = self.plan.prepared.get_mut(name) {
      slot.trimmed_sql = trimmed_sql;
      slot.can_fast_exec = can_fast_exec;
      slot.from_sql = false;
      slot.needs_cluster_view = needs_cluster_view;
      slot.param_oid_li = merged_param_oid_li;
      slot.cache_param_type_li = param_type_li;
      slot.col_name_li = col_name_li;
      slot.col_ty_li = col_ty_li;
      slot.col_tymod_li = col_tymod_li;
      slot.cached_plan = cached_plan;
    } else {
      self.plan.prepared.insert(
        name.to_owned(),
        Prepared {
          trimmed_sql,
          can_fast_exec,
          from_sql: false,
          needs_cluster_view,
          param_oid_li: merged_param_oid_li,
          cache_param_type_li: param_type_li,
          col_name_li,
          col_ty_li,
          col_tymod_li,
          cached_plan,
        },
      );
    }
    Ok(())
  }
}

//! Prepared statement parsing and plan cache binding.

use anydb_base::{DatabaseId, SQLSTATE_PROGRAM_LIMIT_EXCEEDED};
use anydb_pg_err::SQLSTATE_DUPLICATE_PSTATEMENT as SQLSTATE_DUPLICATE_PREPARED;
use anydb_spi_tenant::TenantPlaneSpi;
use anydb_sql_dialect::SQL_MODE_VAR;
use pg_sql_lex::{ErrorKind, Lexer, TokenKind};

use super::{
  super::param::{STACK_OID_CAP, resolve_param_type_li_into},
  *,
};
use crate::{engine::OrgId, sql::dml_host::view_dml_describe_sql};

/// Whether `normalize_sql(sql).text == sql`, checked without heap allocation.
fn is_normal_sql_unchanged(sql: &str) -> bool {
  if !sql.as_bytes().contains(&b'\'') {
    return true;
  }
  let mut saw_quoted_str = false;
  let mut lexer = Lexer::new(sql);
  loop {
    let token = match lexer.next_token() {
      Ok(token) => token,
      Err(err) => {
        let pos = err.pos as usize;
        if err.kind == ErrorKind::Syntax && pos < sql.len() {
          let ch_len = sql[pos..].chars().next().map_or(1, char::len_utf8);
          lexer = Lexer::at(sql, pos + ch_len);
          continue;
        }
        break;
      }
    };
    match token.kind {
      TokenKind::Eof => break,
      TokenKind::Param(_) => return true,
      TokenKind::String { .. } => {
        let start = token.span.0 as usize;
        if !sql[start..].starts_with('$') {
          saw_quoted_str = true;
        }
      }
      _ => {}
    }
  }
  !saw_quoted_str
}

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
      let Some(ty) = (if raw == 0 {
        Some(SqlType::Unknown)
      } else {
        OidMap::from_oid(*oid)
      }) else {
        return false;
      };
      ty == cached_ty && (raw == 0 || slot.param_oid_li.get(idx).copied() == Some(raw))
    })
}

/// Materialized slot payload written into `self.plan.prepared`.
struct PreparedSlot<'a> {
  name: &'a str,
  trimmed_sql: Rc<str>,
  can_fast_exec: bool,
  needs_cluster_view: bool,
  param_oid_li: Rc<Vec<u32>>,
  param_type_slice: &'a [SqlType],
  col_name_li: Rc<Vec<String>>,
  col_ty_li: Rc<Vec<SqlType>>,
  col_tymod_li: Rc<Vec<i32>>,
  cached_plan: Option<CachedPlan>,
}

/// Inputs forwarded to the cold cache-miss branch of `parse_inner`.
struct MissParseReq<'a> {
  name: &'a str,
  text: &'a str,
  key_sql: &'a str,
  needs_cluster_view: bool,
  param_oid_li: &'a [u32],
  param_type_slice: &'a [SqlType],
  preloaded_catalog: Option<Rc<EmbedCatalog>>,
  timeout: TimeoutBudget,
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> EmbedSqlSession<B, P> {
  fn try_reuse_session_prepared(
    &mut self,
    name: &str,
    text: &str,
    param_oid_li: &[Oid],
    org_id: OrgId,
    db_id: DatabaseId,
  ) -> bool {
    !self.txn.host_batch
      && self.txn.state != TransactionStatus::FailedTransaction
      && self.guc.map.get(SQL_MODE_VAR).is_none()
      && self.plan.cached_catalog.is_some()
      && self.plan.cached_epoch == self.engine.db_epoch(org_id, db_id)
      && self.plan.cached_org_epoch == self.engine.sys_org_epoch()
      && self.plan.cached_org_dbs_epoch == self.engine.catalog.dir.borrow().org_dbs_epoch(org_id)
      && self.plan.prepared.get(name).is_some_and(|slot| {
        !slot.from_sql
          && slot.trimmed_sql.as_ref() == text
          && prepared_params_match(slot, param_oid_li)
          && self.cached_plan_entry(slot).is_some()
      })
  }

  /// Parses `text` outside the async generator frame so `Parsed` never inflates
  /// `parse_inner` or `parse_inner_miss`.
  #[inline(never)]
  fn analyze_miss_stmt(&self, text: &str, check_host_batch: bool) -> PgResult<bool> {
    if text.is_empty() {
      if check_host_batch {
        self.check_host_batch_stmt(None)?;
      }
      return Ok(false);
    }
    let parsed = parse(text).map_err(|err| pg_error(SQLSTATE_SYNTAX_ERROR, err.to_string()))?;
    if check_host_batch {
      self.check_host_batch_stmt(Some(&parsed))?;
    }
    Ok(parsed.stmt_li.first().is_some_and(|&stmt_id| {
      matches!(
        parsed.stmt(stmt_id),
        Stmt::Select(_)
          | Stmt::Insert(_)
          | Stmt::Update(_)
          | Stmt::Delete(_)
          | Stmt::Merge(_)
          | Stmt::Copy(_)
      )
    }))
  }

  #[inline(never)]
  fn probe_view_dml_describe(&self, catalog: &EmbedCatalog, text: &str) -> Option<(String, bool)> {
    view_dml_describe_sql(
      &self.engine,
      catalog,
      &self.identity.auth,
      &self.guc.map,
      text,
    )
  }

  #[inline(never)]
  fn probe_pl_select_describe(&self, text: &str) -> Option<PlSelectDesc> {
    self.pl_select_describe(text)
  }

  #[inline(never)]
  fn bind_cached_typed_cold(
    &mut self,
    catalog: &EmbedCatalog,
    sql: &str,
    param_type_li: &[SqlType],
  ) -> PgResult<Rc<CachedPlanEntry>> {
    self.bind_cached_typed(catalog, sql, param_type_li)
  }

  #[inline(never)]
  async fn catalog_snapshot_cold(&mut self, timeout: TimeoutBudget) -> PgResult<Rc<EmbedCatalog>> {
    hio_exec::cold_pin(|| self.catalog_snapshot(timeout)).await
  }

  #[inline(never)]
  async fn refresh_stale_catalog_cold(
    &mut self,
    timeout: TimeoutBudget,
  ) -> PgResult<Rc<EmbedCatalog>> {
    hio_exec::cold_pin(|| self.refresh_stale_catalog(timeout)).await
  }

  #[inline(never)]
  fn upsert_prepared_slot(&mut self, data: PreparedSlot<'_>) {
    if let Some(slot) = self.plan.prepared.get_mut(data.name) {
      slot.trimmed_sql = data.trimmed_sql;
      slot.can_fast_exec = data.can_fast_exec;
      slot.from_sql = false;
      slot.needs_cluster_view = data.needs_cluster_view;
      slot.param_oid_li = data.param_oid_li;
      slot.cache_param_type_li.clear();
      slot
        .cache_param_type_li
        .extend_from_slice(data.param_type_slice);
      slot.col_name_li = data.col_name_li;
      slot.col_ty_li = data.col_ty_li;
      slot.col_tymod_li = data.col_tymod_li;
      slot.cached_plan = data.cached_plan;
    } else {
      self.plan.prepared.insert(
        data.name.to_owned(),
        Prepared {
          trimmed_sql: data.trimmed_sql,
          can_fast_exec: data.can_fast_exec,
          from_sql: false,
          needs_cluster_view: data.needs_cluster_view,
          param_oid_li: data.param_oid_li,
          cache_param_type_li: data.param_type_slice.to_vec(),
          col_name_li: data.col_name_li,
          col_ty_li: data.col_ty_li,
          col_tymod_li: data.col_tymod_li,
          cached_plan: data.cached_plan,
        },
      );
    }
  }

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
    if !name.is_empty()
      && self
        .plan
        .prepared
        .get(name)
        .is_some_and(|slot| slot.from_sql)
    {
      return Err(pg_error(
        SQLSTATE_DUPLICATE_PREPARED,
        format!("prepared statement \"{name}\" already exists"),
      ));
    }
    let at_cap = if self.plan.server_prep_eviction {
      let wire_cnt = self
        .plan
        .prepared
        .values()
        .filter(|slot| !slot.from_sql)
        .count();
      if wire_cnt == 0 {
        self.plan.prepared.len() >= PREPARED_CAP
      } else {
        self.plan.prepared.len() > PREPARED_CAP
      }
    } else {
      self.plan.prepared.len() >= PREPARED_CAP
    };
    if !self.plan.prepared.contains_key(name) && at_cap {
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
    if self.try_reuse_session_prepared(name, text, param_oid_li, org_id, db_id) {
      return Ok(());
    }
    let mut stack_oid_li = [0_u32; STACK_OID_CAP];
    let mut heap_oid_li = Vec::new();
    let param_oid_li = copy_raw_oid_li(param_oid_li, &mut stack_oid_li, &mut heap_oid_li);
    // Decide once, at prepare time, whether execution must refresh the cluster
    // view; every later `Execute` reuses the flag instead of rescanning the SQL.
    let needs_cluster_view = Self::needs_cluster_view(text);
    let has_custom_oid = param_oid_li
      .iter()
      .any(|&oid| oid != 0 && OidMap::from_oid(Oid::new(oid)).is_none());
    let preloaded_catalog = if has_custom_oid {
      Some(self.catalog_snapshot_cold(timeout).await?)
    } else {
      None
    };
    let mut stack_ty_li = [SqlType::Unknown; STACK_OID_CAP];
    let mut heap_ty_li = Vec::new();
    let resolved_ty_li = resolve_param_type_li_into(
      param_oid_li,
      preloaded_catalog.as_deref(),
      &mut stack_ty_li,
      &mut heap_ty_li,
    )?;
    let (key_sql, param_type_slice): (&str, &[SqlType]) =
      if resolved_ty_li.is_empty() || !is_normal_sql_unchanged(text) {
        (text, &[])
      } else {
        (text, resolved_ty_li)
      };
    if let Some(entry) = self.lookup_plan_cache(key_sql, param_type_slice) {
      if self.txn.host_batch {
        let _ = self.analyze_miss_stmt(text, true)?;
      }
      let merged_param_oid_li = merge_param_oid_li(param_oid_li, &entry.inferred_param_li);
      let cached_plan = Some(self.make_cached_plan(Rc::clone(&entry)));
      self.upsert_prepared_slot(PreparedSlot {
        name,
        trimmed_sql: Rc::clone(&entry.trimmed_sql),
        can_fast_exec: entry.can_fast_exec,
        needs_cluster_view,
        param_oid_li: merged_param_oid_li,
        param_type_slice,
        col_name_li: Rc::clone(&entry.col_name_li),
        col_ty_li: Rc::clone(&entry.col_ty_li),
        col_tymod_li: Rc::clone(&entry.col_tymod_li),
        cached_plan,
      });
      return Ok(());
    }
    hio_exec::cold_pin(|| {
      self.parse_inner_miss(MissParseReq {
        name,
        text,
        key_sql,
        needs_cluster_view,
        param_oid_li,
        param_type_slice,
        preloaded_catalog,
        timeout,
      })
    })
    .await
  }

  /// Cold path executed only when both the session prepared slot and the shared
  /// core plan cache miss; isolated behind `cold_pin` and non-inlined helpers so
  /// binder/parser state never inflates `parse_inner` or caller stacks.
  #[inline(never)]
  async fn parse_inner_miss(&mut self, req: MissParseReq<'_>) -> PgResult<()> {
    let MissParseReq {
      name,
      text,
      key_sql,
      needs_cluster_view,
      param_oid_li,
      param_type_slice,
      mut preloaded_catalog,
      timeout,
    } = req;
    let is_query_or_dml = self.analyze_miss_stmt(text, self.txn.host_batch)?;
    let mut catalog = match preloaded_catalog.take() {
      Some(cat) => cat,
      None => self.catalog_snapshot_cold(timeout).await?,
    };
    if let Some(desc) = self.probe_pl_select_describe(text) {
      self.store_pl_select_prepared(name, text, needs_cluster_view, param_oid_li, desc);
      return Ok(());
    }
    if let Some((describe_sql, has_returning)) = self.probe_view_dml_describe(&catalog, text) {
      let mut bind_res = self.bind_cached_typed_cold(&catalog, &describe_sql, param_type_slice);
      if let Err(diag) = &bind_res
        && self.stale_bind_retry(diag)
      {
        catalog = self.refresh_stale_catalog_cold(timeout).await?;
        bind_res = self.bind_cached_typed_cold(&catalog, &describe_sql, param_type_slice);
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
      self.upsert_prepared_slot(PreparedSlot {
        name,
        trimmed_sql: Rc::from(text),
        can_fast_exec: false,
        needs_cluster_view,
        param_oid_li: merged_param_oid_li,
        param_type_slice,
        col_name_li,
        col_ty_li,
        col_tymod_li,
        cached_plan: None,
      });
      return Ok(());
    }
    let mut bind_res = self.bind_cached_typed_cold(&catalog, key_sql, param_type_slice);
    // A plan cached before a remote DDL can name a dropped or newly created
    // object (including routines). The shared recovery marks the scope stale,
    // reloads it atomically and re-resolves the statement once.
    if let Err(diag) = &bind_res
      && self.stale_bind_retry(diag)
    {
      let undefined_function = diag.sqlstate == SQLSTATE_UNDEFINED_FUNCTION;
      catalog = self.refresh_stale_catalog_cold(timeout).await?;
      if undefined_function && let Some(desc) = self.probe_pl_select_describe(text) {
        self.store_pl_select_prepared(name, text, needs_cluster_view, param_oid_li, desc);
        return Ok(());
      }
      bind_res = self.bind_cached_typed_cold(&catalog, key_sql, param_type_slice);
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
    self.upsert_prepared_slot(PreparedSlot {
      name,
      trimmed_sql,
      can_fast_exec,
      needs_cluster_view,
      param_oid_li: merged_param_oid_li,
      param_type_slice,
      col_name_li,
      col_ty_li,
      col_tymod_li,
      cached_plan,
    });
    Ok(())
  }
}

//! Extended-query portal execution.

use core::pin::pin;

use anydb_base::{
  DatabaseId, SQLSTATE_DEADLOCK_DETECTED, SQLSTATE_IO_ERROR, SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
  SQLSTATE_SERIALIZATION_FAILURE,
};
use anydb_catalog::CancelReason;
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::TenantPlaneSpi;

use super::{
  prelude::*,
  retry::{StaleRebindOut, StaleRebindReq},
  *,
};
use crate::{engine::OrgId, sql::dml_host::view_dml_describe_sql};

mod stream;

fn is_retryable_ro_point_diag(d: &PgDiag) -> bool {
  let m = &d.message;
  matches!(
    d.sqlstate,
    SQLSTATE_SERIALIZATION_FAILURE | SQLSTATE_DEADLOCK_DETECTED
  ) || (d.sqlstate == SQLSTATE_PROGRAM_LIMIT_EXCEEDED && m.contains("retry attempts exhausted"))
    || (d.sqlstate == SQLSTATE_IO_ERROR
      && (m.starts_with("region error:")
        || m.starts_with("stale epoch:")
        || m.starts_with("storage unavailable: unconfirmed read floor")))
}

/// Prepared metadata shared by fast and slow portal execution arms.
struct PortalExecCtx<'a> {
  portal: &'a str,
  catalog: &'a Rc<EmbedCatalog>,
  trimmed_sql: &'a Rc<str>,
  param_oid_li: &'a Rc<Vec<u32>>,
  result_fmt_li: &'a [FormatCode],
  budget: TimeoutBudget,
  abort: &'a AbortToken,
}

/// Mutable output column metadata updated on a prepared-plan cache miss.
struct PortalColMeta<'a> {
  name_li: &'a mut Rc<Vec<String>>,
  ty_li: &'a mut Rc<Vec<SqlType>>,
  tymod_li: &'a mut Rc<Vec<i32>>,
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> EmbedSqlSession<B, P> {
  pub(super) async fn abort_if_in_txn<T>(&mut self, res: PgResult<T>) -> PgResult<T> {
    if res.is_err() && self.txn.state == TransactionStatus::InTransaction {
      let _ = pinned(|| self.abort_statement()).await;
    }
    res
  }

  /// Acquires implicit table locks and prewrite guard for a planned statement.
  pub(in crate::sql) async fn acquire_sql_table_locks(
    &mut self,
    sql: &str,
    budget: TimeoutBudget,
  ) -> PgResult<()> {
    let Ok(parsed) = parse(sql) else {
      return Ok(());
    };
    let Some(&stmt_id) = parsed.stmt_li.first() else {
      return Ok(());
    };
    // Read-only statements in an implicit pipeline still use the zero-TSO check.
    let implicit_read = self.txn.state == TransactionStatus::InTransaction
      && !self.txn.explicit
      && self.txn.shared.is_none()
      && !ast_writes(&parsed, stmt_id);
    if implicit_read {
      self.txn.state = TransactionStatus::Idle;
    }
    let acquired = pinned(|| self.acquire_statement_table_locks(&parsed, stmt_id, budget)).await;
    if implicit_read {
      self.txn.state = TransactionStatus::InTransaction;
    }
    self.abort_if_in_txn(acquired).await?;
    if (self.txn.state == TransactionStatus::Idle || implicit_read)
      && !matches!(parsed.stmt(stmt_id), Stmt::Copy(_))
    {
      pinned(|| self.guard_statement_table_locks(budget)).await?;
    }
    Ok(())
  }

  /// Reuses the session's cached catalog for live-lease autocommit point selects.
  fn try_reuse_point_catalog(&self, is_ro_point: bool) -> Option<Rc<EmbedCatalog>> {
    if !is_ro_point || !self.engine.is_node_lease_live() {
      return None;
    }
    let cached = self.plan.cached_catalog.as_ref()?;
    let org_id = OrgId::new(self.identity.auth.tenant_id.get());
    let db_id = DatabaseId::new(self.identity.auth.db_id.get());
    if !self.engine.db_loaded(org_id, db_id)
      || self.engine.db_epoch(org_id, db_id) != self.plan.cached_epoch
      || self.engine.sys_org_epoch() != self.plan.cached_org_epoch
      || !self.engine.catalog.dir.borrow().org_dbs_loaded(org_id)
    {
      return None;
    }
    let org_key = (org_id, DatabaseId::new(0));
    if self.engine.inval.db_state.borrow().contains_key(&org_key)
      && !self.engine.db_loaded(org_id, DatabaseId::new(0))
    {
      return None;
    }
    Some(Rc::clone(cached))
  }

  /// Records the active portal name without allocating for the unnamed portal `""`.
  #[inline]
  fn set_active_portal(&self, portal: &str) {
    let mut slot = self.plan.active_portal.borrow_mut();
    if let Some(buf) = slot.as_mut() {
      buf.clear();
      buf.push_str(portal);
    } else {
      *slot = Some(
        (!portal.is_empty())
          .then(|| portal.to_owned())
          .unwrap_or_default(),
      );
    }
  }

  #[inline]
  fn active_portal_ref(&self, portal: &str) -> PgResult<&Portal<B, P>> {
    self
      .plan
      .portal
      .get(portal)
      .filter(|p| p.active)
      .ok_or_else(|| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "unknown portal"))
  }

  /// Decodes a portal's flat-buffered parameters without cloning raw byte buffers.
  pub(super) fn decode_bound_param_li(
    &self,
    portal: &str,
    catalog: &EmbedCatalog,
    plan: Option<&PlanIr>,
    param_oid_li: &[u32],
    param_fmt_li: &[FormatCode],
  ) -> PgResult<Vec<OwnedDatum>> {
    self.decode_params(portal, catalog, plan, param_oid_li, Some(param_fmt_li))
  }

  fn decode_params(
    &self,
    portal: &str,
    catalog: &EmbedCatalog,
    plan: Option<&PlanIr>,
    param_oid_li: &[u32],
    param_fmt_override: Option<&[FormatCode]>,
  ) -> PgResult<Vec<OwnedDatum>> {
    let bound = self.active_portal_ref(portal)?;
    if bound.param_span_li.is_empty() {
      return Ok(Vec::new());
    }
    let fmt_li = param_fmt_override.unwrap_or(&bound.param_format_li);
    let (buf, span_li) = (&bound.param_buf, &bound.param_span_li);
    match plan {
      Some(plan) => Self::decode_param_li(catalog, plan, param_oid_li, fmt_li, buf, span_li),
      None => Self::decode_param_li_oid(catalog, param_oid_li, fmt_li, buf, span_li),
    }
  }

  /// Stores the session's materialized output buffers into the portal cache.
  fn store_portal_cache(&mut self, portal: &str) {
    let built = self.take_output_cache();
    if let Some(bound) = self.plan.portal.get_mut(portal) {
      bound.row_off = 0;
      bound.cache = Some(built);
    }
  }

  /// Recycles cleared buffers from a retired [`PortalCache`] into `self.output`.
  pub(super) fn recycle_output_cache(&mut self, mut cache: PortalCache) {
    fn keep<T>(dst: &mut Vec<T>, src: Vec<T>) {
      if src.capacity() > dst.capacity() {
        *dst = src;
      }
    }
    cache.clear_keep_cap();
    keep(&mut self.output.out_flat_buf, cache.flat_buf);
    keep(&mut self.output.out_flat_span_li, cache.flat_span_li);
    keep(&mut self.output.col_fmt_li, cache.col_fmt_li);
    if cache.tag.capacity() > self.output.out_tag.capacity() {
      self.output.out_tag = cache.tag;
    }
  }

  /// Moves the session's materialized output buffers into a [`PortalCache`].
  fn take_output_cache(&mut self) -> PortalCache {
    PortalCache {
      col_name_li: take(&mut self.output.col_name_li),
      col_ty_li: take(&mut self.output.col_ty_li),
      col_tymod_li: take(&mut self.output.col_tymod_li),
      col_fmt_li: take(&mut self.output.col_fmt_li),
      flat_buf: take(&mut self.output.out_flat_buf),
      flat_span_li: take(&mut self.output.out_flat_span_li),
      flat_row_cnt: take(&mut self.output.out_flat_row_cnt),
      flat_col_cnt: take(&mut self.output.out_flat_col_cnt),
      tag: take(&mut self.output.out_tag),
      copy_out: take(&mut self.output.out_copy),
      copy_in: take(&mut self.output.out_copy_in),
    }
  }

  /// Rebinds one prepared statement after a stale-schema fence hit.
  async fn rebind_stale_portal(
    &mut self,
    portal: &str,
    trimmed_sql: &str,
    param_oid_li: &[u32],
    budget: TimeoutBudget,
  ) -> PgResult<StaleRebindOut> {
    let bound = self.active_portal_ref(portal)?;
    let (stmt_name, param_fmt_li) = (bound.stmt.clone(), bound.param_format_li.clone());
    self
      .rebind_stale_prepared(StaleRebindReq {
        stmt_name: &stmt_name,
        sql: trimmed_sql,
        portal,
        param_oid_li,
        param_fmt_li: &param_fmt_li,
        budget,
      })
      .await
  }

  #[cold]
  async fn rebind_and_run_plan(&mut self, ctx: &PortalExecCtx<'_>) -> PgResult<()> {
    let rebind = self
      .rebind_stale_portal(ctx.portal, ctx.trimmed_sql, ctx.param_oid_li, ctx.budget)
      .await?;
    // Reload durable table-lock assertions before replaying in the new txn.
    pinned(|| self.guard_statement_table_locks(ctx.budget)).await?;
    let e = rebind.entry;
    self
      .run_plan_cancellable(PlanRunReq {
        sql: ctx.trimmed_sql,
        plan: Rc::clone(&e.plan),
        point_fast: e.point_fast.clone(),
        point_update: e.point_update.clone(),
        col_name_li: Some(Rc::clone(&e.col_name_li)),
        col_ty_li: Some(Rc::clone(&e.col_ty_li)),
        col_tymod_li: Some(Rc::clone(&e.col_tymod_li)),
        budget: ctx.budget,
        abort: ctx.abort,
        max_row: None,
        param_li: rebind.param_li,
        result_fmt_li: ctx.result_fmt_li,
        catalog: rebind.catalog,
      })
      .await
  }

  #[cold]
  async fn run_portal_slow_dispatch(
    &mut self,
    ctx: &PortalExecCtx<'_>,
    cached_entry: Option<&Rc<CachedPlanEntry>>,
  ) -> PgResult<()> {
    let bound_entry = cached_entry.map(|h| Rc::clone(&h.plan)).or_else(|| {
      let tys = self
        .plan
        .portal
        .get(ctx.portal)
        .and_then(|b| self.plan.prepared.get(&b.stmt))
        .map(|p| p.cache_param_type_li.clone())?;
      self
        .bind_cached_typed(ctx.catalog, ctx.trimmed_sql, &tys)
        .ok()
        .map(|e| Rc::clone(&e.plan))
    });
    let decoded = self.decode_params(
      ctx.portal,
      ctx.catalog,
      bound_entry.as_deref(),
      ctx.param_oid_li,
      None,
    );
    let param_li = self.abort_if_in_txn(decoded).await?;
    let req = DispatchReq {
      sql: ctx.trimmed_sql,
      budget: ctx.budget,
      abort: ctx.abort,
      max_row: None,
      param_li,
      result_fmt_li: ctx.result_fmt_li,
    };
    let fut = Box::pin(self.dispatch(req));
    let result = match self.cancel_token() {
      Some(token) => match select(fut, token.aborted()).await {
        Either::Left(res) => res,
        Either::Right(()) => {
          let _ = pinned(|| self.abort_statement()).await;
          return Err(self.remote_cancel_diag());
        }
      },
      None => fut.await,
    };
    self.abort_if_in_txn(result).await?;
    self.store_portal_cache(ctx.portal);
    Ok(())
  }

  async fn run_portal(
    &mut self,
    portal: &str,
    max_row: u32,
    timeout: TimeoutBudget,
    abort: &AbortToken,
    is_ro_point: bool,
  ) -> PgResult<(usize, usize, bool)> {
    if !is_ro_point {
      self.set_active_portal(portal);
    }
    let budget = self.statement_budget(timeout);
    if self.txn.state == TransactionStatus::FailedTransaction && !self.portal_is_txn_control(portal)
    {
      return Err(failed_txn_diag());
    }
    self.sync_plugin_scope();

    let mut streamed_this_call = false;
    let mut stream_suspended = false;
    let existing_stream = self
      .plan
      .portal
      .get_mut(portal)
      .filter(|p| p.active)
      .ok_or_else(|| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "unknown portal"))?
      .stream
      .take();

    if let Some(stream) = existing_stream {
      stream_suspended =
        pinned(|| self.run_portal_existing_stream(portal, stream, max_row, budget, abort)).await?;
      streamed_this_call = true;
    } else if self.active_portal_ref(portal)?.cache.is_none() {
      let catalog = match self.try_reuse_point_catalog(is_ro_point) {
        Some(cached) => cached,
        None => {
          self
            .abort_if_in_txn(pinned(|| self.catalog_snapshot(budget)).await)
            .await?
        }
      };
      let bound = self.active_portal_ref(portal)?;
      let prepared = self
        .plan
        .prepared
        .get(&bound.stmt)
        .ok_or_else(|| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "unknown statement"))?;
      let cached_entry = self.cached_plan_entry(prepared);
      let trimmed_sql = Rc::clone(&prepared.trimmed_sql);
      let param_oid_li = Rc::clone(&prepared.param_oid_li);
      let mut col_name_li = Rc::clone(&prepared.col_name_li);
      let mut col_ty_li = Rc::clone(&prepared.col_ty_li);
      let mut col_tymod_li = Rc::clone(&prepared.col_tymod_li);
      let can_fast_exec = prepared.can_fast_exec
        && (cached_entry.is_some()
          || view_dml_describe_sql(
            &self.engine,
            &catalog,
            &self.identity.auth,
            &self.guc.map,
            &trimmed_sql,
          )
          .is_none());
      let result_fmt_li = self
        .plan
        .portal
        .get_mut(portal)
        .map_or_else(Vec::new, |bound| take(&mut bound.result_format_li));
      let ctx = PortalExecCtx {
        portal,
        catalog: &catalog,
        trimmed_sql: &trimmed_sql,
        param_oid_li: &param_oid_li,
        result_fmt_li: &result_fmt_li,
        budget,
        abort,
      };
      let exec_res = if can_fast_exec {
        let cols = PortalColMeta {
          name_li: &mut col_name_li,
          ty_li: &mut col_ty_li,
          tymod_li: &mut col_tymod_li,
        };
        self
          .run_portal_fast(&ctx, cached_entry, cols, max_row)
          .await
      } else {
        pinned(|| self.run_portal_slow_dispatch(&ctx, cached_entry.as_ref()))
          .await
          .map(|()| None)
      };
      if let Some(bound) = self.plan.portal.get_mut(portal) {
        bound.result_format_li = result_fmt_li;
      }
      if let Some(suspended) = exec_res? {
        stream_suspended = suspended;
        streamed_this_call = true;
      }
    }

    let bound = self
      .plan
      .portal
      .get_mut(portal)
      .filter(|p| p.active)
      .ok_or_else(|| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "unknown portal"))?;
    let total = bound
      .cache
      .as_ref()
      .ok_or_else(|| internal("portal cache is missing"))?
      .row_cnt();
    let (offset, end, suspended) = if streamed_this_call {
      (0, total, stream_suspended)
    } else {
      let offset = bound.row_off;
      let limit = (max_row == 0).then_some(total).unwrap_or(max_row as usize);
      let end = offset.saturating_add(limit).min(total);
      (offset.min(total), end, end < total)
    };
    bound.row_off = end;
    diag::check_deadline(budget)?;
    Ok((offset, end, suspended))
  }

  async fn run_portal_fast(
    &mut self,
    ctx: &PortalExecCtx<'_>,
    cached_entry: Option<Rc<CachedPlanEntry>>,
    cols: PortalColMeta<'_>,
    max_row: u32,
  ) -> PgResult<Option<bool>> {
    if self.txn.state == TransactionStatus::FailedTransaction {
      return Err(failed_txn_diag());
    }
    self.reset_output();
    let entry = match cached_entry {
      Some(hit) => hit,
      None => {
        let (entry, name_li, ty_li, mod_li) =
          pinned(|| self.bind_portal_miss(ctx.portal, ctx.catalog, ctx.trimmed_sql)).await?;
        (*cols.name_li, *cols.ty_li, *cols.tymod_li) = (name_li, ty_li, mod_li);
        entry
      }
    };
    let checked = self.check_read_only_plan(&entry.plan);
    self.abort_if_in_txn(checked).await?;
    let plan = Rc::clone(&entry.plan);
    let point_fast = entry.point_fast.clone();
    let point_update = entry.point_update.clone();
    let decoded = self.decode_params(ctx.portal, ctx.catalog, Some(&plan), ctx.param_oid_li, None);
    let mut param_li = self.abort_if_in_txn(decoded).await?;
    let mut skip_finish_locks = false;
    let lock_res = match self.try_acquire_cached_weak_locks(
      &entry.table_locks,
      entry.point_update.is_some(),
      ctx.budget,
    ) {
      Some(res) => {
        skip_finish_locks = res.is_ok()
          && !entry.table_locks.is_write
          && entry.point_fast.as_ref().is_some_and(|f| f.lock.is_none());
        res
      }
      None => pinned(|| self.acquire_sql_table_locks(ctx.trimmed_sql, ctx.budget)).await,
    };
    if let Err(diag) = lock_res {
      return self
        .finish_statement_locks(TimeoutBudget::empty(), Err(diag))
        .await
        .map(|()| None);
    }
    let (mut ro_done, mut outcome) = (false, Ok(()));
    if !self.txn.explicit
      && self.txn.shared.is_none()
      && !self.txn.host_batch
      && max_row == 0
      && self.default_isolation_level().is_read_committed()
      && let Some(fast) = point_fast.as_deref().filter(|f| f.lock.is_none())
      && matches!(
        plan.node(plan.root()),
        Some(PlanNode::Project { .. } | PlanNode::Limit { .. })
      )
    {
      match self
        .run_ro_point_autocommit(ctx, &plan, fast, &mut param_li, &cols)
        .await
      {
        Ok(done) => ro_done = done,
        Err(diag) => outcome = Err(diag),
      }
    }
    if outcome.is_ok() && !ro_done {
      let req = PlanRunReq {
        sql: ctx.trimmed_sql,
        plan,
        point_fast,
        point_update,
        col_name_li: Some(Rc::clone(cols.name_li)),
        col_ty_li: Some(Rc::clone(cols.ty_li)),
        col_tymod_li: Some(Rc::clone(cols.tymod_li)),
        budget: ctx.budget,
        abort: ctx.abort,
        max_row: None,
        param_li,
        result_fmt_li: ctx.result_fmt_li,
        catalog: Rc::clone(ctx.catalog),
      };
      if self.is_streamable_select(&req.plan, req.point_fast.as_deref(), max_row) {
        return match pinned(|| self.run_portal_streamed(ctx.portal, req, max_row, ctx.param_oid_li))
          .await
        {
          Ok(true) => Ok(Some(true)),
          Ok(false) => {
            if !skip_finish_locks || self.has_session_table_locks() {
              self.finish_statement_locks(ctx.budget, Ok(())).await?;
            }
            Ok(Some(false))
          }
          Err(diag) => self
            .finish_statement_locks(TimeoutBudget::empty(), Err(diag))
            .await
            .map(|()| Some(false)),
        };
      }
      outcome = self.run_plan_cancellable(req).await;
      if outcome.is_err() && self.take_stale_schema_retry() {
        outcome = pinned(|| self.rebind_and_run_plan(ctx)).await;
      }
    }
    if outcome.is_err() && self.txn.state == TransactionStatus::InTransaction {
      let _ = pinned(|| self.abort_statement()).await;
    }
    if !skip_finish_locks || outcome.is_err() || self.has_session_table_locks() {
      self.finish_statement_locks(ctx.budget, outcome).await?;
    }
    self.store_portal_cache(ctx.portal);
    Ok(None)
  }

  /// Whether the portal executes a transaction-control command allowed in failed blocks.
  fn portal_is_txn_control(&self, portal: &str) -> bool {
    self
      .active_portal_ref(portal)
      .ok()
      .and_then(|bound| self.plan.prepared.get(&bound.stmt))
      .is_some_and(|p| {
        is_txn_control_sql(
          strip_comment(&p.trimmed_sql)
            .trim()
            .trim_end_matches(';')
            .trim(),
        )
      })
  }

  /// Executes an unlocked autocommit point select directly into session flat buffers.
  async fn run_ro_point_autocommit(
    &mut self,
    ctx: &PortalExecCtx<'_>,
    plan: &Rc<PlanIr>,
    fast: &PointSelectFastPlan,
    param_li: &mut Vec<OwnedDatum>,
    cols: &PortalColMeta<'_>,
  ) -> PgResult<bool> {
    check_plan_table_priv(
      &self.engine,
      &self.identity.auth,
      Some(ctx.catalog.as_ref()),
      plan,
      self.backend_pid(),
    )?;
    self.env.point_kind.set(None);
    self.txn.stale_schema_hit = false;
    resolve_col_fmt_li_into(cols.ty_li, ctx.result_fmt_li, &mut self.output.col_fmt_li);
    let need_tz = output::result_needs_time_zone(cols.ty_li, &self.output.col_fmt_li);
    let tz = if fast.needs_effect || need_tz {
      self
        .guc
        .map
        .get("timezone")
        .map_or(TIME_ZONE, String::as_str)
    } else {
      ""
    };
    let tz_spec = need_tz.then(|| TimeZoneSpec::parse(tz));
    let cancel = self.cancel_token();
    self.output.out_flat_buf.clear();
    self.output.out_flat_span_li.clear();
    let outcome = {
      let mut flat_out = FastFlatOut {
        buf: &mut self.output.out_flat_buf,
        span_li: &mut self.output.out_flat_span_li,
        col_ty_li: cols.ty_li,
        col_fmt_li: &self.output.col_fmt_li,
        time_zone: tz_spec.as_ref(),
      };
      let sctx = AutocommitSelectCtx {
        engine: &self.engine,
        time_zone: tz,
        point_kind: Some(&self.env.point_kind),
      };
      let exec = execute_point_select_autocommit(
        sctx,
        fast,
        plan,
        param_li,
        (self.env.stmt_now_micro, ctx.budget),
        &mut flat_out,
      );
      let timed = async {
        match ctx.budget.effective_deadline() {
          Some(dl) => timeout_at(dl, exec).await.unwrap_or_else(|_| {
            let k = ctx
              .budget
              .expired_kind_now()
              .unwrap_or(TimeoutKind::Statement);
            Err(pg_error(k.sqlstate(), k.message()))
          }),
          None => exec.await,
        }
      };
      match cancel {
        Some(tok) => match select(pin!(timed), tok.aborted()).await {
          Either::Left(res) => Some(res),
          Either::Right(()) => None,
        },
        None => Some(timed.await),
      }
    };
    let Some(outcome) = outcome else {
      let _ = pinned(|| self.abort_statement()).await;
      return Err(self.remote_cancel_diag());
    };
    match outcome {
      Ok(Some(cnt)) => {
        self.env.metric.record_request();
        self.output.col_name_li = Some(Rc::clone(cols.name_li));
        self.output.col_ty_li = Some(Rc::clone(cols.ty_li));
        self.output.col_tymod_li = Some(Rc::clone(cols.tymod_li));
        self.output.out_flat_row_cnt = cnt;
        self.output.out_flat_col_cnt = cols.ty_li.len();
        self.output.out_tag.clear();
        self.output.out_tag.push_str("SELECT ");
        self.output.out_tag.push_str(ItoaBuffer::new().format(cnt));
        Ok(true)
      }
      Ok(None) => Ok(false),
      Err(d) if self.txn.state == TransactionStatus::Idle && is_retryable_ro_point_diag(&d) => {
        Ok(false)
      }
      Err(d) => Err(d),
    }
  }

  /// Begins portal execution, skipping `activity_map` writes on cached read-only point selects.
  async fn begin_portal_exec(
    &mut self,
    session_pid: u32,
    meta: txn::PortalExecMeta,
    timeout: TimeoutBudget,
  ) -> PgResult<bool> {
    let org_id = OrgId::new(self.identity.login_auth.tenant_id.get());
    if meta.ro_point
      && !meta.needs_cluster_view
      && let Some(snapshot) = self.engine.cached_org_snapshot(org_id)
    {
      let role_id = RoleId::new(self.identity.login_auth.principal_id.get());
      self.txn.commit_cancelled.set(false);
      self.plan.active_portal.replace(None);
      if self
        .env
        .cancel
        .as_mut()
        .is_some_and(|c| c.take_cancelled(&self.engine, session_pid))
        || self.is_terminated()
      {
        return Err(self.remote_cancel_diag());
      }
      if snapshot
        .pg_role_of(role_id)
        .is_some_and(|r| r.org_id == org_id && (r.disabled || r.frozen))
      {
        let _ = self
          .engine
          .cancel_backend_with(session_pid, CancelReason::Terminate);
        return Err(self.remote_cancel_diag());
      }
      if let Some(k) = timeout
        .effective_deadline()
        .and_then(|_| timeout.expired_kind_now())
      {
        return Err(pg_error(k.sqlstate(), k.message()));
      }
      if let Some(app) = self.guc.map.get("application_name") {
        self.engine.sync_session_app_name(session_pid, app);
      }
      return Ok(true);
    }
    let (sql, view, ro) = (meta.sql, meta.needs_cluster_view, meta.ro_point);
    match self.try_begin_execution_fast(session_pid, sql, view, timeout, ro) {
      Ok(res) => res.map(|()| false),
      Err(sql) => pinned(|| self.begin_execution_inner(session_pid, sql, view, timeout, ro))
        .await
        .map(|()| false),
    }
  }

  async fn finish_portal_exec(
    engine: &EngineCtx<B, P>,
    session_pid: u32,
    timeout: TimeoutBudget,
    ro_skipped_activity: bool,
  ) {
    if !ro_skipped_activity {
      Self::finish_execution(engine, session_pid, timeout).await;
    } else if !engine.cluster.signal_li.borrow().is_empty() {
      let _ = pinned(|| engine.flush_cancel_signal_li(timeout)).await;
    }
  }

  /// Runs one extended-protocol portal under the statement budget.
  pub(super) async fn execute_portal<'s>(
    &'s mut self,
    portal: &str,
    max_row: u32,
    timeout: TimeoutBudget,
    abort: &AbortToken,
    flat: bool,
  ) -> PgResult<ExecOutput<'s>> {
    let meta = self.portal_exec_meta(portal, max_row);
    if !meta.skip_stmt_now {
      self.env.stmt_now_micro = now_us();
    }
    let _active = Rc::clone(&self.env.metric).enter_active();
    let engine = Rc::clone(&self.engine);
    let session_pid = u32::try_from(self.advisory_session()).unwrap_or(0);
    if self.output.copy_out_stream.is_some() {
      pinned(|| self.reap_copy_out(timeout)).await;
    }
    let resuming_stream = self
      .active_portal_ref(portal)
      .is_ok_and(|p| p.stream.is_some());
    if !(meta.ro_point && !resuming_stream && !self.has_table_lock_work()) {
      pinned(|| self.flush_table_lock_releases(timeout)).await?;
      if self.txn.state == TransactionStatus::Idle
        && !resuming_stream
        && self.has_session_table_locks()
      {
        pinned(|| self.release_table_locks_durable(timeout)).await?;
      }
    }
    let ro_point = meta.ro_point;
    let ro_skipped_activity = match self.begin_portal_exec(session_pid, meta, timeout).await {
      Ok(skipped) => skipped,
      Err(diag) => {
        let _ = pinned(|| self.abort_statement()).await;
        Self::finish_portal_exec(&engine, session_pid, timeout, false).await;
        return Err(diag);
      }
    };
    if abort.is_aborted() {
      let _ = pinned(|| self.abort_statement()).await;
      Self::finish_portal_exec(&engine, session_pid, timeout, ro_skipped_activity).await;
      return Err(self.remote_cancel_diag());
    }
    let run_result = self
      .run_portal(portal, max_row, timeout, abort, ro_point)
      .await;
    let result = self.finish_portal_run(portal, run_result, flat).await;
    Self::finish_portal_exec(&engine, session_pid, timeout, ro_skipped_activity).await;
    result
  }
}

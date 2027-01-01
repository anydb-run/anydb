//! Read-only autocommit point-select fast path and lightweight portal setup.

use core::{cell::Cell, pin::pin};

use anydb_base::{
  SQLSTATE_DEADLOCK_DETECTED, SQLSTATE_IO_ERROR, SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
  SQLSTATE_SERIALIZATION_FAILURE,
};
use anydb_catalog::CancelReason;
use anydb_spi_tenant::TenantPlaneSpi;

use super::*;
use crate::engine::OrgId;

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

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> EmbedSqlSession<B, P> {
  /// Executes an unlocked autocommit point select directly into session flat buffers.
  pub(super) async fn run_ro_point_autocommit(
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
    let tz_spec = need_tz.then(|| self.effective_time_zone_spec());
    let tz = if fast.needs_effect || need_tz {
      self
        .guc
        .map
        .get("timezone")
        .map_or(TIME_ZONE, String::as_str)
    } else {
      ""
    };
    let cancel = self.cancel_token();
    self.output.out_flat_buf.clear();
    self.output.out_flat_span_li.clear();
    let point_kind = Cell::new(None);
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
        point_kind: Some(&point_kind),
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
      self.output.out_flat_buf.clear();
      self.output.out_flat_span_li.clear();
      let _ = pinned(|| self.abort_statement()).await;
      return Err(self.remote_cancel_diag());
    };
    match outcome {
      Ok(Some(cnt)) => {
        if let Some(kind) = point_kind.get() {
          self.env.point_kind.set(Some(kind));
        }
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
      Ok(None) => {
        self.output.out_flat_buf.clear();
        self.output.out_flat_span_li.clear();
        Ok(false)
      }
      Err(d) if self.txn.state == TransactionStatus::Idle && is_retryable_ro_point_diag(&d) => {
        self.output.out_flat_buf.clear();
        self.output.out_flat_span_li.clear();
        Ok(false)
      }
      Err(d) => {
        self.output.out_flat_buf.clear();
        self.output.out_flat_span_li.clear();
        Err(d)
      }
    }
  }

  /// Begins portal execution, skipping `activity_map` writes on cached read-only point selects.
  pub(super) async fn begin_portal_exec(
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

  /// Finishes portal execution, flushing cancel signals on `ro_skipped_activity`
  /// consistently with [`Self::finish_execution`].
  pub(super) async fn finish_portal_exec(
    engine: &EngineCtx<B, P>,
    session_pid: u32,
    timeout: TimeoutBudget,
    ro_skipped_activity: bool,
  ) {
    if !ro_skipped_activity {
      Self::finish_execution(engine, session_pid, timeout).await;
    } else if !engine.cluster.signal_li.borrow().is_empty()
      && let Err(err) = pinned(|| engine.flush_cancel_signal_li(timeout)).await
    {
      // The statement result is already decided; surface the flush failure
      // consistently with `txn::finish_execution` instead of swallowing it.
      log::warn!("cancel-signal flush failed while finishing execution: {err}");
    }
  }
}

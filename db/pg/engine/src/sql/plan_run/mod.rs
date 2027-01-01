//! Physical plan execution and result encoding.

use core::cell::Cell;

use anydb_base::{Error as BaseError, now_instant};
use anydb_expr::{ExprId, ExprNode, FuncId};
use anydb_pg_binder::is_sys_func_name;
use anydb_pg_sysview::{ANYDB_SCHEMA, CRON_SCHEMA, PG_CATALOG, proc_by_name};
use anydb_spi_kv::KvStore;
use anydb_spi_plugin::PluginVolatility;
use anydb_spi_tenant::TenantPlaneSpi;
use hio_ctrl::AbortableBackoff;

mod budget;
mod exec;

pub(super) use budget::delay_abortable;
#[cfg(feature = "cron")]
use budget::is_retryable_autocommit_cron_plan;
use budget::{
  AUTOCOMMIT_RETRY_BACKOFF, AUTOCOMMIT_RETRY_WINDOW, AutocommitRetryKind,
  is_retryable_autocommit_diag, is_retryable_autocommit_insert_plan,
  is_retryable_autocommit_select_plan, run_with_budget,
};
pub(in crate::sql) use budget::{MAX_AUTOCOMMIT_INSERT_RETRY, is_retryable_autocommit_insert_diag};
use exec::resolve_output_cols;

use super::{dml_host::dml_target_table_id, prelude::*, *};

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> EmbedSqlSession<B, P> {
  /// Runs one plan while honoring the session cancel token.
  pub(in crate::sql) async fn run_plan_cancellable(&mut self, req: PlanRunReq<'_>) -> PgResult<()> {
    match self.cancel_token() {
      Some(token) => match select(Box::pin(self.run_plan(req)), token.aborted()).await {
        Either::Left(outcome) => outcome,
        Either::Right(()) => {
          let _ = pinned(|| self.abort_statement()).await;
          Err(self.remote_cancel_diag())
        }
      },
      None => self.run_plan(req).await,
    }
  }

  pub(in crate::sql) async fn run_plan(&mut self, req: PlanRunReq<'_>) -> PgResult<()> {
    self.env.point_kind.set(None);
    // Host batches are restricted to ordinary data-plane writes.
    if self.txn.host_batch {
      if req
        .plan
        .node_li
        .iter()
        .filter_map(dml_target_table_id)
        .any(|table| self.engine.static_schema(table).is_some())
      {
        return Err(pg_error(
          "25001",
          "control table writes cannot join a host batch transaction",
        ));
      }
      if self.host_batch_plan_blocks(&req.plan) {
        return Err(pg_error("25001", "nontransactional function in host batch"));
      }
    }
    let retry_kind = if self.txn.state == TransactionStatus::Idle && !self.txn.explicit {
      if is_retryable_autocommit_insert_plan(&self.engine, &req.catalog, &req.plan) {
        Some(AutocommitRetryKind::Insert)
      } else {
        #[cfg(feature = "cron")]
        {
          if is_retryable_autocommit_cron_plan(&req.plan) {
            Some(AutocommitRetryKind::Cron)
          } else if is_retryable_autocommit_select_plan(&req.plan) {
            Some(AutocommitRetryKind::Select)
          } else {
            None
          }
        }
        #[cfg(not(feature = "cron"))]
        {
          if is_retryable_autocommit_select_plan(&req.plan) {
            Some(AutocommitRetryKind::Select)
          } else {
            None
          }
        }
      }
    } else {
      None
    };
    let Some(retry_kind) = retry_kind else {
      return self.run_plan_once(req).await;
    };
    pinned(|| self.run_plan_autocommit_retry(req, retry_kind)).await
  }

  #[cold]
  async fn run_plan_autocommit_retry(
    &mut self,
    req: PlanRunReq<'_>,
    retry_kind: AutocommitRetryKind,
  ) -> PgResult<()> {
    let (budget, abort) = (req.budget, req.abort);
    let retry_until = now_instant() + AUTOCOMMIT_RETRY_WINDOW;
    let mut backoff =
      AbortableBackoff::new(AUTOCOMMIT_RETRY_BACKOFF, budget.effective_deadline(), abort);
    let mut attempt = 0_u32;
    loop {
      let guard_res = if attempt > 0 && self.txn.shared.is_none() {
        pinned(|| self.guard_statement_table_locks(budget)).await
      } else {
        Ok(())
      };
      let attempt_res = match guard_res {
        Ok(()) => {
          let attempt_req = PlanRunReq {
            sql: req.sql,
            plan: Rc::clone(&req.plan),
            point_fast: req.point_fast.as_ref().map(Rc::clone),
            point_update: req.point_update.as_ref().map(Rc::clone),
            col_name_li: req.col_name_li.as_ref().map(Rc::clone),
            col_ty_li: req.col_ty_li.as_ref().map(Rc::clone),
            col_tymod_li: req.col_tymod_li.as_ref().map(Rc::clone),
            budget: req.budget,
            abort: req.abort,
            max_row: req.max_row,
            param_li: req.param_li.clone(),
            result_fmt_li: req.result_fmt_li,
            catalog: Rc::clone(&req.catalog),
          };
          self.run_plan_once(attempt_req).await
        }
        Err(diag) => {
          if self.txn.state == TransactionStatus::Idle
            && !self.txn.explicit
            && self.txn.shared.is_some()
            && let Err(cleanup_err) = pinned(|| self.reset_txn_after_abort(budget, false)).await
          {
            log::debug!("cleanup after table lock guard failure reported: {cleanup_err:?}");
          }
          Err(diag)
        }
      };
      match attempt_res {
        Ok(()) => return Ok(()),
        Err(diag)
          if self.txn.state == TransactionStatus::Idle
            && self.txn.shared.is_none()
            && is_retryable_autocommit_diag(retry_kind, &diag) =>
        {
          let now = now_instant();
          if let Some(kind) = budget.expired_kind(now) {
            return Err(pg_error(kind.sqlstate(), kind.message()));
          }
          if now >= retry_until {
            return Err(diag);
          }
          attempt = attempt.saturating_add(1);
          self.reset_output();
          backoff
            .wait()
            .await
            .map_err(|err| match budget.backoff_error(err) {
              BaseError::Canceled => pg_error(
                SQLSTATE_QUERY_CANCELED,
                "canceling statement due to user request",
              ),
              BaseError::Timeout(kind) => pg_error(kind.sqlstate(), kind.message()),
              other => pg_error(SQLSTATE_INTERNAL_ERROR, other.to_string()),
            })?;
        }
        Err(diag) => return Err(diag),
      }
    }
  }

  async fn run_plan_once(&mut self, mut req: PlanRunReq<'_>) -> PgResult<()> {
    self.txn.stale_schema_hit = false;
    let in_txn = self.txn.state == TransactionStatus::InTransaction;
    if !self.txn.explicit
      && self.txn.shared.is_none()
      && self.default_isolation_level().is_read_committed()
    {
      let root_node = req.plan.node(req.plan.root());
      if matches!(
        root_node,
        Some(PlanNode::Project { .. } | PlanNode::Sort { .. } | PlanNode::Limit { .. })
      ) && let Some(fast) = req.point_fast.as_ref()
        && fast.lock.is_none()
      {
        check_plan_table_priv(
          &self.engine,
          &self.identity.auth,
          Some(req.catalog.as_ref()),
          &req.plan,
          self.backend_pid(),
        )?;
        let (name_li, col_ty_li, col_tymod_li) = resolve_output_cols(&req);
        let col_cnt = col_ty_li.len();
        resolve_col_fmt_li_into(&col_ty_li, req.result_fmt_li, &mut self.output.col_fmt_li);
        let need_tz = output::result_needs_time_zone(&col_ty_li, &self.output.col_fmt_li);
        let tz_spec = need_tz.then(|| self.effective_time_zone_spec());
        let tz_name = if fast.needs_effect || need_tz {
          self
            .guc
            .map
            .get("timezone")
            .map_or(TIME_ZONE, String::as_str)
        } else {
          ""
        };
        self.output.out_flat_buf.clear();
        self.output.out_flat_span_li.clear();
        let mut flat_out = FastFlatOut {
          buf: &mut self.output.out_flat_buf,
          span_li: &mut self.output.out_flat_span_li,
          col_ty_li: &col_ty_li,
          col_fmt_li: &self.output.col_fmt_li,
          time_zone: tz_spec.as_ref(),
        };
        let point_kind = Cell::new(None);
        let exec = execute_point_select_autocommit(
          AutocommitSelectCtx {
            engine: &self.engine,
            time_zone: tz_name,
            point_kind: Some(&point_kind),
          },
          fast,
          &req.plan,
          &mut req.param_li,
          (self.env.stmt_now_micro, req.budget),
          &mut flat_out,
        );
        match run_with_budget(req.budget, exec).await {
          Ok(Some(row_cnt)) => {
            if let Some(kind) = point_kind.get() {
              self.env.point_kind.set(Some(kind));
            }
            self.env.metric.record_request();
            self.output.col_name_li = Some(name_li);
            self.output.col_ty_li = Some(col_ty_li);
            self.output.col_tymod_li = Some(col_tymod_li);
            self.output.out_flat_row_cnt = row_cnt;
            self.output.out_flat_col_cnt = col_cnt;
            diag::check_deadline(req.budget)?;
            self.output.out_tag = command_tag("SELECT", row_cnt);
            if let Some(limit) = req.max_row {
              self.apply_portal_limit(limit);
            }
            return Ok(());
          }
          Ok(None) => {}
          Err(diag) => {
            if in_txn {
              self.txn.state = TransactionStatus::FailedTransaction;
            }
            return Err(diag);
          }
        }
      } else if matches!(root_node, Some(PlanNode::Update(_)))
        && let Some(fast) = req.point_update.clone()
      {
        return Box::pin(self.run_plan_point_update(req, fast, in_txn)).await;
      }
    }
    let fence_li = plan_schema_fence_li(&req.plan, req.catalog.as_ref());
    let fence_armed = self.should_arm_fence(in_txn, &fence_li);
    Box::pin(self.run_plan_slow(req, fence_li, fence_armed)).await
  }

  pub(super) fn should_arm_fence(&self, in_txn: bool, fence_li: &[SchemaFence]) -> bool {
    if self.txn.explicit || (in_txn && self.txn.shared.is_some()) {
      !fence_li.is_empty()
    } else {
      fence_li
        .iter()
        .any(|fence| !self.engine.is_schema_fence_fresh(fence, Instant::now()))
    }
  }

  /// Whether a bound plan invokes a function whose side effects outlive the
  /// host batch transaction.
  fn host_batch_plan_blocks(&self, plan: &PlanIr) -> bool {
    let reg = self.engine.plugin.reg.borrow();
    let ext_li = reg.installed_li();
    for (index, node) in plan.expr_node_li.iter().enumerate() {
      let ExprNode::FuncCall { id, arg_li } = node else {
        continue;
      };
      if *id != FuncId::ExtFunc {
        continue;
      }
      let Ok(expr_idx) = u32::try_from(index) else {
        continue;
      };
      let Some(name) = plan.func_name(ExprId(expr_idx)) else {
        continue;
      };
      // A database-qualified function has three name segments and cannot
      // resolve inside the batch transaction.
      if name
        .split_once('.')
        .and_then(|(_, rest)| rest.split_once('.'))
        .is_some()
      {
        return true;
      }
      let (schema_opt, bare) = match name.split_once('.') {
        Some((schema, func)) => (Some(schema), func),
        None => (None, name),
      };
      if let Some(schema) = schema_opt
        && !schema.eq_ignore_ascii_case(CRON_SCHEMA)
        && !schema.eq_ignore_ascii_case(ANYDB_SCHEMA)
        && !schema.eq_ignore_ascii_case(PG_CATALOG)
      {
        continue;
      }
      let target_schema = schema_opt.is_none_or(|schema| {
        schema.eq_ignore_ascii_case(CRON_SCHEMA) || schema.eq_ignore_ascii_case(ANYDB_SCHEMA)
      });
      if target_schema {
        let arg_cnt = usize::try_from(arg_li.end.saturating_sub(arg_li.start)).unwrap_or(0);
        if let Some(def) = reg.resolve_func(bare, arg_cnt)
          && def.volatility == PluginVolatility::Volatile
          && ext_li.iter().any(|ext| {
            let schema_match = schema_opt.map_or_else(
              || {
                ext.schema.eq_ignore_ascii_case(CRON_SCHEMA)
                  || ext.schema.eq_ignore_ascii_case(ANYDB_SCHEMA)
              },
              |schema| ext.schema.eq_ignore_ascii_case(schema),
            );
            schema_match
              && ext
                .func_name_li
                .iter()
                .any(|func| func.eq_ignore_ascii_case(bare))
          })
        {
          return true;
        }
      }
      let sys_name = match schema_opt {
        Some(schema) if schema.eq_ignore_ascii_case(PG_CATALOG) => bare,
        Some(_) => continue,
        None => bare,
      };
      let lower = sys_name.to_ascii_lowercase();
      if is_sys_func_name(&lower) && host_batch_sys_func_blocks(&lower) {
        return true;
      }
    }
    false
  }
}

/// Whether a dialect system function can commit, mutate session state, or
/// signal another backend outside the host batch transaction.
fn host_batch_sys_func_blocks(name: &str) -> bool {
  if let Some(row) = proc_by_name(name) {
    return row.volatile == 'v';
  }
  matches!(
    name,
    "nextval"
      | "setval"
      | "set_config"
      | "pg_advisory_lock"
      | "pg_try_advisory_lock"
      | "pg_advisory_unlock"
      | "pg_advisory_unlock_all"
      | "pg_advisory_xact_lock"
      | "pg_try_advisory_xact_lock"
      | "pg_advisory_lock_shared"
      | "pg_try_advisory_lock_shared"
      | "pg_advisory_unlock_shared"
      | "pg_advisory_xact_lock_shared"
      | "pg_try_advisory_xact_lock_shared"
      | "pg_cancel_backend"
      | "pg_terminate_backend"
  )
}

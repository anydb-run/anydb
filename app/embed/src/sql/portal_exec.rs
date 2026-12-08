//! Extended-query portal execution.

use super::{prelude::*, *};

impl EmbedSqlSession {
  /// Runs one portal after [`Self::begin_execution`] marked it active.
  pub(super) async fn execute_portal_inner<'s>(
    &'s mut self,
    portal: &str,
    max_row: u32,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<ExecOutput<'s>> {
    Box::pin(async move {
      // Publish the executing portal so a `COMMIT`/`ROLLBACK` issued through
      // it never closes its own result set.
      self.active_portal.replace(Some(portal.to_owned()));
      let budget = self.statement_budget(timeout);
      if self.txn_state == TransactionStatus::FailedTransaction
        && !self.portal_is_txn_control(portal)
      {
        return Err(failed_txn_diag());
      }
      // A cancel that arrived before the portal runs must win over both a
      // fresh execution and a suspended-portal fetch.
      if abort.is_aborted() {
        let _ = self.abort_statement().await;
        return Err(self.remote_cancel_diag());
      }
      self.sync_plugin_scope();
      let need_run = self
        .portal
        .get(portal)
        .ok_or_else(|| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "unknown portal"))?
        .cache
        .is_none();

      if need_run {
        let (
          stmt_name,
          trimmed_sql,
          can_fast_exec,
          cached_plan,
          param_oid_li,
          col_name_li,
          col_ty_li,
          col_tymod_li,
          param_fmt_li,
          param_val_li,
          result_fmt_li,
        ) = {
          let bound = self
            .portal
            .get(portal)
            .ok_or_else(|| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "unknown portal"))?;
          let prepared = self
            .prepared
            .get(&bound.stmt)
            .ok_or_else(|| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "unknown statement"))?;
          let epoch = self.catalog_epoch();
          let hit = prepared
            .cached_plan
            .as_ref()
            .filter(|cached| {
              cached.epoch == epoch
                && cached.role_id == self.auth.role_id
                && cached.bypass_rls == self.bypass_rls
            })
            .map(|cached| {
              (
                Rc::clone(&cached.plan),
                cached.point_fast.clone(),
                cached.point_update.clone(),
              )
            });
          (
            bound.stmt.clone(),
            Rc::clone(&prepared.trimmed_sql),
            prepared.can_fast_exec,
            hit,
            Rc::clone(&prepared.param_oid_li),
            Rc::clone(&prepared.col_name_li),
            Rc::clone(&prepared.col_ty_li),
            Rc::clone(&prepared.col_tymod_li),
            bound.param_format_li.clone(),
            bound.param_val_li.clone(),
            bound.result_format_li.clone(),
          )
        };
        if can_fast_exec {
          if self.txn_state == TransactionStatus::FailedTransaction {
            return Err(failed_txn_diag());
          }
          self.reset_output();
          let catalog = self.catalog_snapshot(budget).await?;
          let (plan, point_fast, point_update) = match cached_plan {
            Some((hit, fast, update)) => (hit, fast, update),
            None => {
              let entry = self.bind_cached(&catalog, &trimmed_sql)?;
              let bound_plan = Rc::clone(&entry.plan);
              let fast = entry.point_fast.clone();
              let update = entry.point_update.clone();
              let epoch = self.catalog_epoch();
              if let Some(prepared) = self.prepared.get_mut(&stmt_name) {
                prepared.cached_plan = Some(CachedPlan {
                  epoch,
                  role_id: self.auth.role_id,
                  bypass_rls: self.bypass_rls,
                  plan: Rc::clone(&bound_plan),
                  point_fast: fast.clone(),
                  point_update: update.clone(),
                });
              }
              (bound_plan, fast, update)
            }
          };
          let param_li = if !param_val_li.is_empty() {
            Self::decode_param_li(&catalog, &plan, &param_oid_li, &param_fmt_li, &param_val_li)?
          } else {
            Vec::new()
          };
          let outcome = self
            .run_plan_cancellable(PlanRunReq {
              sql: &trimmed_sql,
              plan,
              point_fast,
              point_update,
              col_name_li: Some(col_name_li),
              col_ty_li: Some(col_ty_li),
              col_tymod_li: Some(col_tymod_li),
              budget,
              abort,
              max_row: None,
              param_li,
              result_fmt_li: &result_fmt_li,
              catalog,
            })
            .await;
          // A cached plan bound before a remote DDL hits the commit-time schema
          // fence. On a real cluster an autocommit statement reloads the
          // catalog, rebinds and replays once; a mock cluster and an explicit
          // transaction keep the original diagnostic.
          let outcome = if outcome.is_err()
            && self.engine.real_client.is_some()
            && self.txn_state == TransactionStatus::Idle
            && self.stale_schema_hit
          {
            self.stale_schema_hit = false;
            self.cached_catalog = None;
            if let Some(prepared) = self.prepared.get_mut(&stmt_name) {
              prepared.cached_plan = None;
            }
            self
              .engine
              .reload_db(self.auth.tenant_id, self.auth.db_id, budget)
              .await
              .map_err(store_diag)?;
            let catalog = self.catalog_snapshot(budget).await?;
            let entry = self.bind_cached(&catalog, &trimmed_sql)?;
            let epoch = self.catalog_epoch();
            if let Some(prepared) = self.prepared.get_mut(&stmt_name) {
              prepared.cached_plan = Some(CachedPlan {
                epoch,
                role_id: self.auth.role_id,
                bypass_rls: self.bypass_rls,
                plan: Rc::clone(&entry.plan),
                point_fast: entry.point_fast.clone(),
                point_update: entry.point_update.clone(),
              });
              // The replayed plan may describe a different output after the
              // remote DDL, so later `Execute` calls must describe it too.
              prepared.col_name_li = Rc::clone(&entry.col_name_li);
              prepared.col_ty_li = Rc::clone(&entry.col_ty_li);
              prepared.col_tymod_li = Rc::clone(&entry.col_tymod_li);
            }
            let param_li = if !param_val_li.is_empty() {
              Self::decode_param_li(
                &catalog,
                &entry.plan,
                &param_oid_li,
                &param_fmt_li,
                &param_val_li,
              )?
            } else {
              Vec::new()
            };
            self.reset_output();
            self
              .run_plan_cancellable(PlanRunReq {
                sql: &trimmed_sql,
                plan: Rc::clone(&entry.plan),
                point_fast: entry.point_fast.clone(),
                point_update: entry.point_update.clone(),
                col_name_li: Some(Rc::clone(&entry.col_name_li)),
                col_ty_li: Some(Rc::clone(&entry.col_ty_li)),
                col_tymod_li: Some(Rc::clone(&entry.col_tymod_li)),
                budget,
                abort,
                max_row: None,
                param_li,
                result_fmt_li: &result_fmt_li,
                catalog,
              })
              .await
          } else {
            outcome
          };
          if outcome.is_err() && self.txn_state == TransactionStatus::InTransaction {
            let _ = self.abort_statement().await;
          }
          outcome?;
        } else {
          let catalog = self.catalog_snapshot(budget).await?;
          let param_li = if !param_val_li.is_empty() {
            match cached_plan {
              Some((hit, ..)) => {
                Self::decode_param_li(&catalog, &hit, &param_oid_li, &param_fmt_li, &param_val_li)?
              }
              None => match self.bind_cached(&catalog, &trimmed_sql) {
                Ok(entry) => Self::decode_param_li(
                  &catalog,
                  &entry.plan,
                  &param_oid_li,
                  &param_fmt_li,
                  &param_val_li,
                )?,
                // Data-modifying CTEs bind only after their `RETURNING`
                // columns are materialized, so the declared parameter types
                // drive the initial decode.
                Err(_) => {
                  Self::decode_param_li_oid(&catalog, &param_oid_li, &param_fmt_li, &param_val_li)?
                }
              },
            }
          } else {
            Vec::new()
          };
          let result = match self.cancel_token() {
            Some(token) => {
              match select(
                Box::pin(self.dispatch(DispatchReq {
                  sql: &trimmed_sql,
                  budget,
                  abort,
                  max_row: None,
                  param_li,
                  result_fmt_li: &result_fmt_li,
                })),
                token.aborted(),
              )
              .await
              {
                Either::Left(result) => result,
                Either::Right(()) => {
                  let _ = self.abort_statement().await;
                  return Err(self.remote_cancel_diag());
                }
              }
            }
            None => {
              Box::pin(self.dispatch(DispatchReq {
                sql: &trimmed_sql,
                budget,
                abort,
                max_row: None,
                param_li,
                result_fmt_li: &result_fmt_li,
              }))
              .await
            }
          };
          result?;
        }
        let built = PortalCache {
          col_name_li: take(&mut self.col_name_li),
          col_ty_li: take(&mut self.col_ty_li),
          col_tymod_li: take(&mut self.col_tymod_li),
          col_fmt_li: take(&mut self.col_fmt_li),
          row_li: take(&mut self.out_row_li),
          flat_buf: take(&mut self.out_flat_buf),
          flat_span_li: take(&mut self.out_flat_span_li),
          flat_row_cnt: take(&mut self.out_flat_row_cnt),
          flat_col_cnt: take(&mut self.out_flat_col_cnt),
          tag: take(&mut self.out_tag),
          copy_out: take(&mut self.out_copy),
          copy_in: take(&mut self.out_copy_in),
        };
        if let Some(bound) = self.portal.get_mut(portal) {
          bound.row_off = 0;
          bound.cache = Some(built);
        }
      }

      let (offset, total, end, suspended) = {
        let bound = self
          .portal
          .get(portal)
          .ok_or_else(|| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "unknown portal"))?;
        let Some(cache) = bound.cache.as_ref() else {
          return Err(internal("portal cache is missing"));
        };
        let total = cache.row_cnt();
        let offset = bound.row_off;
        let limit = if max_row == 0 {
          total
        } else {
          max_row as usize
        };
        let end = offset.saturating_add(limit).min(total);
        (offset, total, end, end < total)
      };
      if let Some(bound) = self.portal.get_mut(portal) {
        bound.row_off = end;
      }
      self.flush_usage();
      self.active_copy_out.clear();
      self.copy_out_off = 0;
      if let Some(cache) = self
        .portal
        .get_mut(portal)
        .and_then(|bound| bound.cache.as_mut())
        && let Some(copy) = cache.copy_out.as_mut()
      {
        self.active_copy_out = take(&mut copy.chunk_li);
      }
      let bound = self
        .portal
        .get(portal)
        .ok_or_else(|| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "unknown portal"))?;
      let Some(cache) = bound.cache.as_ref() else {
        return Err(internal("portal cache is missing"));
      };
      let output = cache.to_output(offset.min(total), end, suspended);
      self.active_portal.replace(None);
      Ok(output)
    })
    .await
  }

  /// Whether the portal runs a command that must still work in a failed block.
  ///
  /// `COMMIT`, `ROLLBACK` and `ROLLBACK TO SAVEPOINT` are the only statements
  /// PostgreSQL accepts after an error aborted the current transaction.
  fn portal_is_txn_control(&self, portal: &str) -> bool {
    let Some(sql) = self
      .portal
      .get(portal)
      .and_then(|bound| self.prepared.get(&bound.stmt))
      .map(|prepared| prepared.trimmed_sql.as_ref())
    else {
      return false;
    };
    let text = strip_comment(sql);
    is_txn_control(text.trim().trim_end_matches(';').trim())
  }
}

//! Extended-query portal execution.

use super::{portal_stream::StreamPull, prelude::*, *};

struct StreamOutMeta<'a> {
  name_li: Rc<Vec<String>>,
  ty_li: Rc<Vec<SqlType>>,
  tymod_li: Rc<Vec<i32>>,
  fmt_li: &'a [FormatCode],
  tag: String,
}

impl EmbedSqlSession {
  async fn abort_if_in_txn<T>(&mut self, res: PgResult<T>) -> PgResult<T> {
    if res.is_err() && self.txn_state == TransactionStatus::InTransaction {
      let _ = self.abort_statement().await;
    }
    res
  }

  /// Decodes a portal's flat-buffered parameters without cloning raw byte buffers.
  fn decode_bound_param_li(
    &self,
    portal: &str,
    catalog: &EmbedCatalog,
    plan: Option<&PlanIr>,
    param_oid_li: &[u32],
    param_fmt_li: &[FormatCode],
  ) -> PgResult<Vec<OwnedDatum>> {
    let bound = self
      .portal
      .get(portal)
      .ok_or_else(|| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "unknown portal"))?;
    if bound.param_span_li.is_empty() {
      return Ok(Vec::new());
    }
    match plan {
      Some(plan) => Self::decode_param_li(
        catalog,
        plan,
        param_oid_li,
        param_fmt_li,
        &bound.param_buf,
        &bound.param_span_li,
      ),
      None => Self::decode_param_li_oid(
        catalog,
        param_oid_li,
        param_fmt_li,
        &bound.param_buf,
        &bound.param_span_li,
      ),
    }
  }

  /// Stores one pulled streaming batch into `self`'s flat output buffers and `PortalCache`.
  fn build_stream_cache(
    &mut self,
    pull: &mut StreamPull,
    meta: StreamOutMeta<'_>,
  ) -> PgResult<PortalCache> {
    if !meta.ty_li.is_empty() {
      self.encode_flat_row_li(
        &mut pull.row_li,
        meta.name_li,
        meta.ty_li,
        meta.tymod_li,
        meta.fmt_li,
      )?;
    } else {
      self.out_row_li.clear();
      self.col_tymod_li.clear();
      self.col_fmt_li.clear();
    }
    Ok(PortalCache {
      col_name_li: take(&mut self.col_name_li),
      col_ty_li: take(&mut self.col_ty_li),
      col_tymod_li: take(&mut self.col_tymod_li),
      col_fmt_li: take(&mut self.col_fmt_li),
      row_li: take(&mut self.out_row_li),
      flat_buf: take(&mut self.out_flat_buf),
      flat_span_li: take(&mut self.out_flat_span_li),
      flat_row_cnt: take(&mut self.out_flat_row_cnt),
      flat_col_cnt: take(&mut self.out_flat_col_cnt),
      tag: meta.tag,
      copy_out: None,
      copy_in: None,
    })
  }

  /// Runs or resumes one portal after [`Self::begin_execution`] marked it active.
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

      let mut streamed_this_call = false;
      let mut stream_suspended = false;
      let existing_stream = self
        .portal
        .get_mut(portal)
        .ok_or_else(|| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "unknown portal"))?
        .stream
        .take();

      if let Some(mut stream) = existing_stream {
        let mut pull = match self
          .pull_portal_stream(&mut stream, max_row, budget, abort, true)
          .await
        {
          Ok(pull) => pull,
          Err(diag) => {
            let explicit = stream.explicit;
            drop(stream);
            if explicit {
              self.txn_state = TransactionStatus::FailedTransaction;
            } else {
              self.discard_idle_txn(budget).await;
            }
            return Err(diag);
          }
        };
        let col_name_li = Rc::clone(&stream.col_name_li);
        let col_ty_li = Rc::clone(&stream.col_ty_li);
        let col_tymod_li = Rc::clone(&stream.col_tymod_li);
        let result_fmt_li = self
          .portal
          .get(portal)
          .map_or_else(Vec::new, |bound| bound.result_format_li.clone());
        self.reset_output();
        stream_suspended = pull.suspended;
        let (tag, kept_stream) = if pull.suspended {
          (String::new(), Some(stream))
        } else {
          (self.finish_portal_stream(stream).await?, None)
        };
        let cache_res = self.build_stream_cache(
          &mut pull,
          StreamOutMeta {
            name_li: col_name_li,
            ty_li: col_ty_li,
            tymod_li: col_tymod_li,
            fmt_li: &result_fmt_li,
            tag,
          },
        );
        let built = self.abort_if_in_txn(cache_res).await?;
        if let Some(bound) = self.portal.get_mut(portal) {
          bound.row_off = 0;
          bound.stream = kept_stream;
          bound.cache = Some(built);
        }
        streamed_this_call = true;
      } else if self
        .portal
        .get(portal)
        .ok_or_else(|| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "unknown portal"))?
        .cache
        .is_none()
      {
        let catalog = {
          let snap = self.catalog_snapshot(budget).await;
          self.abort_if_in_txn(snap).await?
        };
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
            bound.result_format_li.clone(),
          )
        };

        if can_fast_exec {
          if self.txn_state == TransactionStatus::FailedTransaction {
            return Err(failed_txn_diag());
          }
          self.reset_output();
          let (plan, point_fast, point_update) = match cached_plan {
            Some((hit, fast, update)) => (hit, fast, update),
            None => {
              let entry = {
                let bound = self.bind_cached(&catalog, &trimmed_sql);
                self.abort_if_in_txn(bound).await?
              };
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
          let param_li = {
            let decoded = self.decode_bound_param_li(
              portal,
              &catalog,
              Some(&plan),
              &param_oid_li,
              &param_fmt_li,
            );
            self.abort_if_in_txn(decoded).await?
          };

          if self.is_streamable_select(&plan, point_fast.as_deref(), max_row) {
            let stream_res = async {
              let mut stream = self
                .open_portal_stream(PlanRunReq {
                  sql: &trimmed_sql,
                  plan: Rc::clone(&plan),
                  point_fast: point_fast.clone(),
                  point_update: point_update.clone(),
                  col_name_li: Some(Rc::clone(&col_name_li)),
                  col_ty_li: Some(Rc::clone(&col_ty_li)),
                  col_tymod_li: Some(Rc::clone(&col_tymod_li)),
                  budget,
                  abort,
                  max_row: (max_row > 0).then_some(max_row as usize),
                  param_li,
                  result_fmt_li: &result_fmt_li,
                  catalog,
                })
                .await?;
              match self
                .pull_portal_stream(&mut stream, max_row, budget, abort, false)
                .await
              {
                Ok(pull) => Ok((stream, pull)),
                Err(diag) => {
                  let explicit = stream.explicit;
                  drop(stream);
                  if explicit {
                    self.txn_state = TransactionStatus::FailedTransaction;
                  } else {
                    self.discard_idle_txn(budget).await;
                  }
                  Err(diag)
                }
              }
            }
            .await;

            let (stream, mut pull) = match stream_res {
              Ok(ok) => ok,
              Err(diag) => {
                if self.engine.real_client.is_some()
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
                    prepared.col_name_li = Rc::clone(&entry.col_name_li);
                    prepared.col_ty_li = Rc::clone(&entry.col_ty_li);
                    prepared.col_tymod_li = Rc::clone(&entry.col_tymod_li);
                  }
                  let param_li = self.decode_bound_param_li(
                    portal,
                    &catalog,
                    Some(&entry.plan),
                    &param_oid_li,
                    &param_fmt_li,
                  )?;
                  self.reset_output();
                  let mut retry_stream = self
                    .open_portal_stream(PlanRunReq {
                      sql: &trimmed_sql,
                      plan: Rc::clone(&entry.plan),
                      point_fast: entry.point_fast.clone(),
                      point_update: entry.point_update.clone(),
                      col_name_li: Some(Rc::clone(&entry.col_name_li)),
                      col_ty_li: Some(Rc::clone(&entry.col_ty_li)),
                      col_tymod_li: Some(Rc::clone(&entry.col_tymod_li)),
                      budget,
                      abort,
                      max_row: (max_row > 0).then_some(max_row as usize),
                      param_li,
                      result_fmt_li: &result_fmt_li,
                      catalog,
                    })
                    .await?;
                  let pull = match self
                    .pull_portal_stream(&mut retry_stream, max_row, budget, abort, false)
                    .await
                  {
                    Ok(pull) => pull,
                    Err(err) => {
                      drop(retry_stream);
                      self.discard_idle_txn(budget).await;
                      return Err(err);
                    }
                  };
                  (retry_stream, pull)
                } else {
                  return Err(diag);
                }
              }
            };

            let out_name_li = Rc::clone(&stream.col_name_li);
            let out_ty_li = Rc::clone(&stream.col_ty_li);
            let out_mod_li = Rc::clone(&stream.col_tymod_li);
            stream_suspended = pull.suspended;
            let (tag, kept_stream) = if pull.suspended {
              (String::new(), Some(stream))
            } else {
              (self.finish_portal_stream(stream).await?, None)
            };
            let cache_res = self.build_stream_cache(
              &mut pull,
              StreamOutMeta {
                name_li: out_name_li,
                ty_li: out_ty_li,
                tymod_li: out_mod_li,
                fmt_li: &result_fmt_li,
                tag,
              },
            );
            let built = self.abort_if_in_txn(cache_res).await?;
            if let Some(bound) = self.portal.get_mut(portal) {
              bound.row_off = 0;
              bound.stream = kept_stream;
              bound.cache = Some(built);
            }
            streamed_this_call = true;
          } else {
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
                prepared.col_name_li = Rc::clone(&entry.col_name_li);
                prepared.col_ty_li = Rc::clone(&entry.col_ty_li);
                prepared.col_tymod_li = Rc::clone(&entry.col_tymod_li);
              }
              let param_li = self.decode_bound_param_li(
                portal,
                &catalog,
                Some(&entry.plan),
                &param_oid_li,
                &param_fmt_li,
              )?;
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
        } else {
          let bound_entry = cached_plan
            .as_ref()
            .map(|(hit, ..)| Rc::clone(hit))
            .or_else(|| {
              self
                .bind_cached(&catalog, &trimmed_sql)
                .ok()
                .map(|entry| Rc::clone(&entry.plan))
            });
          let param_li = {
            let decoded = self.decode_bound_param_li(
              portal,
              &catalog,
              bound_entry.as_deref(),
              &param_oid_li,
              &param_fmt_li,
            );
            self.abort_if_in_txn(decoded).await?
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
        if streamed_this_call {
          (0, total, total, stream_suspended)
        } else {
          let offset = bound.row_off;
          let limit = if max_row == 0 {
            total
          } else {
            max_row as usize
          };
          let end = offset.saturating_add(limit).min(total);
          (offset, total, end, end < total)
        }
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

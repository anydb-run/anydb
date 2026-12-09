//! Incremental streaming portal lifecycle built atop `PhysExec::pull_portal`.

use core::cell::Cell;

use anydb_exec::Error;

use super::{exec_bridge::exec_diag, plan_run::delay_abortable, prelude::*, *};

/// Outcome of pulling one batch from a [`PortalStream`].
pub(super) struct StreamPull {
  pub(super) row_li: Vec<Vec<OwnedDatum>>,
  pub(super) suspended: bool,
}

impl EmbedSqlSession {
  /// Returns whether a planned fast-exec statement should stream through `pull_portal`.
  pub(super) fn is_streamable_select(
    &self,
    plan: &PlanIr,
    point_fast: Option<&PointSelectFastPlan>,
    max_row: u32,
  ) -> bool {
    if matches!(
      plan.node(plan.root()),
      Some(
        PlanNode::Ddl(_)
          | PlanNode::Explain(_)
          | PlanNode::Insert(_)
          | PlanNode::Update(_)
          | PlanNode::Delete(_)
          | PlanNode::Merge(_)
          | PlanNode::Copy(_)
      )
    ) {
      return false;
    }
    let explicit = self.txn_state == TransactionStatus::InTransaction;
    // Keep zero-txn single-row autocommit PK reads on their dedicated fast
    // path when no portal row limit forces incremental suspension.
    let zero_txn_fast = !explicit
      && self.txn.is_none()
      && max_row == 0
      && self.default_isolation_level().is_read_committed()
      && matches!(plan.node(plan.root()), Some(PlanNode::Project { .. }))
      && point_fast.is_some();
    !zero_txn_fast
  }

  /// Opens a streaming query portal without eagerly pulling any chunks.
  pub(super) async fn open_portal_stream(&mut self, req: PlanRunReq<'_>) -> PgResult<PortalStream> {
    let PlanRunReq {
      plan,
      col_name_li,
      col_ty_li,
      col_tymod_li,
      budget,
      abort,
      max_row,
      param_li,
      catalog,
      ..
    } = req;
    self.stale_schema_hit = false;
    let output_li = plan.output_li();
    let name_li = col_name_li.unwrap_or_else(|| {
      Rc::new(
        output_li
          .iter()
          .map(|out| {
            plan
              .name_li()
              .get(out.name_id as usize)
              .map_or_else(String::new, |name| name.as_str().to_owned())
          })
          .collect(),
      )
    });
    let ty_li =
      col_ty_li.unwrap_or_else(|| Rc::new(output_li.iter().map(|out| out.sql_type).collect()));
    let mod_li =
      col_tymod_li.unwrap_or_else(|| Rc::new(output_li.iter().map(|out| out.type_mod).collect()));
    let explicit = self.txn_state == TransactionStatus::InTransaction;
    let schema_fence = plan_schema_fence(&plan, catalog.as_ref());
    let fence_armed = if explicit {
      schema_fence.is_some()
    } else {
      schema_fence.is_some_and(|fence| !self.engine.is_schema_fence_fresh(&fence, Instant::now()))
    };
    check_plan_table_priv(&self.engine, &self.auth, Some(catalog.as_ref()), &plan)?;
    if self.txn.is_none() {
      self.txn = Some(Rc::new(Mutex::new(
        self
          .begin_txn_with(budget, self.default_isolation_level())
          .await?,
      )));
    }
    let Some(txn_rc) = self.txn.clone() else {
      return Err(internal("transaction was not started"));
    };
    let snap_res = {
      let mut guard = txn_rc.lock().await;
      guard.set_budget(budget);
      guard.set_lock_wait_ms(self.effective_timeout().lock_ms);
      if fence_armed && let Some(fence) = schema_fence {
        guard.set_schema_fence(fence);
      }
      let snap = if explicit {
        guard.begin_stmt_snapshot().await
      } else {
        guard.pin_autocommit_snapshot()
      };
      snap.map(|()| (guard.overlay().is_empty(), guard.start_ts()))
    };
    let (overlay_empty, txn_start_ts) = match snap_res {
      Ok(pair) => pair,
      Err(err) => {
        if explicit {
          self.txn_state = TransactionStatus::FailedTransaction;
        } else {
          self.discard_idle_txn(budget).await;
        }
        return Err(store_error_diag(err));
      }
    };
    let gin_pushdown_ok = !explicit && self.engine.tier2.gin_snapshot_ready(txn_start_ts);
    let started = Instant::now();
    let backend_pid = self.backend_pid();
    let pending_sql_cpu_us = self.usage.pending().sql_cpu_us;
    let eval_effect = Rc::new(RefCell::new(EvalEffect::default()));
    let guc_update_li = Rc::new(RefCell::new(Vec::new()));
    let stream_res = {
      let bridge = BridgeCtx {
        engine: &self.engine,
        auth: &self.auth,
        login_role_name: self.login_auth.role_name.as_str(),
        bypass_rls: self.bypass_rls,
        txn: txn_rc,
        overlay_empty,
        txn_start_ts,
        stmt_now_micro: self.stmt_now_micro,
        gin_pending: Rc::clone(&self.gin_pending),
        gin_pushdown_ok,
        catalog: Some(catalog.as_ref()),
        guc: &self.guc,
        guc_update_li: Rc::clone(&guc_update_li),
        budget,
        lock_timeout_ms: self.effective_timeout().lock_ms,
        abort,
        backend_pid,
        pending_sql_cpu_us,
        usage_snapshot: OnceCell::new(),
        effect: Rc::clone(&eval_effect),
        stale_schema: Cell::new(false),
        listening_channel_li: self.engine.tier2.listening_channel_li(
          self.tier2_id,
          self.auth.tenant_id,
          self.auth.db_id,
        ),
      };
      let res = prepare_query_stream_rc(
        &bridge,
        plan,
        param_li,
        StreamInit {
          explicit,
          max_row,
          schema_fence,
          fence_armed,
          col_name_li: name_li,
          col_ty_li: ty_li,
          col_tymod_li: mod_li,
          started,
        },
      )
      .await;
      (res, bridge.stale_schema.get())
    };
    match stream_res {
      (Ok(stream), _) => Ok(stream),
      (Err(diag), stale) => {
        if stale {
          self.stale_schema_hit = true;
        }
        if explicit {
          self.txn_state = TransactionStatus::FailedTransaction;
        } else {
          self.discard_idle_txn(budget).await;
        }
        Err(diag)
      }
    }
  }

  /// Pulls at most one extended-protocol batch from an active [`PortalStream`].
  pub(super) async fn pull_portal_stream(
    &mut self,
    stream: &mut PortalStream,
    max_row: u32,
    budget: TimeoutBudget,
    abort: &AbortToken,
    resume: bool,
  ) -> PgResult<StreamPull> {
    let limit = (max_row > 0).then_some(max_row as usize);
    stream.budget = budget;
    stream.abort = abort.clone();
    stream.exec_ctx.budget = budget;
    stream.exec_ctx.abort = Some(abort.clone());
    if resume {
      stream.exec_ctx.resume(limit);
    }
    let mut row_li = Vec::new();
    let cancel_tok = self.cancel_token();
    loop {
      let chunk_res = match &cancel_tok {
        Some(token) => {
          match select(
            pull_portal_fut(&mut stream.exec, &mut stream.exec_ctx),
            token.aborted(),
          )
          .await
          {
            Either::Left(res) => res,
            Either::Right(()) => {
              let _ = self.abort_statement().await;
              return Err(self.remote_cancel_diag());
            }
          }
        }
        None => pull_portal_fut(&mut stream.exec, &mut stream.exec_ctx).await,
      };
      match chunk_res {
        Ok(Some(chunk)) => row_li.extend(chunk.into_row_li()),
        Ok(None) => break,
        Err(err) => {
          if let Error::Store(ref store_err) = err
            && is_schema_fence_err(store_err)
          {
            self.stale_schema_hit = true;
          }
          return Err(exec_diag(err));
        }
      }
    }
    stream.row_cnt = stream.row_cnt.saturating_add(row_li.len());
    Ok(StreamPull {
      row_li,
      suspended: stream.exec_ctx.suspended,
    })
  }

  /// Finalizes transaction, host state, GUCs and notifications once a stream exhausts.
  pub(super) async fn finish_portal_stream(&mut self, stream: PortalStream) -> PgResult<String> {
    let PortalStream {
      exec,
      exec_ctx,
      pl_host_cell,
      guc_update_li,
      eval_effect,
      explicit,
      budget,
      abort,
      schema_fence,
      fence_armed,
      row_cnt,
      started,
      ..
    } = stream;
    drop(exec);
    drop(exec_ctx);
    let backend_pid = self.backend_pid();
    let pending_sql_cpu_us = self.usage.pending().sql_cpu_us;
    if let Some(txn_rc) = self.txn.clone() {
      let bridge = BridgeCtx {
        engine: &self.engine,
        auth: &self.auth,
        login_role_name: self.login_auth.role_name.as_str(),
        bypass_rls: self.bypass_rls,
        txn: Rc::clone(&txn_rc),
        overlay_empty: true,
        txn_start_ts: 0,
        stmt_now_micro: self.stmt_now_micro,
        gin_pending: Rc::clone(&self.gin_pending),
        gin_pushdown_ok: false,
        catalog: None,
        guc: &self.guc,
        guc_update_li: Rc::clone(&guc_update_li),
        budget,
        lock_timeout_ms: self.effective_timeout().lock_ms,
        abort: &abort,
        backend_pid,
        pending_sql_cpu_us,
        usage_snapshot: OnceCell::new(),
        effect: Rc::clone(&eval_effect),
        stale_schema: Cell::new(false),
        listening_channel_li: self.engine.tier2.listening_channel_li(
          self.tier2_id,
          self.auth.tenant_id,
          self.auth.db_id,
        ),
      };
      pinned(|| flush_exec_host(&bridge, pl_host_cell)).await?;
      if let Some(txn_rc_end) = self.txn.as_ref() {
        txn_rc_end.lock().await.end_stmt_snapshot();
      }
    }
    self
      .usage
      .record_sql_cpu(u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX));
    let (staged, sleep_sec) = {
      let effect = eval_effect.borrow();
      (self.stage_eval_notify(&effect), effect.sleep_sec)
    };
    staged?;
    delay_abortable(sleep_sec, &abort).await?;
    let mut guc_write_li = guc_update_li.borrow_mut().drain(..).collect::<Vec<_>>();
    if !explicit {
      guc_write_li.retain(|write| !write.is_local);
      if let Err(err) = self.apply_guc_write_li(guc_write_li, budget).await {
        self.discard_idle_txn(budget).await;
        return Err(err);
      }
      if let Some(txn_rc) = self.txn.take() {
        let dirty = !self.notify_buf.is_empty()
          || !self.gin_pending.borrow().is_empty()
          || !self.pending_routine_li.is_empty();
        let pristine = !dirty && txn_rc.lock().await.is_autocommit_read_pristine();
        if !pristine && let Err(err) = pinned(|| self.commit_txn(txn_rc, budget)).await {
          self.release_xact_advisory().await;
          self.gin_discard();
          self.clear_pending_routine();
          self.notify_buf.rollback();
          return Err(err);
        }
        if fence_armed
          && !pristine
          && let Some(fence) = schema_fence
        {
          self
            .engine
            .record_schema_fence_verified(&fence, Instant::now());
        }
      }
      if self.engine.advisory.held_cnt() > 0 {
        self.release_xact_advisory().await;
      }
      if !self.notify_buf.is_empty() {
        let committed = self.notify_buf.commit();
        self.engine.tier2.deliver_from(
          u32::try_from(self.backend_pid()).unwrap_or(0),
          self.auth.tenant_id,
          self.auth.db_id,
          &committed,
        );
      }
      self.txn_start = None;
      self.txn_state = TransactionStatus::Idle;
    } else {
      self.apply_guc_write_li(guc_write_li, budget).await?;
    }
    self.metric.record_request();
    Ok(command_tag("SELECT", row_cnt))
  }

  /// Drops an idle autocommit transaction after stream error or early portal close.
  pub(super) async fn discard_idle_txn(&mut self, budget: TimeoutBudget) {
    if let Some(txn_rc) = self.txn.take() {
      let _ = txn_rc.lock().await.rollback().await;
    }
    self.release_xact_advisory().await;
    self.gin_discard();
    self.clear_pending_routine();
    self.notify_buf.rollback();
    self.restore_local_guc();
    self.finish_plugin_txn(false, budget).await;
    self.txn_read_only = false;
    self.txn_start = None;
    self.txn_state = TransactionStatus::Idle;
  }
}

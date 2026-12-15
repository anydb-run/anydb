//! `SqlSessionSpi` implementation for the embedded session.

use anydb_kv::KvClient;

use super::{prelude::*, tier2::PlSelectDesc, *};

mod pl_select;

impl<B: KvClient> SqlSessionSpi for EmbedSqlSession<B> {
  fn txn_status(&self) -> TransactionStatus {
    self.txn.state
  }

  fn can_dehydrate(&self) -> bool {
    self.txn.state == TransactionStatus::Idle
      && self.output.copy_in_state.is_none()
      && self.output.copy_out_stream.is_none()
      && self.plan.portal.is_empty()
      && !self.engine.tier2.is_listening(self.env.tier2_id)
      && self.plan.cursor.is_empty()
      && !self.engine.cluster.advisory.session_holds(
        self.identity.auth.tenant_id.get(),
        self.identity.auth.db_id.get(),
        self.advisory_session(),
      )
  }

  fn is_terminated(&self) -> bool {
    let pid = u32::try_from(self.advisory_session()).unwrap_or(0);
    self.engine.session_terminated(pid)
  }

  async fn execute_simple<'s>(
    &'s mut self,
    sql: &str,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<Vec<ExecOutput<'s>>> {
    Box::pin(async move {
      self.env.stmt_now_micro = now_us();
      // A new statement supersedes any `COPY TO STDOUT` cursor the client left
      // unread, whose scan and autocommit transaction must end first.
      self.reap_copy_out(timeout).await;
      let metric = Rc::clone(&self.env.metric);
      let _active = metric.enter_active();
      let engine = Rc::clone(&self.engine);
      let session_pid = u32::try_from(self.advisory_session()).unwrap_or(0);
      if let Err(diag) = self
        .begin_execution(session_pid, sql, Self::needs_cluster_view(sql), timeout)
        .await
      {
        let _ = pinned(|| self.abort_statement()).await;
        Self::finish_execution(&engine, session_pid, timeout).await;
        return Err(diag);
      }
      if abort.is_aborted() {
        let _ = pinned(|| self.abort_statement()).await;
        Self::finish_execution(&engine, session_pid, timeout).await;
        return Err(pg_error(SQLSTATE_QUERY_CANCELED, "canceling statement"));
      }
      let result = Box::pin(self.execute_simple_inner(sql, timeout, abort)).await;
      Self::finish_execution(&engine, session_pid, timeout).await;
      result
    })
    .await
  }

  async fn begin_simple_batch(
    &mut self,
    timeout: TimeoutBudget,
    _abort: &AbortToken,
  ) -> PgResult<()> {
    self.txn.simple_batch_budget = timeout;
    self.txn.explicit = false;
    self.txn.state = TransactionStatus::InTransaction;
    Ok(())
  }

  async fn sync(&mut self, commit: bool) -> PgResult<()> {
    // A client-owned transaction outlives `Sync`: the command only closes the
    // current extended-query pipeline, so its state and portals stay alive.
    if self.txn.explicit {
      self.plan.active_portal.replace(None);
      return Ok(());
    }
    // An implicit pipeline owns the transaction opened by its first statement.
    // Portals of that pipeline end with it, and a failed pipeline rolls back.
    self.plan.portal.clear();
    self.plan.active_portal.replace(None);
    let commit = commit && self.txn.state != TransactionStatus::FailedTransaction;
    self.end_simple_batch(commit).await
  }

  async fn end_simple_batch(&mut self, commit: bool) -> PgResult<()> {
    if commit {
      if let Some(txn_rc) = self.txn.shared.as_ref().map(Rc::clone) {
        let dirty = !self.txn.notify_buf.is_empty()
          || !self.txn.gin_pending.borrow().is_empty()
          || !self.txn.hnsw_pending.borrow().is_empty()
          || !self.txn.pending_routine_li.is_empty();
        let pristine = !dirty && txn_rc.lock().await.is_autocommit_read_pristine();
        if !pristine && let Err(err) = self.commit_txn(txn_rc, self.txn.simple_batch_budget).await {
          // Detach only after the failed commit settled; a cancelled commit
          // keeps the handle so the session Drop can still roll it back.
          self.txn.shared = None;
          self.release_xact_advisory().await;
          self.gin_discard();
          self.clear_pending_routine();
          self.txn.notify_buf.rollback();
          self.restore_local_guc();
          if let Err(rollback_err) = self.rollback_plugin_txn(self.txn.simple_batch_budget).await {
            log::warn!("plugin transaction finalisation failed: {rollback_err:?}");
          }
          self.txn.read_only = false;
          self.txn.explicit = false;
          self.plan.cursor.clear();
          self.txn.start = None;
          self.txn.state = TransactionStatus::Idle;
          return Err(err);
        }
        self.txn.shared = None;
        if pristine {
          if let Err(rollback_err) = self.rollback_plugin_txn(self.txn.simple_batch_budget).await {
            log::warn!("plugin transaction finalisation failed: {rollback_err:?}");
          }
        } else {
          self.commit_plugin_txn();
        }
        if !self.txn.notify_buf.is_empty() {
          let committed = self.txn.notify_buf.commit();
          self.engine.tier2.deliver_from(
            u32::try_from(self.backend_pid()).unwrap_or(0),
            self.identity.auth.tenant_id,
            self.identity.auth.db_id,
            &committed,
          );
        }
      }
    } else {
      if let Some(txn_rc) = self.txn.shared.take() {
        let _ = txn_rc.lock().await.rollback().await;
      }
      self.gin_discard();
      self.clear_pending_routine();
      self.txn.notify_buf.rollback();
      if let Err(rollback_err) = self.rollback_plugin_txn(self.txn.simple_batch_budget).await {
        log::warn!("plugin transaction finalisation failed: {rollback_err:?}");
      }
    }
    self.release_xact_advisory().await;
    self.restore_local_guc();
    self.txn.read_only = false;
    self.txn.explicit = false;
    self.plan.cursor.clear();
    self.txn.start = None;
    self.txn.state = TransactionStatus::Idle;
    Ok(())
  }

  async fn parse(
    &mut self,
    name: &str,
    sql: &str,
    param_oid_li: &[Oid],
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<()> {
    let mut meter = self.cpu_meter().await?;
    let result = meter
      .track(self.parse_inner(name, sql, param_oid_li, timeout, abort))
      .await;
    self.finish_cpu(&meter, 0, result)
  }

  async fn bind(&mut self, req: BindReq<'_>) -> PgResult<()> {
    let mut meter = self.cpu_meter().await?;
    let result = meter.track(self.bind_inner(req)).await;
    self.finish_cpu(&meter, 0, result)
  }

  async fn describe_stmt<'s>(&'s self, stmt: &str) -> PgResult<StmtDescription<'s>> {
    let prepared = self
      .plan
      .prepared
      .get(stmt)
      .ok_or_else(|| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "unknown statement"))?;
    let col_li = prepared
      .col_name_li
      .iter()
      .zip(prepared.col_ty_li.iter())
      .zip(prepared.col_tymod_li.iter())
      .map(|((name, ty), type_mod)| {
        FieldDescription::new(name, *ty, FormatCode::Text).with_type_mod(*type_mod)
      })
      .collect();
    Ok(StmtDescription {
      param_oid_li: prepared
        .param_oid_li
        .iter()
        .copied()
        .map(Oid::new)
        .collect(),
      field_li: col_li,
    })
  }

  async fn describe_portal<'s>(&'s self, portal: &str) -> PgResult<Vec<FieldDescription<'s>>> {
    let bound = self
      .plan
      .portal
      .get(portal)
      .ok_or_else(|| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "unknown portal"))?;
    let prepared = self
      .plan
      .prepared
      .get(&bound.stmt)
      .ok_or_else(|| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "unknown statement"))?;
    Ok(
      prepared
        .col_name_li
        .iter()
        .zip(prepared.col_ty_li.iter())
        .zip(prepared.col_tymod_li.iter())
        .enumerate()
        .map(|(i, ((name, ty), type_mod))| {
          let fmt = bound
            .result_format_li
            .get(i)
            .copied()
            .unwrap_or(FormatCode::Text);
          FieldDescription::new(name, *ty, fmt).with_type_mod(*type_mod)
        })
        .collect(),
    )
  }

  async fn execute_portal<'s>(
    &'s mut self,
    portal: &str,
    max_row: u32,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<ExecOutput<'s>> {
    Box::pin(async move {
      self.env.stmt_now_micro = now_us();
      // An abandoned `COPY TO STDOUT` cursor must not outlive the statement
      // that started it; its scan and autocommit transaction end first.
      self.reap_copy_out(timeout).await;
      let metric = Rc::clone(&self.env.metric);
      let _active = metric.enter_active();
      let engine = Rc::clone(&self.engine);
      let session_pid = u32::try_from(self.advisory_session()).unwrap_or(0);
      let sql_text = self.portal_sql_text(portal);
      let needs_cluster_view = self.portal_needs_cluster_view(portal);
      if let Err(diag) = self
        .begin_execution(session_pid, sql_text.as_ref(), needs_cluster_view, timeout)
        .await
      {
        let _ = pinned(|| self.abort_statement()).await;
        Self::finish_execution(&engine, session_pid, timeout).await;
        return Err(diag);
      }
      if abort.is_aborted() {
        let _ = pinned(|| self.abort_statement()).await;
        Self::finish_execution(&engine, session_pid, timeout).await;
        return Err(self.remote_cancel_diag());
      }
      // Publish the executing portal so a `COMMIT`/`ROLLBACK` issued through it
      // never closes its own result set.
      let result = Box::pin(self.execute_portal_inner(portal, max_row, timeout, abort)).await;
      Self::finish_execution(&engine, session_pid, timeout).await;
      result
    })
    .await
  }

  async fn copy_in_data(
    &mut self,
    data: &[u8],
    _timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<()> {
    if abort.is_aborted() {
      self.output.copy_in_state = None;
      return Err(pg_error(SQLSTATE_QUERY_CANCELED, "canceling COPY stream"));
    }
    let Some(state) = self.output.copy_in_state.as_mut() else {
      return Err(pg_error(
        SQLSTATE_PROTOCOL_VIOLATION,
        "COPY data outside COPY FROM STDIN",
      ));
    };
    // An over-budget payload already dropped the decoder state, so drop the
    // stream wrapper too instead of leaving a half-consumed copy behind.
    let pushed = state.decoder.push(data);
    if let Err(diag) = pushed {
      self.output.copy_in_state = None;
      return Err(diag);
    }
    Ok(())
  }

  async fn next_copy_out(
    &mut self,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<CopyOutStep> {
    if abort.is_aborted() {
      self.discard_copy_out(timeout).await;
      return Err(pg_error(SQLSTATE_QUERY_CANCELED, "canceling COPY stream"));
    }
    let stepped = {
      let Some(stream) = self.output.copy_out_stream.as_mut() else {
        return Ok(CopyOutStep::Done(String::from("COPY 0")));
      };
      let now_micro = self.env.stmt_now_micro;
      match stream.next(timeout, abort, now_micro).await {
        Ok(Some(chunk)) => Ok(CopyOutStep::Chunk(chunk)),
        Ok(None) => Ok(CopyOutStep::Done(command_tag("COPY", stream.row_cnt()))),
        Err(diag) => Err(diag),
      }
    };
    match stepped {
      Ok(step) => {
        if matches!(step, CopyOutStep::Done(_)) {
          self.finish_copy_out(timeout).await?;
        }
        Ok(step)
      }
      Err(diag) => {
        self.discard_copy_out(timeout).await;
        Err(diag)
      }
    }
  }

  async fn wait_notification(&mut self, abort: &AbortToken) {
    let wake = Rc::clone(&self.env.notify_wake);
    let _ = select(wake.notified(), abort.aborted()).await;
  }

  async fn copy_in_finish(&mut self, timeout: TimeoutBudget, abort: &AbortToken) -> PgResult<u64> {
    Box::pin(async move {
      let Some(mut state) = self.output.copy_in_state.take() else {
        return Err(pg_error(
          SQLSTATE_PROTOCOL_VIOLATION,
          "COPY FROM STDIN is not active",
        ));
      };
      let outcome = async {
        let row_li = state.decoder.finish()?;
        self
          .copy_in_execute(&state.payload, row_li, timeout, abort)
          .await
      }
      .await;
      // A failed `COPY` inside an explicit transaction must leave it in the
      // failed state instead of silently accepting the next statement.
      if outcome.is_err() && self.txn.state == TransactionStatus::InTransaction {
        self.mark_failed().await?;
      }
      outcome
    })
    .await
  }

  async fn copy_in_abort(&mut self) -> PgResult<()> {
    self.output.copy_in_state = None;
    if self.txn.state == TransactionStatus::InTransaction {
      self.mark_failed().await?;
    } else {
      self.exec_rollback().await?;
    }
    Ok(())
  }

  fn take_notification_li(&mut self) -> Vec<NotificationItem> {
    self
      .engine
      .tier2
      .take_pending(self.env.tier2_id)
      .into_iter()
      .map(|(pid, channel, payload)| NotificationItem {
        process_id: i32::try_from(pid).unwrap_or(i32::MAX),
        channel,
        payload,
      })
      .collect()
  }

  fn has_listen(&self) -> bool {
    self.engine.tier2.is_listening(self.env.tier2_id)
  }

  fn set_backend_pid(&mut self, pid: u32) {
    let old_pid = u32::try_from(self.advisory_session()).unwrap_or(0);
    self.env.backend_pid = pid;
    let new_pid = u32::try_from(self.advisory_session()).unwrap_or(0);
    let Some(cancel) = self.env.cancel.as_mut() else {
      return;
    };
    let activity = SessionActivity {
      tenant_id: self.identity.auth.tenant_id,
      db_id: self.identity.auth.db_id,
      datid: u32::try_from(self.identity.auth.db_id.get()).unwrap_or(u32::MAX),
      datname: self.identity.auth.db_name.to_string(),
      usename: self.identity.auth.role_name.to_string(),
      usesysid: u32::try_from(self.identity.auth.role_id.get()).unwrap_or(u32::MAX),
      application_name: String::new(),
      backend_start: now_us() / 1_000_000,
      query: String::new(),
      state: String::from("idle"),
    };
    cancel.rebind(&self.engine, old_pid, new_pid, activity);
  }

  async fn close_stmt(&mut self, stmt: &str) -> PgResult<()> {
    self.plan.prepared.remove(stmt);
    let mut drop_budget = None;
    let portal_key_li: Vec<String> = self
      .plan
      .portal
      .iter()
      .filter(|(_, portal)| portal.stmt == stmt)
      .map(|(name, _)| name.clone())
      .collect();
    for key in portal_key_li {
      if let Some(mut removed) = self.plan.portal.remove(&key)
        && let Some(stream) = removed.stream.take()
      {
        if !stream.explicit {
          drop_budget = Some(stream.budget);
        }
        drop(stream);
      }
    }
    if let Some(budget) = drop_budget
      && !self.txn.explicit
      && self.txn.state == TransactionStatus::Idle
    {
      self.discard_idle_txn(budget).await;
    }
    Ok(())
  }

  async fn close_portal(&mut self, portal: &str) -> PgResult<()> {
    if let Some(mut removed) = self.plan.portal.remove(portal)
      && let Some(stream) = removed.stream.take()
    {
      let explicit = stream.explicit;
      let budget = stream.budget;
      drop(stream);
      if !explicit && !self.txn.explicit && self.txn.state == TransactionStatus::Idle {
        self.discard_idle_txn(budget).await;
      }
    }
    Ok(())
  }

  async fn set_guc(&mut self, key: &str, val: &str) -> PgResult<()> {
    self.apply_guc(key, val, false)
  }

  fn get_guc(&self, key: &str) -> Option<Cow<'_, str>> {
    let key = key.to_ascii_lowercase();
    if let Some(val) = self.guc.map.get(&key) {
      return Some(Cow::Borrowed(val.as_str()));
    }
    if let Some(val) = self.engine.plugin.reg.borrow().get_guc(&key) {
      return Some(Cow::Owned(val.to_owned()));
    }
    Some(Cow::Owned(self.default_guc(&key)))
  }

  fn timeout_cfg(&self) -> TimeoutCfg {
    self.env.session_timeout
  }

  async fn abort_and_rollback(&mut self) -> PgResult<()> {
    self.plan.portal.clear();
    self.plan.active_portal.replace(None);
    self.reset_output();
    if let Some(txn_rc) = self.txn.shared.take() {
      let _ = txn_rc.lock().await.rollback().await;
    }
    self
      .engine
      .release_active_txn(u32::try_from(self.advisory_session()).unwrap_or(0));
    self.release_xact_advisory().await;
    // Rolled-back writes must never reach a later statement's GIN commit.
    self.gin_discard();
    self.clear_pending_routine();
    self.txn.notify_buf.rollback();
    self.restore_local_guc();
    if let Err(rollback_err) = self.rollback_plugin_txn(TimeoutBudget::empty()).await {
      log::warn!("plugin transaction finalisation failed: {rollback_err:?}");
    }
    self.txn.read_only = false;
    self.txn.explicit = false;
    self.plan.cursor.clear();
    self.txn.start = None;
    self.txn.state = TransactionStatus::Idle;
    Ok(())
  }

  async fn mark_failed(&mut self) -> PgResult<()> {
    self.plan.portal.clear();
    self.reset_output();
    self.abort_statement().await
  }

  fn guc_delta(&self) -> GucDelta {
    GucDelta {
      setting_li: self
        .guc
        .map
        .iter()
        .filter(|(key, val)| self.guc.baseline.get(*key) != Some(*val))
        .map(|(key, val)| GucSetting {
          key: LocalHipStr::from(key.clone()),
          val: LocalHipStr::from(val.clone()),
        })
        .collect(),
    }
  }

  async fn restore_guc_delta(&mut self, delta: &GucDelta) -> PgResult<()> {
    self.apply_restored_guc_delta(delta).await?;
    self.plan.epoch = self.plan.epoch.saturating_add(1);
    Ok(())
  }
}

impl<B: KvClient> EmbedSqlSession<B> {
  async fn parse_inner(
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
        "54000",
        "too many prepared statements in this session",
      ));
    }
    self.sync_plugin_scope();
    let raw_oid_li: Vec<u32> = param_oid_li.iter().map(|oid| oid.get()).collect();
    let param_oid_li = raw_oid_li.as_slice();
    let stripped = strip_comment(sql);
    let text = stripped.trim().trim_end_matches(';').trim();
    // Decide once, at prepare time, whether execution must refresh the cluster
    // view; every later `Execute` reuses the flag instead of rescanning the SQL.
    let needs_cluster_view = Self::needs_cluster_view(text);
    self
      .engine
      .ensure_db_loaded(
        self.identity.auth.tenant_id,
        self.identity.auth.db_id,
        timeout,
      )
      .await
      .map_err(store_diag)?;
    let epoch = self.catalog_epoch();
    cpu::checkpoint().map_err(diag::cpu_diag)?;
    if let Some(entry) = self.lookup_plan_cache(epoch, text) {
      let merged_param_oid_li = merge_param_oid_li(param_oid_li, &entry.inferred_param_li);
      let cached_plan = Some(CachedPlan {
        epoch,
        role_id: self.identity.auth.role_id,
        bypass_rls: self.identity.bypass_rls,
        time_zone: self.effective_time_zone(),
        plan: Rc::clone(&entry.plan),
        point_fast: entry.point_fast.clone(),
        point_update: entry.point_update.clone(),
      });
      if let Some(slot) = self.plan.prepared.get_mut(name) {
        slot.trimmed_sql = Rc::clone(&entry.trimmed_sql);
        slot.can_fast_exec = entry.can_fast_exec;
        slot.needs_cluster_view = needs_cluster_view;
        slot.param_oid_li = merged_param_oid_li;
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
            needs_cluster_view,
            param_oid_li: merged_param_oid_li,
            col_name_li: Rc::clone(&entry.col_name_li),
            col_ty_li: Rc::clone(&entry.col_ty_li),
            col_tymod_li: Rc::clone(&entry.col_tymod_li),
            cached_plan,
          },
        );
      }
      return Ok(());
    }

    let is_query_or_dml = if text.is_empty() {
      false
    } else {
      let parsed = parse(text).map_err(|err| pg_error(SQLSTATE_SYNTAX_ERROR, err.to_string()))?;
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
    };
    let mut catalog = self.catalog_snapshot(timeout).await?;
    if let Some(desc) = self.pl_select_describe(text) {
      self.store_pl_select_prepared(name, text, needs_cluster_view, param_oid_li, desc);
      return Ok(());
    }
    let mut epoch = self.catalog_epoch();
    let mut bind_res = self.bind_cached(&catalog, text);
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
      epoch = self.catalog_epoch();
      bind_res = self.bind_cached(&catalog, text);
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
        let cached = Some(CachedPlan {
          epoch,
          role_id: self.identity.auth.role_id,
          bypass_rls: self.identity.bypass_rls,
          time_zone: self.effective_time_zone(),
          plan: Rc::clone(&entry.plan),
          point_fast: entry.point_fast.clone(),
          point_update: entry.point_update.clone(),
        });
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
    cpu::checkpoint().map_err(diag::cpu_diag)?;
    let merged_param_oid_li = merge_param_oid_li(param_oid_li, &inferred_param_li);
    if let Some(slot) = self.plan.prepared.get_mut(name) {
      slot.trimmed_sql = trimmed_sql;
      slot.can_fast_exec = can_fast_exec;
      slot.needs_cluster_view = needs_cluster_view;
      slot.param_oid_li = merged_param_oid_li;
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
          needs_cluster_view,
          param_oid_li: merged_param_oid_li,
          col_name_li,
          col_ty_li,
          col_tymod_li,
          cached_plan,
        },
      );
    }
    Ok(())
  }

  async fn bind_inner(&mut self, req: BindReq<'_>) -> PgResult<()> {
    let BindReq {
      portal,
      stmt,
      param_format_li,
      param_val_li,
      result_format_li,
    } = req;
    self.sync_plugin_scope();
    if !self.plan.prepared.contains_key(stmt) {
      return Err(pg_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "unknown statement",
      ));
    }
    if !self.plan.portal.contains_key(portal) && self.plan.portal.len() >= PORTAL_CAP {
      return Err(pg_error("54000", "too many open portals in this session"));
    }
    let col_cnt = self
      .plan
      .prepared
      .get(stmt)
      .map_or(0, |p| p.col_ty_li.len());
    // Rebinding the unnamed portal is the extended-protocol hot path, so the
    // existing entry keeps its string and vector capacity.
    if !self.plan.portal.contains_key(portal) {
      self
        .plan
        .portal
        .insert(portal.to_owned(), Portal::default());
    }
    let bound = self
      .plan
      .portal
      .get_mut(portal)
      .ok_or_else(|| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "unknown portal"))?;
    bound.stmt.clear();
    bound.stmt.push_str(stmt);
    expand_format_code_li_into(
      param_format_li,
      param_val_li.len(),
      &mut bound.param_format_li,
    )?;
    expand_format_code_li_into(result_format_li, col_cnt, &mut bound.result_format_li)?;
    bound.param_buf.clear();
    let total_byte: usize = param_val_li
      .iter()
      .map(|val| val.map_or(0, <[u8]>::len))
      .sum();
    bound.param_buf.reserve(total_byte);
    bound.param_span_li.clear();
    bound.param_span_li.reserve(param_val_li.len());
    for value in param_val_li {
      match value {
        Some(raw) => {
          let start = u32::try_from(bound.param_buf.len()).map_err(|_| {
            pg_error(
              SQLSTATE_INVALID_PARAMETER_VALUE,
              "bind parameters exceed 4 GiB",
            )
          })?;
          bound.param_buf.extend_from_slice(raw);
          let end = u32::try_from(bound.param_buf.len()).map_err(|_| {
            pg_error(
              SQLSTATE_INVALID_PARAMETER_VALUE,
              "bind parameters exceed 4 GiB",
            )
          })?;
          bound.param_span_li.push(Some((start, end)));
        }
        None => bound.param_span_li.push(None),
      }
    }
    if let Err(err) = cpu::checkpoint() {
      self.close_portal(portal).await?;
      return Err(diag::cpu_diag(err));
    }
    bound.row_off = 0;
    bound.cpu = None;
    let prev_stream = bound.stream.take();
    bound.cache = None;
    if let Some(stream) = prev_stream {
      let explicit = stream.explicit;
      let budget = stream.budget;
      drop(stream);
      if !explicit && !self.txn.explicit && self.txn.state == TransactionStatus::Idle {
        self.discard_idle_txn(budget).await;
      }
    }
    Ok(())
  }
}

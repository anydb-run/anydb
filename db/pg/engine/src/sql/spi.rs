//! `SqlSessionSpi` implementation for the embedded session.

use anydb_base::DatabaseId;
use anydb_pg_proto::{SimpleStreamChunk, SimpleStreamStart, point_stat::PointKind};
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::TenantPlaneSpi;
use anydb_sql_dialect::PG_FOREIGN_KEY_CHECKS;
use hio_sync::AbortSource;

use super::{prelude::*, tier2::PlSelectDesc, *};
#[cfg(feature = "cron")]
use crate::engine::cron::keyed_cron_future;
use crate::{
  engine::{OrgId, mail::keyed_mail_future, temp_schema_name},
  sql::txn::control::CommitError,
};

mod pl_select;
mod prepare;
mod simple_stream;

macro_rules! run_keyed {
  ($sess:expr, $fut:expr) => {{
    let mail_key = $sess.mail_key();
    #[cfg(feature = "cron")]
    let cron_key = $sess.cron_key();
    let fut = $fut;
    #[cfg(feature = "cron")]
    {
      keyed_mail_future(mail_key, keyed_cron_future(cron_key, fut)).await
    }
    #[cfg(not(feature = "cron"))]
    {
      keyed_mail_future(mail_key, fut).await
    }
  }};
}

// Session keys and future wrappers for asynchronous mail/cron replay.
impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> EmbedSqlSession<B, P> {
  async fn abort_simple_batch(&mut self) -> PgResult<()> {
    let reset = self
      .reset_txn_after_abort(self.txn.simple_batch_budget, true)
      .await;
    let release = self
      .release_table_locks_durable(TimeoutBudget::empty())
      .await;
    reset.and(release)
  }

  async fn abort_simple_batch_err(&mut self, err: Box<PgDiag>) -> PgResult<()> {
    if let Err(cleanup) = self.abort_simple_batch().await {
      log::warn!("simple batch cleanup failed: {cleanup:?}");
    }
    Err(err)
  }

  async fn post_commit_err(&mut self, err: Box<PgDiag>) -> PgResult<()> {
    self.finish_committed_session(true).await;
    if let Err(lock_err) = self
      .release_table_locks_durable(TimeoutBudget::empty())
      .await
    {
      log::warn!("simple batch table lock release failed: {lock_err:?}");
    }
    Err(err)
  }

  #[inline]
  fn can_skip_clean_sync(&self) -> bool {
    self.txn.shared.is_none()
      && self.txn.after_trigger.borrow().is_clean()
      && self.txn.notify_buf.is_empty()
      && self.txn.index_overlay.borrow().is_empty()
      && self.txn.pending_routine_li.is_empty()
      && self.txn.plugin_txn.is_none()
      && self.engine.cluster.advisory.held_cnt() == 0
      && self.guc.undo_li.is_empty()
      && self.plan.cursor.borrow().is_empty()
      && !self.has_table_lock_work()
  }

  #[inline]
  fn recycle_named_portals(&mut self) {
    if self.plan.portal.len() <= usize::from(self.plan.portal.contains_key("")) {
      return;
    }
    let unnamed = self.plan.portal.remove("");
    let mut drained = take(&mut self.plan.portal);
    for (_, mut portal) in drained.drain() {
      if let Some(cache) = portal.clear_keep_cap() {
        self.recycle_output_cache(cache);
      }
    }
    self.plan.portal = drained;
    if let Some(portal) = unnamed {
      self.plan.portal.insert(String::new(), portal);
    }
  }

  pub(super) async fn execute_simple_mode_inner<'s>(
    &'s mut self,
    sql: &str,
    timeout: TimeoutBudget,
    abort: &AbortToken,
    flat: bool,
  ) -> PgResult<Vec<ExecOutput<'s>>> {
    Box::pin(async move {
      self.env.stmt_now_micro = now_us();
      let metric = Rc::clone(&self.env.metric);
      let _active = metric.enter_active();
      let engine = Rc::clone(&self.engine);
      let session_pid = u32::try_from(self.advisory_session()).unwrap_or(0);
      // A new statement supersedes any `COPY TO STDOUT` cursor the client
      // left unread, whose scan and autocommit transaction must end first.
      self.reap_copy_out(timeout).await;
      let prep = self
        .begin_execution(session_pid, sql, Self::needs_cluster_view(sql), timeout)
        .await;
      if let Err(diag) = prep {
        let _ = pinned(|| self.abort_statement()).await;
        Self::finish_execution(&engine, session_pid, timeout).await;
        return Err(diag);
      }
      if abort.is_aborted() {
        let _ = pinned(|| self.abort_statement()).await;
        Self::finish_execution(&engine, session_pid, timeout).await;
        return Err(pg_error(SQLSTATE_QUERY_CANCELED, "canceling statement"));
      }
      let result = Box::pin(self.execute_simple_inner(sql, timeout, abort, flat)).await;
      Self::finish_execution(&engine, session_pid, timeout).await;
      result
    })
    .await
  }
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> SqlSessionSpi
  for EmbedSqlSession<B, P>
{
  fn txn_status(&self) -> TransactionStatus {
    self.txn.state
  }

  fn can_dehydrate(&self) -> bool {
    self.txn.state == TransactionStatus::Idle
      && self.output.copy_in_state.is_none()
      && self.output.copy_out_stream.is_none()
      && !self.plan.portal.values().any(|p| p.active)
      && !self.engine.tier2.is_listening(self.env.tier2_id)
      && self.plan.cursor.borrow().is_empty()
      && !self.plan.has_temp_table
      && !self
        .plan
        .prepared
        .values()
        .any(|prepared| prepared.from_sql)
      && !self.sequence.borrow().has_session_value()
      && self.txn.index_overlay.borrow().is_empty()
      && !self.engine.cluster.advisory.session_holds(
        self.identity.auth.tenant_id.get(),
        self.identity.auth.db_id.get(),
        self.advisory_session(),
      )
  }

  fn login_role_oid(&self) -> u32 {
    let pid = u32::try_from(self.backend_pid()).unwrap_or(0);
    self
      .engine
      .cluster
      .activity_map
      .borrow()
      .get(&pid)
      .map_or(0, |activity| activity.usesysid)
  }

  fn admitted_at(&self) -> Tso {
    self.env.admitted
  }

  fn restore_admission(&mut self, admitted: Tso) {
    self.env.admitted = admitted;
    // A resumed connection keeps its original revocation fence under either PID.
    let pid = u32::try_from(self.backend_pid()).unwrap_or(0);
    if let Some(activity) = self.engine.cluster.activity_map.borrow_mut().get_mut(&pid) {
      activity.admitted = admitted;
    }
  }

  fn is_terminated(&self) -> bool {
    let pid = u32::try_from(self.advisory_session()).unwrap_or(0);
    self.engine.session_terminated(pid)
  }

  fn last_point_kind(&self) -> Option<PointKind> {
    self.env.point_kind.get()
  }

  fn clear_point_kind(&self) {
    self.env.point_kind.set(None);
  }

  async fn execute_simple<'s>(
    &'s mut self,
    sql: &str,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<Vec<ExecOutput<'s>>> {
    run_keyed!(
      self,
      self.execute_simple_buffered_inner(sql, timeout, abort)
    )
  }

  async fn execute_simple_stream<'s>(
    &'s mut self,
    sql: &str,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<SimpleStreamStart<'s>> {
    run_keyed!(
      self,
      self.execute_simple_stream_inner(sql, timeout, abort, false)
    )
  }

  async fn execute_simple_stream_flat<'s>(
    &'s mut self,
    sql: &str,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<SimpleStreamStart<'s>> {
    run_keyed!(
      self,
      self.execute_simple_stream_inner(sql, timeout, abort, true)
    )
  }

  async fn next_simple_chunk<'s>(
    &'s mut self,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<SimpleStreamChunk<'s>> {
    run_keyed!(self, self.next_simple_chunk_inner(timeout, abort))
  }

  async fn abort_simple_stream(&mut self) {
    if let Err(err) = self.reap_simple_stream().await {
      log::warn!("abort simple stream cleanup failed: {err:?}");
    }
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
    // Keep the unnamed portal slot so its flat/param buffers are reused across
    // statements, while clearing its active binding and recycling its cache.
    self.recycle_named_portals();
    let recycled = self
      .plan
      .portal
      .get_mut("")
      .and_then(Portal::clear_keep_cap);
    if let Some(cache) = recycled {
      self.recycle_output_cache(cache);
    }
    self.plan.active_portal.replace(None);
    let commit = commit && self.txn.state != TransactionStatus::FailedTransaction;
    self.end_simple_batch(commit).await
  }

  async fn end_simple_batch(&mut self, commit: bool) -> PgResult<()> {
    if (commit || self.txn.state == TransactionStatus::Idle)
      && self.txn.state != TransactionStatus::FailedTransaction
      && self.can_skip_clean_sync()
    {
      self.txn.read_only = false;
      self.txn.explicit = false;
      self.txn.start = None;
      self.txn.state = TransactionStatus::Idle;
      return Ok(());
    }
    if commit {
      if self.txn.shared.is_some() && self.txn.after_trigger.borrow().has_pending_deferred() {
        let abort_source = AbortSource::new();
        let abort = abort_source.token();
        if let Err(err) =
          pinned(|| self.flush_deferred_triggers(self.txn.simple_batch_budget, &abort)).await
        {
          return pinned(|| self.abort_simple_batch_err(err)).await;
        }
      }
      if !self.txn.after_trigger.borrow().is_clean() {
        pinned(|| AfterTriggerState::clear_all(&self.txn.after_trigger)).await;
      }
      if let Some(txn_owner) = self.txn.shared.as_ref() {
        let dirty = !self.txn.index_overlay.borrow().is_empty()
          || !self.txn.notify_buf.is_empty()
          || !self.txn.gin_pending.borrow().is_empty()
          || !self.txn.hnsw_pending.borrow().is_empty()
          || !self.txn.pending_routine_li.is_empty();
        let lease_pristine = txn_owner
          .lease()
          .map(|guard| guard.is_autocommit_read_pristine());
        let pristine = !dirty
          && match lease_pristine {
            Ok(pristine) => pristine,
            Err(err) => {
              return pinned(|| self.abort_simple_batch_err(store_error_diag(err))).await;
            }
          };
        if !pristine {
          if let Err(err) =
            pinned(|| self.guard_statement_table_locks(self.txn.simple_batch_budget)).await
          {
            return pinned(|| self.abort_simple_batch_err(err)).await;
          }
          if let Some(txn_owner) = self.txn.shared.take() {
            match pinned(|| self.commit_txn(txn_owner, self.txn.simple_batch_budget)).await {
              Ok(_) => {}
              Err(CommitError::PreCommit(err)) => {
                return pinned(|| self.abort_simple_batch_err(err)).await;
              }
              Err(CommitError::PostCommit { outcome: _, err }) => {
                return pinned(|| self.post_commit_err(err)).await;
              }
            }
          }
        } else {
          self.txn.shared = None;
        }
        if pristine {
          if let Err(rollback_err) =
            pinned(|| self.rollback_plugin_txn(self.txn.simple_batch_budget)).await
          {
            log::warn!("plugin transaction finalisation failed: {rollback_err:?}");
          }
        } else {
          self.commit_plugin_txn();
        }
        if !self.txn.notify_buf.is_empty() {
          let committed = self.txn.notify_buf.commit();
          self.engine.tier2.deliver_from(
            u32::try_from(self.backend_pid()).unwrap_or(0),
            OrgId::new(self.identity.auth.tenant_id.get()),
            DatabaseId::new(self.identity.auth.db_id.get()),
            &committed,
          );
        }
      }
    } else {
      return pinned(|| self.abort_simple_batch()).await;
    }
    if self.engine.cluster.advisory.held_cnt() > 0 {
      pinned(|| self.release_xact_advisory()).await;
    }
    self.restore_local_guc();
    self.txn.read_only = false;
    self.txn.explicit = false;
    self.plan.cursor.borrow_mut().clear();
    self.txn.start = None;
    self.txn.state = TransactionStatus::Idle;
    pinned(|| self.release_table_locks_durable(self.txn.simple_batch_budget)).await?;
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
    hio_exec::cold_pin(|| self.parse_inner(name, sql, param_oid_li, timeout, abort)).await
  }

  async fn bind(&mut self, req: BindReq<'_>) -> PgResult<()> {
    self.bind_inner(req).await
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
      .filter(|p| p.active)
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
    run_keyed!(
      self,
      self.execute_portal(portal, max_row, timeout, abort, false)
    )
  }

  async fn execute_portal_flat<'s>(
    &'s mut self,
    portal: &str,
    max_row: u32,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<ExecOutput<'s>> {
    run_keyed!(
      self,
      self.execute_portal(portal, max_row, timeout, abort, true)
    )
  }

  async fn wait_notification(&mut self, abort: &AbortToken) {
    let wake = Rc::clone(&self.env.notify_wake);
    let _ = select(wake.notified(), abort.aborted()).await;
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

  fn take_notification_overflow(&mut self) -> bool {
    self.engine.tier2.take_pending_overflow(self.env.tier2_id)
  }

  fn has_listen(&self) -> bool {
    self.engine.tier2.is_listening(self.env.tier2_id)
  }

  fn set_backend_pid(&mut self, pid: u32) {
    let old_pid = u32::try_from(self.advisory_session()).unwrap_or(0);
    self.env.backend_pid = pid;
    let new_pid = u32::try_from(self.advisory_session()).unwrap_or(0);
    let old_temp = temp_schema_name(old_pid);
    let new_temp = temp_schema_name(new_pid);
    if old_temp != new_temp {
      for map in [&mut self.guc.map, &mut self.guc.baseline] {
        if let Some(search_path) = map.get_mut("search_path")
          && let Some(rest) = search_path.strip_prefix(&old_temp)
          && (rest.is_empty() || rest.starts_with(','))
        {
          *search_path = format!("{new_temp}{rest}");
        }
      }
    }
    if self.env.cancel.is_some() {
      self.engine.rebind_session(old_pid, new_pid);
    }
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
      if let Some(mut removed) = self.plan.portal.remove(&key) {
        if let Some(cache) = removed.cache.take() {
          self.recycle_output_cache(cache);
        }
        if let Some(stream) = removed.stream.take() {
          if !stream.explicit {
            drop_budget = Some(stream.budget);
          }
          drop(stream);
        }
      }
    }
    if let Some(budget) = drop_budget
      && !self.txn.explicit
      && self.txn.state == TransactionStatus::Idle
    {
      hio_exec::cold_pin(|| self.discard_idle_txn(budget)).await?;
    }
    Ok(())
  }

  async fn close_portal(&mut self, portal: &str) -> PgResult<()> {
    if let Some(mut removed) = self.plan.portal.remove(portal) {
      if let Some(cache) = removed.cache.take() {
        self.recycle_output_cache(cache);
      }
      if let Some(stream) = removed.stream.take() {
        let explicit = stream.explicit;
        let budget = stream.budget;
        drop(stream);
        if !explicit && !self.txn.explicit && self.txn.state == TransactionStatus::Idle {
          hio_exec::cold_pin(|| self.discard_idle_txn(budget)).await?;
        }
      }
    }
    Ok(())
  }

  fn set_foreign_key_checks(&mut self, enabled: bool) {
    let value = if enabled { "on" } else { "off" };
    for layer in [&mut self.guc.map, &mut self.guc.baseline] {
      layer.insert(PG_FOREIGN_KEY_CHECKS.to_owned(), value.to_owned());
    }
  }

  fn set_prep_eviction_managed(&mut self, managed: bool) {
    self.plan.server_prep_eviction = managed;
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
    hio_exec::cold_pin(|| async move {
      self.plan.portal.clear();
      self.plan.active_portal.replace(None);
      self.output.copy_in_state = None;
      self.output.copy_out_stream = None;
      self.reset_output();
      let reset = self
        .reset_txn_after_abort(TimeoutBudget::empty(), true)
        .await;
      let release = self
        .release_table_locks_durable(TimeoutBudget::empty())
        .await;
      if let Some(diag) = self.commit_cancel_diag() {
        return Err(diag);
      }
      reset.and(release)
    })
    .await
  }

  async fn mark_failed(&mut self) -> PgResult<()> {
    self.plan.portal.clear();
    self.reset_output();
    let cleanup = self.abort_statement().await;
    self.commit_cancel_diag().map_or(cleanup, Err)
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
    self.apply_restored_guc_delta(delta).await
  }

  async fn copy_in_data(
    &mut self,
    data: &[u8],
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<()> {
    run_keyed!(
      self,
      hio_exec::cold_pin(|| async move {
        if abort.is_aborted() {
          if let Some(mut state) = self.output.copy_in_state.take() {
            self.copy_in_discard(&mut state.decoder).await;
          }
          return Err(pg_error(SQLSTATE_QUERY_CANCELED, "canceling COPY stream"));
        }
        let Some(mut state) = self.output.copy_in_state.take() else {
          return Err(pg_error(
            SQLSTATE_PROTOCOL_VIOLATION,
            "COPY data outside COPY FROM STDIN",
          ));
        };
        let outcome = self
          .copy_in_feed(&state.payload, &mut state.decoder, data, timeout, abort)
          .await;
        match outcome {
          Ok(()) => {
            self.output.copy_in_state = Some(state);
            Ok(())
          }
          Err(diag) => {
            self.copy_in_discard(&mut state.decoder).await;
            if self.txn.state == TransactionStatus::InTransaction {
              self.mark_failed().await?;
            }
            Err(diag)
          }
        }
      })
    )
  }

  async fn next_copy_out(
    &mut self,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<CopyOutStep> {
    run_keyed!(
      self,
      hio_exec::cold_pin(|| async move {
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
      })
    )
  }

  async fn copy_in_finish(&mut self, timeout: TimeoutBudget, abort: &AbortToken) -> PgResult<u64> {
    run_keyed!(
      self,
      Box::pin(async move {
        let Some(mut state) = self.output.copy_in_state.take() else {
          return Err(pg_error(
            SQLSTATE_PROTOCOL_VIOLATION,
            "COPY FROM STDIN is not active",
          ));
        };
        let outcome = self
          .copy_in_finish_stream(&state.payload, &mut state.decoder, timeout, abort)
          .await;
        // Discard the remaining COPY stream state before marking the transaction
        // failed so a failed `mark_failed` never leaks the decoder.
        if outcome.is_err() {
          self.copy_in_discard(&mut state.decoder).await;
          if self.txn.state == TransactionStatus::InTransaction {
            self.mark_failed().await?;
          }
        }
        outcome
      })
    )
  }

  async fn copy_in_abort(&mut self) -> PgResult<()> {
    if let Some(mut state) = self.output.copy_in_state.take() {
      self.copy_in_discard(&mut state.decoder).await;
    }
    if self.take_post_commit_cancelled() {
      self.rearm_session_cancel();
      pinned(|| self.finalize_cancelled_commit(true)).await;
      return Ok(());
    }
    if self.txn.state == TransactionStatus::InTransaction {
      self.mark_failed().await?;
    } else {
      self.exec_rollback().await?;
    }
    Ok(())
  }
}

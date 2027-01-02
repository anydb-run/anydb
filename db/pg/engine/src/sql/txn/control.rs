use anydb_base::DatabaseId;
use anydb_catalog::SchemaFence;
use anydb_spi_tenant::TenantPlaneSpi;
use anydb_store::{SqlTxnHandle, SqlTxnOwner};

pub(in crate::sql) use super::commit::CommitError;
use super::{commit::PostCommitCancelGuard, *};
use crate::engine::OrgId;

/// Options controlling one [`EmbedSqlSession::finish_autocommit_txn`] pass.
pub(in crate::sql) struct AutocommitFinishReq<'a> {
  pub budget: TimeoutBudget,
  pub abort: &'a AbortToken,
  pub fence_li: &'a [SchemaFence],
  pub fence_armed: bool,
  pub fast_committed: bool,
  pub clear_cursors: bool,
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> EmbedSqlSession<B, P> {
  /// Records one named session savepoint on the cron and mail replay buffers.
  fn push_session_savepoints(&self, name: &str) {
    #[cfg(feature = "cron")]
    self.engine.cron.push_savepoint(self.cron_key(), name);
    self.engine.mail.push_savepoint(self.mail_key(), name);
  }

  /// Releases `name` and nested session savepoints on the cron and mail buffers.
  fn release_session_savepoints(&self, name: &str) {
    #[cfg(feature = "cron")]
    self.engine.cron.release_savepoint(self.cron_key(), name);
    self.engine.mail.release_savepoint(self.mail_key(), name);
  }

  /// Rolls back `name` while keeping it open on the cron and mail replay buffers.
  fn rollback_session_savepoints(&self, name: &str) {
    #[cfg(feature = "cron")]
    self
      .engine
      .cron
      .rollback_savepoint_to(self.cron_key(), name);
    self
      .engine
      .mail
      .rollback_savepoint_to(self.mail_key(), name);
  }

  /// Clears cron and mail replay savepoints and residual replies at transaction end.
  fn clear_session_savepoints(&self) {
    #[cfg(feature = "cron")]
    self.engine.cron.clear_savepoints(self.cron_key());
    self.engine.mail.clear_savepoints(self.mail_key());
  }

  /// Starts or keeps the transaction of an explicit `BEGIN` block.
  pub(in crate::sql) async fn exec_begin(
    &mut self,
    text: &str,
    budget: TimeoutBudget,
  ) -> PgResult<()> {
    let parsed = parse(text).map_err(|err| pg_error(SQLSTATE_SYNTAX_ERROR, err.to_string()))?;
    let Some(&stmt_id) = parsed.stmt_li.first() else {
      return Err(pg_error(SQLSTATE_SYNTAX_ERROR, "invalid BEGIN statement"));
    };
    let Stmt::Transaction(txn_stmt) = parsed.stmt(stmt_id) else {
      return Err(pg_error(SQLSTATE_SYNTAX_ERROR, "invalid BEGIN statement"));
    };
    if self.txn.shared.is_none() {
      let txn_start = Instant::now();
      let anchored = TimeoutBudget::new(
        budget.stmt_deadline,
        deadline(self.effective_timeout().transaction_ms, txn_start),
        budget.lock_deadline,
      );
      let effective_budget = stricter(anchored, self.budget_at(txn_start));
      let isolation = if mode_word_li(&parsed.arena, txn_stmt.mode_li)
        .iter()
        .any(|word| word.eq_ignore_ascii_case("isolation"))
      {
        isolation_of_nodes(&parsed.arena, txn_stmt.mode_li)?
      } else {
        self
          .txn
          .default_isolation
          .unwrap_or(IsolationLevel::ReadCommitted)
      };
      let txn = self.begin_txn_with(effective_budget, isolation).await?;
      self.engine.register_active_txn(
        u32::try_from(self.advisory_session()).unwrap_or(0),
        txn.start_ts(),
      );
      self.txn.start = Some(txn_start);
      self.txn.shared = Some(SqlTxnOwner::new(txn));
      // A nested `BEGIN` is a no-op in PostgreSQL and must keep savepoints.
      self.txn.plugin_savepoint_li.clear();
      self.txn.routine_savepoint_li.clear();
      self.txn.index_savepoint_li.clear();
      self.clear_session_savepoints();
    }
    self.ensure_plugin_txn();
    self.txn.explicit = true;
    self.txn.state = TransactionStatus::InTransaction;
    self.output.out_tag = String::from("BEGIN");
    Ok(())
  }

  pub(in crate::sql) async fn exec_savepoint(&mut self, text: &str) -> PgResult<()> {
    let name = parsed_savepoint_name(text)?;
    let name = name.as_str();
    let Some(txn_owner) = self.txn.shared.as_ref() else {
      return Err(no_txn_diag("SAVEPOINT"));
    };
    txn_owner
      .lease()
      .map_err(store_error_diag)?
      .savepoint(name)
      .map_err(store_error_diag)?;
    self.txn.gin_pending.borrow_mut().savepoint(name);
    self.txn.hnsw_pending.borrow_mut().savepoint(name);
    self.txn.fk_ref_cache.borrow_mut().savepoint(name);
    self
      .txn
      .notify_buf
      .savepoint(name)
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    self.guc.savepoint_li.push(name, self.guc.undo_li.len());
    self.ensure_plugin_txn();
    let mark = self
      .txn
      .plugin_txn
      .as_ref()
      .map_or(0, |state| state.borrow().savepoint());
    self.txn.plugin_savepoint_li.push(name, mark);
    self
      .txn
      .routine_savepoint_li
      .push(name, self.txn.pending_routine_li.len());
    self
      .txn
      .index_savepoint_li
      .push(name, self.txn.index_overlay.borrow().len());
    self.txn.after_trigger.borrow_mut().savepoint(name);
    self.push_session_savepoints(name);
    self.output.out_tag = String::from("SAVEPOINT");
    Ok(())
  }

  pub(in crate::sql) async fn exec_release(&mut self, text: &str) -> PgResult<()> {
    let name = parsed_savepoint_name(text)?;
    let name = name.as_str();
    let Some(txn_owner) = self.txn.shared.as_ref() else {
      return Err(no_txn_diag("RELEASE SAVEPOINT"));
    };
    txn_owner
      .lease()
      .map_err(store_error_diag)?
      .release_savepoint(name)
      .map_err(store_error_diag)?;
    self.txn.gin_pending.borrow_mut().release(name);
    self.txn.hnsw_pending.borrow_mut().release(name);
    self.txn.fk_ref_cache.borrow_mut().release(name);
    self
      .txn
      .notify_buf
      .release_savepoint(name)
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    // PostgreSQL releases the target savepoint and every savepoint established
    // after it, so truncate the stacks instead of removing one entry.
    self.guc.savepoint_li.release(name);
    self.txn.plugin_savepoint_li.release(name);
    self.txn.routine_savepoint_li.release(name);
    self.txn.index_savepoint_li.release(name);
    self.txn.after_trigger.borrow_mut().release_savepoint(name);
    self.release_session_savepoints(name);
    self.output.out_tag = String::from("RELEASE");
    Ok(())
  }

  pub(in crate::sql) async fn exec_rollback_to(&mut self, text: &str) -> PgResult<()> {
    let name = parsed_savepoint_name(text)?;
    let name = name.as_str();
    let Some(txn_owner) = self.txn.shared.as_ref() else {
      return Err(no_txn_diag("ROLLBACK TO SAVEPOINT"));
    };
    let mut txn = txn_owner.lease().map_err(store_error_diag)?;
    txn
      .rollback_to_savepoint(name)
      .await
      .map_err(store_error_diag)?;
    let undo_mark = self.txn.index_savepoint_li.rollback_to(name);
    if let Some(mark) = undo_mark {
      self
        .txn
        .index_overlay
        .borrow()
        .discard_fences_after(mark, &mut txn);
    }
    drop(txn);
    self.txn.gin_pending.borrow_mut().rollback_to(name);
    self.txn.hnsw_pending.borrow_mut().rollback_to(name);
    self.txn.fk_ref_cache.borrow_mut().rollback_to(name);
    self
      .txn
      .notify_buf
      .rollback_to_savepoint(name)
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    self.rollback_local_guc_to(name);
    if let Some(pending_mark) = self.txn.routine_savepoint_li.rollback_to(name) {
      self.txn.pending_routine_li.truncate(pending_mark);
    }
    if let Some(mark) = undo_mark {
      self.rollback_index_overlay_to(mark);
    }
    if let Some(mark) = self.txn.plugin_savepoint_li.rollback_to(name) {
      self
        .rollback_plugin_to(mark, TimeoutBudget::empty())
        .await?;
    }
    AfterTriggerState::rollback_to(&self.txn.after_trigger, name)
      .await
      .map_err(|err| Box::new(err.to_diag()))?;
    self.rollback_session_savepoints(name);
    self.txn.state = TransactionStatus::InTransaction;
    self.output.out_tag = String::from("ROLLBACK");
    Ok(())
  }

  /// Parses and applies `SET CONSTRAINTS { ALL | name [, ...] } { DEFERRED | IMMEDIATE }`.
  pub(in crate::sql) async fn exec_set_constraints(
    &mut self,
    sql: &str,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<()> {
    if self.txn.state != TransactionStatus::InTransaction {
      parse_set_constraints_sql(sql).map_err(|(code, msg)| pg_error(code, msg))?;
      self.output.out_tag = String::from("SET CONSTRAINTS");
      return Ok(());
    }
    let txn_handle: SqlTxnHandle<B> = match self.txn.shared.as_ref() {
      Some(owner) => owner.handle(),
      None => {
        let txn = self
          .begin_txn_with(budget, self.default_isolation_level())
          .await?;
        let owner = SqlTxnOwner::new(txn);
        let handle = owner.handle();
        self.txn.shared = Some(owner);
        handle
      }
    };
    let mut host = self
      .build_routine_host(
        txn_handle,
        self.identity.auth.clone(),
        self.identity.bypass_rls,
        budget,
        abort,
      )
      .await?;
    let after_trigger = Rc::clone(&self.txn.after_trigger);
    let applied = self
      .engine
      .tier2
      .apply_set_constraints(
        &self.engine,
        SetConstraintsReq {
          org_id: OrgId::new(self.identity.auth.tenant_id.get()),
          db_id: DatabaseId::new(self.identity.auth.db_id.get()),
          after_trigger: &after_trigger,
          host: &mut host,
          sql,
          budget,
          abort,
        },
      )
      .await
      .map_err(|err| Box::new(err.to_diag()));
    let effects = self.finish_host_effects(&host, budget, abort, true).await;
    applied?;
    effects?;
    self.output.out_tag = String::from("SET CONSTRAINTS");
    Ok(())
  }

  /// Fires any pending deferred constraint triggers before transaction commit.
  pub(in crate::sql) async fn flush_deferred_triggers(
    &mut self,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<()> {
    if !self.txn.after_trigger.borrow().has_pending_deferred() {
      return Ok(());
    }
    pinned(|| self.flush_deferred_triggers_slow(budget, abort)).await
  }

  #[cold]
  async fn flush_deferred_triggers_slow(
    &mut self,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<()> {
    let Some(txn_handle) = self.txn.shared.as_ref().map(SqlTxnOwner::handle) else {
      AfterTriggerState::clear_all(&self.txn.after_trigger).await;
      return Ok(());
    };
    let mut host = self
      .build_routine_host(
        txn_handle,
        self.identity.auth.clone(),
        self.identity.bypass_rls,
        budget,
        abort,
      )
      .await?;
    let after_trigger = Rc::clone(&self.txn.after_trigger);
    let fired = self
      .engine
      .tier2
      .fire_deferred_triggers(
        &self.engine,
        DeferredFireReq {
          after_trigger: &after_trigger,
          filter_key_li: None,
          host: &mut host,
          budget,
          abort,
        },
      )
      .await
      .map_err(|err| Box::new(err.to_diag()));
    let effects = self
      .finish_host_effects(
        &host,
        budget,
        abort,
        self.txn.state == TransactionStatus::InTransaction,
      )
      .await;
    fired?;
    effects?;
    Ok(())
  }

  /// Publishes every staged `NOTIFY` payload after a durable commit.
  pub(in crate::sql) fn deliver_committed_notifies(&mut self) {
    if self.txn.notify_buf.is_empty() {
      return;
    }
    let committed = self.txn.notify_buf.commit();
    self.engine.tier2.deliver_from(
      u32::try_from(self.backend_pid()).unwrap_or(0),
      OrgId::new(self.identity.auth.tenant_id.get()),
      DatabaseId::new(self.identity.auth.db_id.get()),
      &committed,
    );
  }

  /// Arms a guard that marks a cancelled post-commit future once it drops.
  pub(in crate::sql) fn arm_post_commit_guard(&self) -> PostCommitCancelGuard {
    PostCommitCancelGuard::new(Rc::clone(&self.engine.core), self.advisory_session())
  }

  /// Whether a dropped post-commit future left this session committed.
  pub(in crate::sql) fn take_post_commit_cancelled(&self) -> bool {
    self
      .engine
      .core
      .take_post_commit_cancelled(self.advisory_session())
  }

  /// Finalizes a durably committed session after its post-commit work ended.
  pub(in crate::sql) async fn finish_committed_session(&mut self, clear_cursors: bool) {
    let pid = u32::try_from(self.advisory_session()).unwrap_or(0);
    self.commit_plugin_txn();
    self.deliver_committed_notifies();
    self.restore_local_guc();
    self.clear_session_savepoints();
    self.txn.read_only = false;
    self.txn.explicit = false;
    self.txn.start = None;
    if clear_cursors {
      self.plan.cursor.borrow_mut().clear();
    }
    self.txn.state = TransactionStatus::Idle;
    self.engine.release_active_txn(pid);
    if self.engine.cluster.advisory.held_cnt() > 0 {
      self.release_xact_advisory().await;
    }
  }

  /// Finalizes the committed session state after a cancelled post-commit
  /// future without rolling back its notifications, plugin state or routines.
  pub(in crate::sql) async fn finalize_cancelled_commit(&mut self, clear_cursors: bool) {
    self.txn.shared = None;
    self.gin_discard();
    if !self.txn.pending_routine_li.is_empty()
      && let Err(err) = pinned(|| self.flush_pending_routine_li(TimeoutBudget::empty())).await
    {
      log::warn!("committed routine flush after cancel failed: {err:?}");
    }
    AfterTriggerState::clear_all(&self.txn.after_trigger).await;
    self.finish_committed_session(clear_cursors).await;
    if let Err(err) = pinned(|| self.release_table_locks_durable(TimeoutBudget::empty())).await {
      log::warn!("committed table lock release after cancel failed: {err:?}");
    }
  }

  /// Finalizes one direct Tier-2 autocommit commit.
  pub(in crate::sql) async fn finish_tier2_commit(
    &mut self,
    res: Result<TxnOutcome, CommitError>,
    clear_routine: bool,
  ) -> PgResult<()> {
    match res {
      Ok(_) => Ok(()),
      Err(CommitError::PreCommit(err)) => {
        if clear_routine {
          self.clear_pending_routine();
          let _ = pinned(|| self.abort_statement()).await;
        } else {
          self.txn.notify_buf.rollback();
        }
        Err(err)
      }
      Err(CommitError::PostCommit { outcome: _, err }) => {
        self.finish_committed_session(false).await;
        if let Err(lock_err) =
          pinned(|| self.release_table_locks_durable(TimeoutBudget::empty())).await
        {
          log::warn!("committed table lock release failed: {lock_err:?}");
        }
        Err(err)
      }
    }
  }

  /// Rolls back any open transaction and resets all transaction-scoped staging
  /// buffers, advisory locks, triggers, overlays, and `SET LOCAL` GUCs.
  pub(in crate::sql) async fn reset_txn_after_abort(
    &mut self,
    budget: TimeoutBudget,
    clear_cursors: bool,
  ) -> PgResult<()> {
    if self.take_post_commit_cancelled() {
      self.finalize_cancelled_commit(clear_cursors).await;
      return Ok(());
    }
    let pid = u32::try_from(self.advisory_session()).unwrap_or(0);
    let rollback_err = if let Some(txn_owner) = self.txn.shared.take() {
      txn_owner.rollback().await.err()
    } else {
      None
    };
    // Release only after the rollback settled, so an aborted transaction never
    // drops its locks before its writes are discarded.
    self.engine.release_active_txn(pid);
    if self.engine.cluster.advisory.held_cnt() > 0 {
      self.release_xact_advisory().await;
    }
    self.gin_discard();
    self.clear_pending_routine();
    self.rollback_index_overlay();
    self.txn.notify_buf.rollback();
    AfterTriggerState::clear_all(&self.txn.after_trigger).await;
    self.restore_local_guc();
    self.clear_session_savepoints();
    let plugin_err = self.rollback_plugin_txn(budget).await.err();
    self.txn.read_only = false;
    self.txn.explicit = false;
    if clear_cursors {
      self.plan.cursor.borrow_mut().clear();
    }
    self.txn.start = None;
    self.txn.state = TransactionStatus::Idle;
    if let Some(err) = &rollback_err {
      log::warn!("transaction rollback failed: {err}");
    }
    if let Some(err) = &plugin_err {
      log::warn!("plugin transaction finalisation failed: {err:?}");
    }
    if let Some(err) = plugin_err {
      return Err(err);
    }
    rollback_err.map_or(Ok(()), |err| Err(store_diag(err)))
  }

  /// Finalizes an autocommit transaction once statement execution finishes.
  pub(in crate::sql) async fn finish_autocommit_txn(
    &mut self,
    req: AutocommitFinishReq<'_>,
  ) -> PgResult<()> {
    let AutocommitFinishReq {
      budget,
      abort,
      fence_li,
      fence_armed,
      fast_committed,
      clear_cursors,
    } = req;
    if !fast_committed
      && self.txn.shared.is_some()
      && self.txn.after_trigger.borrow().has_pending_deferred()
      && let Err(err) = self.flush_deferred_triggers(budget, abort).await
    {
      if let Err(cleanup_err) = self.reset_txn_after_abort(budget, clear_cursors).await {
        log::debug!("cleanup after deferred-trigger failure reported: {cleanup_err:?}");
      }
      return Err(err);
    }
    AfterTriggerState::clear_all(&self.txn.after_trigger).await;
    if let Some(txn_owner) = self.txn.shared.take() {
      let dirty = self.autocommit_txn_dirty();
      let pristine = !dirty
        && match txn_owner.lease() {
          Ok(guard) => guard.is_autocommit_read_pristine(),
          Err(err) => {
            if let Err(cleanup_err) = self.reset_txn_after_abort(budget, clear_cursors).await {
              log::debug!("cleanup after autocommit lease failure reported: {cleanup_err:?}");
            }
            return Err(store_error_diag(err));
          }
        };
      if !fast_committed && !pristine {
        match self.commit_txn(txn_owner, budget).await {
          Ok(_) => {}
          Err(CommitError::PreCommit(err)) => {
            if let Err(cleanup_err) = self.reset_txn_after_abort(budget, clear_cursors).await {
              log::debug!("cleanup after autocommit failure reported: {cleanup_err:?}");
            }
            return Err(err);
          }
          Err(CommitError::PostCommit { outcome: _, err }) => {
            if fence_armed {
              let now = Instant::now();
              for fence in fence_li {
                self.engine.record_schema_fence_verified(fence, now);
              }
            }
            self.finish_committed_session(clear_cursors).await;
            return Err(err);
          }
        }
      }
      if fence_armed && !fast_committed && !pristine {
        let now = Instant::now();
        for fence in fence_li {
          self.engine.record_schema_fence_verified(fence, now);
        }
      }
    }
    let pid = u32::try_from(self.advisory_session()).unwrap_or(0);
    self.engine.release_active_txn(pid);
    if self.engine.cluster.advisory.held_cnt() > 0 {
      self.release_xact_advisory().await;
    }
    self.commit_plugin_txn();
    self.deliver_committed_notifies();
    self.restore_local_guc();
    self.clear_session_savepoints();
    self.txn.read_only = false;
    self.txn.explicit = false;
    if clear_cursors {
      self.plan.cursor.borrow_mut().clear();
    }
    self.txn.start = None;
    self.txn.state = TransactionStatus::Idle;
    Ok(())
  }

  pub(in crate::sql) async fn exec_commit(
    &mut self,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<()> {
    self.txn.start = None;
    let pid = u32::try_from(self.advisory_session()).unwrap_or(0);
    // Non-holdable cursors and portals close when their transaction ends.
    self.plan.cursor.borrow_mut().clear();
    self.retain_active_portal();
    if self.txn.state == TransactionStatus::FailedTransaction {
      if let Err(err) = pinned(|| self.reset_txn_after_abort(budget, false)).await {
        log::debug!("failed-transaction rollback on COMMIT reported: {err:?}");
      }
      self.output.out_tag = String::from("ROLLBACK");
      return Ok(());
    }
    if self.txn.after_trigger.borrow().has_pending_deferred()
      && let Err(err) = pinned(|| self.flush_deferred_triggers(budget, abort)).await
    {
      if let Err(cleanup_err) = pinned(|| self.reset_txn_after_abort(budget, false)).await {
        log::debug!("cleanup after COMMIT deferred-trigger failure reported: {cleanup_err:?}");
      }
      return Err(err);
    }
    pinned(|| AfterTriggerState::clear_all(&self.txn.after_trigger)).await;
    let mut routine_err = None;
    if let Some(txn_owner) = self.txn.shared.take() {
      match pinned(|| self.commit_txn_durable(txn_owner, budget)).await {
        Ok(_) => {
          // The storage commit is durable: a routine registration failure must
          // not roll back the transaction nor discard committed session state.
          if !self.txn.pending_routine_li.is_empty() {
            let guard = self.arm_post_commit_guard();
            routine_err = pinned(|| self.flush_pending_routine_li(budget)).await.err();
            guard.disarm();
          }
        }
        Err(CommitError::PreCommit(err)) => {
          if let Err(cleanup_err) = pinned(|| self.reset_txn_after_abort(budget, false)).await {
            log::debug!("cleanup after COMMIT failure reported: {cleanup_err:?}");
          }
          return Err(err);
        }
        Err(CommitError::PostCommit { outcome: _, err }) => {
          if !self.txn.pending_routine_li.is_empty() {
            let guard = self.arm_post_commit_guard();
            if let Err(routine_err) = pinned(|| self.flush_pending_routine_li(budget)).await {
              log::warn!("committed routine flush after post-commit error: {routine_err:?}");
            }
            guard.disarm();
          }
          self.finish_committed_session(false).await;
          if let Err(lock_err) =
            pinned(|| self.release_table_locks_durable(TimeoutBudget::empty())).await
          {
            log::warn!("committed table lock release failed: {lock_err:?}");
          }
          return Err(err);
        }
      }
    }
    // The commit is durable before the transaction-level locks disappear, so
    // a waiter that acquires them observes this transaction's writes.
    self.engine.release_active_txn(pid);
    if self.engine.cluster.advisory.held_cnt() > 0 {
      pinned(|| self.release_xact_advisory()).await;
    }
    self.commit_plugin_txn();
    self.restore_local_guc();
    self.clear_session_savepoints();
    self.txn.read_only = false;
    self.txn.explicit = false;
    self.deliver_committed_notifies();
    self.txn.state = TransactionStatus::Idle;
    self.output.out_tag = String::from("COMMIT");
    match routine_err {
      Some(err) => {
        if let Err(lock_err) =
          pinned(|| self.release_table_locks_durable(TimeoutBudget::empty())).await
        {
          log::warn!("committed table lock release failed: {lock_err:?}");
        }
        Err(err)
      }
      None => Ok(()),
    }
  }

  pub(in crate::sql) async fn exec_rollback(&mut self) -> PgResult<()> {
    // Non-holdable cursors and portals close when their transaction ends.
    self.plan.cursor.borrow_mut().clear();
    self.retain_active_portal();
    self.output.out_tag = String::from("ROLLBACK");
    pinned(|| self.reset_txn_after_abort(TimeoutBudget::empty(), false)).await
  }

  /// COMMIT, ROLLBACK and DISCARD ALL must keep their own portal until
  /// the extended protocol has encoded the command result.
  pub(in crate::sql) fn retain_active_portal(&mut self) {
    let active = self.plan.active_portal.borrow();
    self
      .plan
      .portal
      .retain(|name, _| active.as_deref() == Some(name.as_str()));
  }

  pub(in crate::sql) async fn abort_statement(&mut self) -> PgResult<()> {
    self.plan.active_portal.replace(None);
    // A cancel delivered mid-statement has been consumed; arm a fresh source
    // so a later statement is not immediately cancelled again.
    self.rearm_session_cancel();
    if self.take_post_commit_cancelled() {
      self.finalize_cancelled_commit(true).await;
      return Ok(());
    }
    let explicit = self.txn.state == TransactionStatus::InTransaction
      || self.txn.state == TransactionStatus::FailedTransaction;
    if explicit {
      self.txn.after_trigger.borrow_mut().clear_query_stack_sync();
      self.txn.state = TransactionStatus::FailedTransaction;
    } else {
      if let Err(err) = pinned(|| self.reset_txn_after_abort(TimeoutBudget::empty(), true)).await {
        log::debug!("statement abort cleanup reported: {err:?}");
      }
      // Cancellation can drop dispatch before it reaches its normal lock cleanup.
      if let Err(err) = pinned(|| self.release_table_locks_durable(TimeoutBudget::empty())).await {
        log::warn!("cancelled statement lock release failed: {err:?}");
      }
    }
    Ok(())
  }

  pub(in crate::sql) async fn begin_txn_with(
    &self,
    budget: TimeoutBudget,
    isolation: IsolationLevel,
  ) -> PgResult<SqlTxn<B>> {
    self.begin_txn_with_snapshot(budget, isolation, None).await
  }

  pub(in crate::sql) async fn begin_txn_with_snapshot(
    &self,
    budget: TimeoutBudget,
    isolation: IsolationLevel,
    snapshot_ts: Option<u64>,
  ) -> PgResult<SqlTxn<B>> {
    let mut cfg = SqlTxnCfg::new()
      .with_keyspace_id(self.engine.store.keyspace.id())
      .with_budget(budget)
      .with_lock_wait_ms(self.effective_timeout().lock_ms)
      .with_isolation(isolation)
      .with_rc_check_ts(self.engine.runtime.enable_rc_check_ts)
      .with_owner(Some(self.identity.login_auth.principal_id.get()));
    if let Some(ts) = snapshot_ts {
      cfg = cfg.with_snapshot_ts(ts);
    }
    let mut txn = SqlTxn::begin(self.engine.backend.clone(), cfg)
      .await
      .map_err(store_error_diag)?;
    self.engine.attach_schema_validator(&mut txn);
    if isolation.is_serializable() {
      pinned(|| self.engine.attach_ssi_snapshot_proof(&mut txn, budget))
        .await
        .map_err(engine_diag)?;
    }
    Ok(txn)
  }
}

/// Extracts a savepoint name from a parsed `SAVEPOINT` / `RELEASE` / `ROLLBACK TO` statement.
fn parsed_savepoint_name(text: &str) -> PgResult<String> {
  let parsed = parse(text).map_err(|err| pg_error(SQLSTATE_SYNTAX_ERROR, err.to_string()))?;
  let Some(&stmt_id) = parsed.stmt_li.first() else {
    return Err(pg_error(SQLSTATE_SYNTAX_ERROR, "savepoint name is missing"));
  };
  let Stmt::Transaction(txn) = parsed.stmt(stmt_id) else {
    return Err(pg_error(SQLSTATE_SYNTAX_ERROR, "savepoint name is missing"));
  };
  let Some(list) = txn.savepoint else {
    return Err(pg_error(SQLSTATE_SYNTAX_ERROR, "savepoint name is missing"));
  };
  let Some(&first) = parsed.arena.list_slice(list).first() else {
    return Err(pg_error(SQLSTATE_SYNTAX_ERROR, "savepoint name is missing"));
  };
  match parsed.arena.node(first) {
    Node::Ident(ident) if !ident.as_str().is_empty() => Ok(ident.as_str().to_owned()),
    _ => Err(pg_error(SQLSTATE_SYNTAX_ERROR, "savepoint name is missing")),
  }
}

//! Transaction lifecycle, savepoints and routine staging.

use anydb_fts::TiKvGinStore;
use anydb_kv::KvClient;

use super::{prelude::*, *};
use crate::sql::dml_host::{clear_hnsw_intent_li, flush_hnsw};

impl<B: KvClient> EmbedSqlSession<B> {
  pub(super) async fn release_xact_advisory(&self) {
    if let Err(err) = self
      .engine
      .cluster
      .advisory
      .release_transaction(
        self.identity.auth.tenant_id.get(),
        self.identity.auth.db_id.get(),
        self.advisory_session(),
        TimeoutBudget::empty(),
      )
      .await
    {
      // Teardown must still wake local waiters; the durable rows are reaped by
      // the advisory sweep when the release cannot reach storage.
      log::warn!("transaction advisory release failed: {err}");
    }
    self.engine.cluster.lock_wake.signal();
  }

  /// Backend process id exposed to `pg_backend_pid` and advisory locks.
  pub(super) fn backend_pid(&self) -> i32 {
    if self.env.backend_pid != 0 {
      return i32::try_from(self.env.backend_pid)
        .unwrap_or(i32::MAX)
        .max(1);
    }
    i32::try_from(embedded_pid(
      self.engine.node_id,
      self.engine.cluster.core_id.get(),
      self.env.tier2_id,
    ))
    .unwrap_or(i32::MAX)
    .max(1)
  }

  /// Advisory lock session identifier matching [`Self::backend_pid`].
  pub(super) fn advisory_session(&self) -> u64 {
    u64::try_from(self.backend_pid()).unwrap_or(0)
  }

  /// Cancel token of this session, used to interrupt executor waits.
  pub(super) fn cancel_token(&self) -> Option<AbortToken> {
    let pid = u32::try_from(self.advisory_session()).unwrap_or(0);
    self.engine.session_cancel_token(pid)
  }

  /// Consumes one delivered cancel and installs a fresh source for later ones.
  pub(super) fn rearm_session_cancel(&mut self) {
    let pid = u32::try_from(self.advisory_session()).unwrap_or(0);
    if let Some(cancel) = self.env.cancel.as_mut() {
      cancel.take_cancelled(&self.engine, pid);
    }
  }

  /// Whether `sql` observes cluster state that the cached view must refresh.
  ///
  /// The identifiers are matched case-insensitively in place, so a statement
  /// that never touches a cluster view costs no allocation on its hot path.
  pub(super) fn needs_cluster_view(sql: &str) -> bool {
    const VIEW_FN_LI: [&[u8]; 4] = [
      b"pg_stat_activity",
      b"pg_stat_replication",
      b"pg_cancel_backend",
      b"pg_terminate_backend",
    ];
    let bytes = sql.as_bytes();
    VIEW_FN_LI
      .iter()
      .any(|needle| contains_ascii_ci(bytes, needle))
  }

  /// SQL text of one portal, used for the `pg_stat_activity` query column.
  pub(super) fn portal_sql_text(&self, portal: &str) -> Rc<str> {
    self
      .plan
      .portal
      .get(portal)
      .and_then(|bound| self.plan.prepared.get(&bound.stmt))
      .map_or_else(|| Rc::from(""), |prepared| Rc::clone(&prepared.trimmed_sql))
  }

  /// Whether one portal reads cluster state that the cached view must refresh.
  pub(super) fn portal_needs_cluster_view(&self, portal: &str) -> bool {
    self
      .plan
      .portal
      .get(portal)
      .and_then(|bound| self.plan.prepared.get(&bound.stmt))
      .is_some_and(|prepared| prepared.needs_cluster_view)
  }

  /// Diagnostic for a remote cancel or administrator terminate.
  pub(super) fn remote_cancel_diag(&self) -> Box<PgDiag> {
    if self.is_terminated() {
      Box::new(PgDiag::new(
        SQLSTATE_ADMIN_SHUTDOWN,
        "terminating connection due to administrator command",
      ))
    } else {
      Box::new(PgDiag::new(SQLSTATE_QUERY_CANCELED, "canceling statement"))
    }
  }

  /// Marks the backend active and applies the per-statement cluster hooks.
  ///
  /// Both simple and extended query execution go through this path, so
  /// `pg_stat_activity`, advisory renewal and cancel delivery observe the same
  /// state transitions.
  pub(super) async fn begin_execution(
    &mut self,
    session_pid: u32,
    sql: &str,
    needs_cluster_view: bool,
    budget: TimeoutBudget,
  ) -> PgResult<()> {
    // A previous failed portal may not have reached its clear path.
    self.plan.active_portal.replace(None);
    let remote_cancel = self
      .env
      .cancel
      .as_mut()
      .is_some_and(|cancel| cancel.take_cancelled(&self.engine, session_pid));
    if remote_cancel || self.is_terminated() {
      return Err(self.remote_cancel_diag());
    }
    if budget.effective_deadline().is_some()
      && let Some(kind) = budget.expired_kind(Instant::now())
    {
      return Err(pg_error(kind.sqlstate(), kind.message()));
    }
    self.engine.mark_session(session_pid, "active", sql);
    if let Some(application_name) = self.guc.map.get("application_name") {
      self
        .engine
        .set_session_application(session_pid, application_name);
    }
    if needs_cluster_view {
      self
        .engine
        .refresh_cluster_view(budget)
        .await
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    }
    if self.engine.cluster.advisory.held_cnt() > 0 {
      self
        .engine
        .cluster
        .advisory
        .renew_all(budget)
        .await
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    }
    Ok(())
  }

  /// Flushes staged cluster work and returns the backend to `idle`.
  ///
  /// Called on both the success and error paths so an early failure never
  /// strands the session as `active` in `pg_stat_activity`.
  pub(super) async fn finish_execution(
    engine: &EngineCtx<B>,
    session_pid: u32,
    budget: TimeoutBudget,
  ) {
    if !engine.cluster.signal_li.borrow().is_empty()
      && let Err(err) = engine.flush_cancel_signal_li(budget).await
    {
      // The statement result is already decided; keep the backend idle while
      // surfacing the failure instead of swallowing it.
      log::warn!("cancel-signal flush failed while finishing execution: {err}");
    }
    engine.mark_session(session_pid, "idle", "");
  }

  /// Persists one transaction and, once durable, registers its staged routines.
  pub(super) async fn commit_txn(
    &mut self,
    txn_rc: Rc<Mutex<SqlTxn<B>>>,
    budget: TimeoutBudget,
  ) -> PgResult<TxnOutcome> {
    let outcome = self.commit_txn_durable(txn_rc, budget).await?;
    self.flush_pending_routine_li(budget).await?;
    Ok(outcome)
  }

  /// Commits one transaction together with every derived index mutation.
  ///
  /// GIN rows join the user transaction, so a posting list and the base row it
  /// indexes become durable at the same commit timestamp. HNSW graph rows
  /// cannot join a SQL transaction, so a replayable intent row of every graph
  /// mutation is written in the same transaction before the commit; the graph
  /// is then updated after the durability point and the intents are cleared.
  async fn commit_txn_durable(
    &mut self,
    txn_rc: Rc<Mutex<SqlTxn<B>>>,
    budget: TimeoutBudget,
  ) -> PgResult<TxnOutcome> {
    let mut txn = txn_rc.lock().await;
    let pid = u32::try_from(self.backend_pid()).unwrap_or(0);
    let start_ts = txn.start_ts();
    for (seq, notification) in self.txn.notify_buf.pending_li().enumerate() {
      let key = notify_log_key(
        self.identity.auth.tenant_id,
        self.identity.auth.db_id,
        start_ts,
        u64::try_from(seq).unwrap_or(0),
      );
      let sender = NotifySender {
        node_id: self.engine.node_id_wire(),
        core_id: u32::try_from(self.engine.cluster.core_id.get()).unwrap_or(u32::MAX),
        pid,
      };
      if let Err(err) = txn.put(&key, &encode_notification_tagged(sender, notification)) {
        if let Err(rollback_err) = txn.rollback().await {
          log::warn!("notification staging rollback failed: {rollback_err}");
        }
        self.gin_discard();
        return Err(store_error_diag(err));
      }
    }
    let gin_op_li = self.txn.gin_pending.borrow_mut().take();
    let gin_applied = !gin_op_li.is_empty();
    if !gin_op_li.is_empty()
      && let Err(message) = self.apply_gin_ops_in_txn(&mut txn, gin_op_li, budget).await
    {
      if let Err(rollback_err) = txn.rollback().await {
        log::warn!("gin staging rollback failed: {rollback_err}");
      }
      self.gin_discard();
      return Err(pg_error(SQLSTATE_INTERNAL_ERROR, message));
    }
    let hnsw_stage = {
      let pending = self.txn.hnsw_pending.borrow();
      if pending.is_empty() {
        Ok(Vec::new())
      } else {
        pending.stage_intent_li(
          &mut txn,
          self.identity.auth.tenant_id,
          self.identity.auth.db_id,
          start_ts,
        )
      }
    };
    let hnsw_intent_key_li = match hnsw_stage {
      Ok(key_li) => key_li,
      Err(err) => {
        if let Err(rollback_err) = txn.rollback().await {
          log::warn!("hnsw intent staging rollback failed: {rollback_err}");
        }
        self.gin_discard();
        return Err(store_error_diag(err));
      }
    };
    if let Err(err) = cpu::checkpoint() {
      let _ = txn.rollback().await;
      self.gin_discard();
      return Err(diag::cpu_diag(err));
    }
    let commit_res = txn.commit().await;
    drop(txn);
    let outcome = match commit_res {
      Ok(outcome) => outcome,
      Err(err) => {
        if is_schema_fence_err(&err) {
          self.txn.stale_schema_hit = true;
        }
        self.gin_discard();
        return Err(store_error_diag(err));
      }
    };
    // HNSW nodes are written outside `SqlTxn`. The intent rows are already
    // durable with the base rows, so a failed graph write is replayed from
    // them after a restart instead of leaving a silent divergence.
    if gin_applied {
      self.engine.tier2.gin_note_applied(outcome.commit_ts);
    }
    Box::pin(flush_hnsw(
      self.engine.as_ref(),
      &self.txn.hnsw_pending,
      budget,
    ))
    .await?;
    if !hnsw_intent_key_li.is_empty()
      && let Err(err) =
        clear_hnsw_intent_li(self.engine.as_ref(), &hnsw_intent_key_li, budget).await
    {
      log::warn!(
        "hnsw intent cleanup failed, recovery will replay it: {}",
        err.message
      );
    }
    Ok(outcome)
  }

  /// Opens the transaction that owns a staged routine definition.
  pub(super) async fn begin_routine_stage(&mut self, budget: TimeoutBudget) -> PgResult<()> {
    if self.txn.shared.is_none() {
      let txn = self
        .begin_txn_with(budget, self.default_isolation_level())
        .await?;
      self.txn.shared = Some(Rc::new(Mutex::new(txn)));
    }
    Ok(())
  }

  /// Persists and registers every routine staged by the committing transaction.
  pub(super) async fn flush_pending_routine_li(&mut self, budget: TimeoutBudget) -> PgResult<()> {
    // Detach the whole batch before awaiting so no routine can survive an
    // error and remain stranded after the transaction returns to `Idle`.
    let item_li = take(&mut self.txn.pending_routine_li);
    self.txn.routine_savepoint_li.clear();
    if item_li.is_empty() {
      return Ok(());
    }
    let mut registered = false;
    let mut result = Ok(());
    for item in item_li {
      // A function persisted by another node keeps its catalog identity so
      // `OR REPLACE` updates that row instead of allocating a duplicate.
      if let Some(object_id) = item.live_object_id {
        self.engine.tier2.record_routine_meta(
          self.identity.auth.tenant_id,
          self.identity.auth.db_id,
          &item.sig_text,
          item.schema_id,
          object_id,
        );
      }
      // The creator captured when the definition was staged is authoritative:
      // a `SET ROLE` before the commit must not transfer ownership.
      if let Err(err) = ddl::persist_routine_obj(
        &self.engine,
        &self.identity.auth,
        &item.sig_text,
        &item.text,
        item.owner_role_id,
        budget,
      )
      .await
      {
        result = Err(err);
        break;
      }
      // The catalog row is durable now, so the epoch must advance even if a
      // later routine in this batch fails to register.
      registered = true;
      if let Err(err) = self.engine.tier2.register_function_sig_in(
        self.identity.auth.tenant_id,
        self.identity.auth.db_id,
        &item.text,
        &item.schema_name,
        true,
      ) {
        result = Err(pg_error(SQLSTATE_FEATURE_NOT_SUPPORTED, err));
        break;
      }
    }
    if registered {
      self
        .engine
        .bump_catalog_epoch(self.identity.auth.tenant_id, self.identity.auth.db_id, None);
      self.plan.cached_catalog = None;
    }
    result
  }

  /// Drops routine definitions staged by a rolled-back transaction.
  pub(super) fn clear_pending_routine(&mut self) {
    self.txn.pending_routine_li.clear();
    self.txn.routine_savepoint_li.clear();
  }

  /// Applies staged GIN mutations inside the user transaction.
  ///
  /// The caller owns the transaction and commits it afterwards, so the posting
  /// lists share the base-table commit timestamp and a conflict aborts both.
  async fn apply_gin_ops_in_txn(
    &self,
    txn: &mut SqlTxn<B>,
    op_li: Vec<GinOp>,
    budget: TimeoutBudget,
  ) -> Result<(), String> {
    let ctx = GinWriteCtx {
      tenant_id: self.identity.auth.tenant_id,
      db_id: self.identity.auth.db_id,
      now_ms: util::unix_now_ms(),
      budget,
    };
    let mut store = TiKvGinStore::new(txn);
    let alloc = GinDocAllocator::new(&self.engine.catalog.auto_id);
    self
      .engine
      .tier2
      .gin_apply_op_li(&mut store, &alloc, ctx, op_li)
      .await
  }

  /// Drops every staged index mutation after a rollback or statement failure.
  ///
  /// GIN and HNSW both keep transaction-scoped buffers, so one helper keeps
  /// them from leaking into the next transaction.
  pub(super) fn gin_discard(&self) {
    self.txn.gin_pending.borrow_mut().clear();
    self.txn.hnsw_pending.borrow_mut().clear();
  }

  /// Starts or keeps the transaction of an explicit `BEGIN` block.
  pub(super) async fn exec_begin(&mut self, text: &str, budget: TimeoutBudget) -> PgResult<()> {
    if self.txn.shared.is_none() {
      let txn_start = Instant::now();
      let anchored = TimeoutBudget::new(
        budget.stmt_deadline,
        deadline(self.effective_timeout().transaction_ms, txn_start),
        budget.lock_deadline,
      );
      let effective_budget = stricter(anchored, self.budget_at(txn_start));
      let isolation = if contains_ci(text, "ISOLATION") {
        isolation_of(text)?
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
      self.txn.shared = Some(Rc::new(Mutex::new(txn)));
      // A nested `BEGIN` is a no-op in PostgreSQL and must keep savepoints.
      self.txn.plugin_savepoint_li.clear();
      self.txn.routine_savepoint_li.clear();
    }
    self.ensure_plugin_txn();
    self.txn.explicit = true;
    self.txn.state = TransactionStatus::InTransaction;
    self.output.out_tag = String::from("BEGIN");
    Ok(())
  }

  pub(super) async fn exec_savepoint(&mut self, text: &str) -> PgResult<()> {
    let name = savepoint_name(text, "SAVEPOINT")?;
    let Some(txn_rc) = self.txn.shared.as_ref() else {
      return Err(no_txn_diag("SAVEPOINT"));
    };
    txn_rc
      .lock()
      .await
      .savepoint(name)
      .map_err(store_error_diag)?;
    self.txn.gin_pending.borrow_mut().savepoint(name);
    self.txn.hnsw_pending.borrow_mut().savepoint(name);
    self
      .txn
      .notify_buf
      .savepoint(name)
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    self
      .guc
      .savepoint_li
      .push((name.to_owned(), self.guc.undo_li.len()));
    self.ensure_plugin_txn();
    let mark = self
      .txn
      .plugin_txn
      .as_ref()
      .map_or(0, |state| state.borrow().savepoint());
    self.txn.plugin_savepoint_li.push((name.to_owned(), mark));
    self
      .txn
      .routine_savepoint_li
      .push((name.to_owned(), self.txn.pending_routine_li.len()));
    self.output.out_tag = String::from("SAVEPOINT");
    Ok(())
  }

  pub(super) async fn exec_release(&mut self, text: &str) -> PgResult<()> {
    let name = savepoint_name(text, "RELEASE")?;
    let Some(txn_rc) = self.txn.shared.as_ref() else {
      return Err(no_txn_diag("RELEASE SAVEPOINT"));
    };
    txn_rc
      .lock()
      .await
      .release_savepoint(name)
      .map_err(store_error_diag)?;
    self.txn.gin_pending.borrow_mut().release(name);
    self.txn.hnsw_pending.borrow_mut().release(name);
    self
      .txn
      .notify_buf
      .release_savepoint(name)
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    // PostgreSQL releases the target savepoint and every savepoint established
    // after it, so truncate the stacks instead of removing one entry.
    if let Some(pos) = self
      .guc
      .savepoint_li
      .iter()
      .rposition(|(saved, _)| saved == name)
    {
      self.guc.savepoint_li.truncate(pos);
    }
    if let Some(pos) = self
      .txn
      .plugin_savepoint_li
      .iter()
      .rposition(|(saved, ..)| saved == name)
    {
      self.txn.plugin_savepoint_li.truncate(pos);
    }
    if let Some(pos) = self
      .txn
      .routine_savepoint_li
      .iter()
      .rposition(|(saved, _)| saved == name)
    {
      self.txn.routine_savepoint_li.truncate(pos);
    }
    self.output.out_tag = String::from("RELEASE");
    Ok(())
  }

  pub(super) async fn exec_rollback_to(&mut self, text: &str) -> PgResult<()> {
    let name = savepoint_name(text, "ROLLBACK TO")?;
    let Some(txn_rc) = self.txn.shared.as_ref() else {
      return Err(no_txn_diag("ROLLBACK TO SAVEPOINT"));
    };
    txn_rc
      .lock()
      .await
      .rollback_to_savepoint(name)
      .await
      .map_err(store_error_diag)?;
    self.txn.gin_pending.borrow_mut().rollback_to(name);
    self.txn.hnsw_pending.borrow_mut().rollback_to(name);
    self
      .txn
      .notify_buf
      .rollback_to_savepoint(name)
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    self.rollback_local_guc_to(name);
    if let Some(pos) = self
      .txn
      .routine_savepoint_li
      .iter()
      .rposition(|(saved, _)| saved == name)
    {
      let (_, pending_mark) = self.txn.routine_savepoint_li[pos];
      self.txn.pending_routine_li.truncate(pending_mark);
      self.txn.routine_savepoint_li.truncate(pos + 1);
    }
    let mark = self
      .txn
      .plugin_savepoint_li
      .iter()
      .rposition(|(saved, ..)| saved == name);
    if let Some(pos) = mark {
      let (_, mark) = self.txn.plugin_savepoint_li[pos];
      self
        .rollback_plugin_to(mark, TimeoutBudget::empty())
        .await?;
      // PostgreSQL discards every savepoint established after the target, so
      // stale child marks must not survive a nested `ROLLBACK TO`.
      self.txn.plugin_savepoint_li.truncate(pos + 1);
    }
    self.txn.state = TransactionStatus::InTransaction;
    self.output.out_tag = String::from("ROLLBACK");
    Ok(())
  }

  pub(super) async fn exec_commit(&mut self, budget: TimeoutBudget) -> PgResult<()> {
    self.txn.start = None;
    let pid = u32::try_from(self.advisory_session()).unwrap_or(0);
    // Non-holdable cursors and portals close when their transaction ends.
    self.plan.cursor.clear();
    self.clear_ended_txn_portals();
    if self.txn.state == TransactionStatus::FailedTransaction {
      if let Some(txn_rc) = self.txn.shared.take()
        && let Err(err) = txn_rc.lock().await.rollback().await
      {
        log::warn!("transaction rollback failed: {err}");
      }
      // Transaction-level advisory locks are released only after the rollback
      // completed, so a waiter never observes the lock before the abort.
      self.engine.release_active_txn(pid);
      self.release_xact_advisory().await;
      self.gin_discard();
      self.clear_pending_routine();
      self.txn.notify_buf.rollback();
      self.restore_local_guc();
      if let Err(rollback_err) = self.rollback_plugin_txn(budget).await {
        log::warn!("plugin transaction finalisation failed: {rollback_err:?}");
      }
      self.txn.read_only = false;
      self.txn.explicit = false;
      self.txn.state = TransactionStatus::Idle;
      self.output.out_tag = String::from("ROLLBACK");
      return Ok(());
    }
    let mut routine_err = None;
    if let Some(txn_rc) = self.txn.shared.as_ref().map(Rc::clone) {
      if let Err(err) = self.commit_txn_durable(txn_rc, budget).await {
        // Detach only after the failed commit settled; a cancelled commit
        // keeps the handle so the session Drop can still roll it back.
        self.txn.shared = None;
        self.engine.release_active_txn(pid);
        self.release_xact_advisory().await;
        self.gin_discard();
        self.clear_pending_routine();
        self.txn.notify_buf.rollback();
        self.restore_local_guc();
        if let Err(rollback_err) = self.rollback_plugin_txn(budget).await {
          log::warn!("plugin transaction finalisation failed: {rollback_err:?}");
        }
        self.txn.read_only = false;
        self.txn.explicit = false;
        self.txn.state = TransactionStatus::Idle;
        return Err(err);
      }
      self.txn.shared = None;
      // The storage commit is durable: a routine registration failure must
      // not roll back the transaction nor discard committed session state.
      routine_err = self.flush_pending_routine_li(budget).await.err();
    }
    // The commit is durable before the transaction-level locks disappear, so
    // a waiter that acquires them observes this transaction's writes.
    self.engine.release_active_txn(pid);
    self.release_xact_advisory().await;
    self.commit_plugin_txn();
    self.restore_local_guc();
    self.txn.read_only = false;
    self.txn.explicit = false;
    let committed = self.txn.notify_buf.commit();
    self.engine.tier2.deliver_from(
      u32::try_from(self.backend_pid()).unwrap_or(0),
      self.identity.auth.tenant_id,
      self.identity.auth.db_id,
      &committed,
    );
    self.txn.state = TransactionStatus::Idle;
    self.output.out_tag = String::from("COMMIT");
    match routine_err {
      Some(err) => Err(err),
      None => Ok(()),
    }
  }

  pub(super) async fn exec_rollback(&mut self) -> PgResult<()> {
    self.txn.start = None;
    // Non-holdable cursors and portals close when their transaction ends.
    self.plan.cursor.clear();
    self.clear_ended_txn_portals();
    let rollback_err = if let Some(txn_rc) = self.txn.shared.take() {
      txn_rc.lock().await.rollback().await.err()
    } else {
      None
    };
    self
      .engine
      .release_active_txn(u32::try_from(self.advisory_session()).unwrap_or(0));
    // Release only after the rollback settled, so an aborted transaction never
    // drops its locks before its writes are discarded.
    self.release_xact_advisory().await;
    // A failed rollback must not leave staged mutations or session state for
    // the next statement, so reset everything before reporting the error.
    self.gin_discard();
    self.clear_pending_routine();
    self.txn.notify_buf.rollback();
    self.restore_local_guc();
    let plugin_err = self.rollback_plugin_txn(TimeoutBudget::empty()).await.err();
    self.txn.read_only = false;
    self.txn.explicit = false;
    self.txn.state = TransactionStatus::Idle;
    self.output.out_tag = String::from("ROLLBACK");
    if let Some(err) = &rollback_err {
      log::warn!("transaction rollback failed: {err}");
    }
    if let Some(err) = plugin_err {
      return Err(err);
    }
    rollback_err.map_or(Ok(()), |err| Err(store_diag(err)))
  }

  /// Drops every portal of the ending transaction.
  ///
  /// The portal that is currently running `COMMIT`/`ROLLBACK` over the
  /// extended protocol must survive until its output is encoded, so it is the
  /// one entry retained.
  fn clear_ended_txn_portals(&mut self) {
    // Only the portal currently driving this statement survives: the
    // txn-control portal that ran `COMMIT`/`ROLLBACK` still needs its output
    // encoded. Every other portal closes with the transaction, so an earlier
    // unclosed portal can never evict the executing one.
    let active = self.plan.active_portal.borrow().clone();
    self
      .plan
      .portal
      .retain(|name, _| active.as_deref() == Some(name.as_str()));
  }

  pub(super) async fn abort_statement(&mut self) -> PgResult<()> {
    self.plan.active_portal.replace(None);
    // A cancel delivered mid-statement has been consumed; arm a fresh source
    // so a later statement is not immediately cancelled again.
    self.rearm_session_cancel();
    let explicit = self.txn.state == TransactionStatus::InTransaction
      || self.txn.state == TransactionStatus::FailedTransaction;
    if explicit {
      self.txn.state = TransactionStatus::FailedTransaction;
    } else {
      if let Some(txn_rc) = self.txn.shared.take()
        && let Err(err) = txn_rc.lock().await.rollback().await
      {
        log::warn!("transaction rollback failed: {err}");
      }
      // Releasing after the rollback keeps an aborted statement from exposing
      // its transaction-level locks before its writes are gone.
      self.release_xact_advisory().await;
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
    }
    Ok(())
  }

  pub(super) async fn begin_txn_with(
    &self,
    budget: TimeoutBudget,
    isolation: IsolationLevel,
  ) -> PgResult<SqlTxn<B>> {
    self.begin_txn_with_snapshot(budget, isolation, None).await
  }

  pub(super) async fn begin_txn_with_snapshot(
    &self,
    budget: TimeoutBudget,
    isolation: IsolationLevel,
    snapshot_ts: Option<u64>,
  ) -> PgResult<SqlTxn<B>> {
    let mut cfg = SqlTxnCfg::new()
      .with_budget(budget)
      .with_lock_wait_ms(self.effective_timeout().lock_ms)
      .with_isolation(isolation)
      .with_rc_check_ts(self.engine.runtime.enable_rc_check_ts);
    if let Some(ts) = snapshot_ts {
      cfg = cfg.with_snapshot_ts(ts);
    }
    let mut txn = SqlTxn::begin(self.engine.backend.clone(), cfg)
      .await
      .map_err(store_diag)?;
    self.engine.attach_schema_validator(&mut txn);
    Ok(txn)
  }
}

/// Whether `haystack` contains `needle`, ignoring ASCII case, without copying.
fn contains_ascii_ci(haystack: &[u8], needle: &[u8]) -> bool {
  !needle.is_empty()
    && haystack.len() >= needle.len()
    && haystack
      .windows(needle.len())
      .any(|window| window.eq_ignore_ascii_case(needle))
}

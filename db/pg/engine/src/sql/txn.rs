//! Transaction lifecycle, savepoints and routine staging.

use anydb_kv::KvClient;

use super::{prelude::*, *};
use crate::sql::dml_host::flush_hnsw;

impl<B: KvClient> EmbedSqlSession<B> {
  pub(super) async fn release_xact_advisory(&self) {
    if let Err(err) = self
      .engine
      .advisory
      .release_transaction(
        self.auth.tenant_id.get(),
        self.auth.db_id.get(),
        self.advisory_session(),
        TimeoutBudget::empty(),
      )
      .await
    {
      // Teardown must still wake local waiters; the durable rows are reaped by
      // the advisory sweep when the release cannot reach storage.
      log::warn!("transaction advisory release failed: {err}");
    }
    self.engine.lock_wake.signal();
  }

  /// Backend process id exposed to `pg_backend_pid` and advisory locks.
  pub(super) fn backend_pid(&self) -> i32 {
    if self.backend_pid != 0 {
      return i32::try_from(self.backend_pid).unwrap_or(i32::MAX).max(1);
    }
    i32::try_from(embedded_pid(
      self.engine.node_id,
      self.engine.core_id.get(),
      self.tier2_id,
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
    if let Some(cancel) = self.cancel.as_mut() {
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
      .portal
      .get(portal)
      .and_then(|bound| self.prepared.get(&bound.stmt))
      .map_or_else(|| Rc::from(""), |prepared| Rc::clone(&prepared.trimmed_sql))
  }

  /// Whether one portal reads cluster state that the cached view must refresh.
  pub(super) fn portal_needs_cluster_view(&self, portal: &str) -> bool {
    self
      .portal
      .get(portal)
      .and_then(|bound| self.prepared.get(&bound.stmt))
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
    self.active_portal.replace(None);
    let remote_cancel = self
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
    if let Some(application_name) = self.guc.get("application_name") {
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
    if self.engine.advisory.held_cnt() > 0 {
      self
        .engine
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
    if !engine.signal_li.borrow().is_empty()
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

  /// Commits one transaction while publishing its GIN in-flight window.
  ///
  /// The registration is armed before `commit().await` and outlives the KV
  /// durability point, so a concurrent snapshot reader never sees committed
  /// rows while the index update is still pending. The commit then yields once
  /// so such a reader can evaluate residual predicates against the durable row
  /// set, and the registration is released only after the staged mutations
  /// reach `gin_map`.
  async fn commit_txn_durable(
    &mut self,
    txn_rc: Rc<Mutex<SqlTxn<B>>>,
    budget: TimeoutBudget,
  ) -> PgResult<TxnOutcome> {
    let mut txn = txn_rc.lock().await;
    let guard = self.gin_commit_guard(&txn);
    let pid = u32::try_from(self.backend_pid()).unwrap_or(0);
    let start_ts = txn.start_ts();
    for (seq, notification) in self.notify_buf.pending_li().enumerate() {
      let key = notify_log_key(
        self.auth.tenant_id,
        self.auth.db_id,
        start_ts,
        u64::try_from(seq).unwrap_or(0),
      );
      let sender = NotifySender {
        node_id: self.engine.node_id_wire(),
        core_id: u32::try_from(self.engine.core_id.get()).unwrap_or(u32::MAX),
        pid,
      };
      if let Err(err) = txn.put(&key, &encode_notification_tagged(sender, notification)) {
        if let Err(rollback_err) = txn.rollback().await {
          log::warn!("notification staging rollback failed: {rollback_err}");
        }
        if let Some(guard) = guard {
          guard.abort();
        }
        self.hnsw_pending.borrow_mut().clear();
        return Err(store_error_diag(err));
      }
    }
    let commit_res = txn.commit().await;
    drop(txn);
    let outcome = match commit_res {
      Ok(outcome) => outcome,
      Err(err) => {
        if let Some(guard) = guard {
          guard.abort();
        }
        if is_schema_fence_err(&err) {
          self.stale_schema_hit = true;
        }
        self.hnsw_pending.borrow_mut().clear();
        return Err(store_error_diag(err));
      }
    };
    // HNSW nodes are written outside `SqlTxn`, so they reach the graph only
    // after the base-table commit is durable. A rollback or a commit conflict
    // therefore leaves the graph untouched.
    Box::pin(flush_hnsw(self.engine.as_ref(), &self.hnsw_pending, budget)).await?;
    if guard.is_some() {
      // Hand the core to concurrent readers before the index catches up.
      yield_now().await;
    }
    Box::pin(self.gin_commit(guard, outcome.commit_ts, budget)).await;
    Ok(outcome)
  }

  /// Opens the transaction that owns a staged routine definition.
  pub(super) async fn begin_routine_stage(&mut self, budget: TimeoutBudget) -> PgResult<()> {
    if self.txn.is_none() {
      let txn = self
        .begin_txn_with(budget, self.default_isolation_level())
        .await?;
      self.txn = Some(Rc::new(Mutex::new(txn)));
    }
    Ok(())
  }

  /// Persists and registers every routine staged by the committing transaction.
  pub(super) async fn flush_pending_routine_li(&mut self, budget: TimeoutBudget) -> PgResult<()> {
    // Detach the whole batch before awaiting so no routine can survive an
    // error and remain stranded after the transaction returns to `Idle`.
    let item_li = take(&mut self.pending_routine_li);
    self.routine_savepoint_li.clear();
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
          self.auth.tenant_id,
          self.auth.db_id,
          &item.sig_text,
          item.schema_id,
          object_id,
        );
      }
      // The staged creator (recorded for `OR REPLACE`) survives; otherwise the
      // committing caller becomes the owner.
      let owner_role_id = self
        .engine
        .tier2
        .routine_owner_of(self.auth.tenant_id, self.auth.db_id, &item.sig_text)
        .unwrap_or(self.auth.role_id);
      if let Err(err) = ddl::persist_routine_obj(
        &self.engine,
        &self.auth,
        &item.sig_text,
        &item.text,
        owner_role_id,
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
        self.auth.tenant_id,
        self.auth.db_id,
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
        .bump_catalog_epoch(self.auth.tenant_id, self.auth.db_id, None);
      self.cached_catalog = None;
    }
    result
  }

  /// Drops routine definitions staged by a rolled-back transaction.
  pub(super) fn clear_pending_routine(&mut self) {
    self.pending_routine_li.clear();
    self.routine_savepoint_li.clear();
  }

  /// Arms an in-flight registration when a GIN mutation is staged.
  pub(super) fn gin_commit_guard(&self, txn: &SqlTxn<B>) -> Option<GinInflightGuard> {
    (!self.gin_pending.borrow().is_empty())
      .then(|| self.engine.tier2.gin_inflight_begin(txn.start_ts()))
  }

  /// Applies staged GIN mutations in an independent system transaction and
  /// releases their in-flight registration.
  ///
  /// The staged buffer is drained on every successful data commit so savepoint
  /// records never leak into the next transaction, even without GIN mutations.
  /// Until the auxiliary transaction commits, the in-flight guard keeps
  /// residual elision disabled.
  pub(super) async fn gin_commit(
    &self,
    guard: Option<GinInflightGuard>,
    commit_ts: u64,
    budget: TimeoutBudget,
  ) {
    let op_li = self.gin_pending.borrow_mut().take();
    let Some(guard) = guard else {
      return;
    };
    if !op_li.is_empty() && Box::pin(self.apply_gin_op_li(op_li, budget)).await.is_err() {
      // A partial apply leaves the index inconsistent; dropping the unresolved
      // guard marks the core stale and keeps residual elision disabled.
      return;
    }
    guard.finish(commit_ts);
  }

  /// Writes one batch of GIN mutations through a dedicated transaction.
  pub(super) async fn apply_gin_op_li(
    &self,
    op_li: Vec<GinOp>,
    budget: TimeoutBudget,
  ) -> Result<(), String> {
    let mut txn = self
      .engine
      .begin_aux_txn(budget)
      .await
      .map_err(|err| err.to_string())?;
    let ctx = GinWriteCtx {
      tenant_id: self.auth.tenant_id,
      db_id: self.auth.db_id,
      now_ms: util::unix_now_ms(),
      budget,
    };
    {
      let mut store = TiKvGinStore::new(&mut txn);
      let alloc = GinDocAllocator::new(&self.engine.auto_id);
      self
        .engine
        .tier2
        .gin_apply_op_li(&mut store, &alloc, ctx, op_li)
        .await?;
    }
    txn.commit().await.map_err(|err| err.to_string())?;
    Ok(())
  }

  /// Drops every staged index mutation after a rollback or statement failure.
  ///
  /// GIN and HNSW both keep transaction-scoped buffers, so one helper keeps
  /// them from leaking into the next transaction.
  pub(super) fn gin_discard(&self) {
    self.gin_pending.borrow_mut().clear();
    self.hnsw_pending.borrow_mut().clear();
  }

  /// Starts or keeps the transaction of an explicit `BEGIN` block.
  pub(super) async fn exec_begin(&mut self, text: &str, budget: TimeoutBudget) -> PgResult<()> {
    if self.txn.is_none() {
      let txn_start = Instant::now();
      let anchored = TimeoutBudget::new(
        budget.stmt_deadline,
        deadline(self.effective_timeout().transaction_ms, txn_start),
        budget.lock_deadline,
      );
      let effective_budget = stricter(anchored, self.budget_at(txn_start));
      let isolation = if contains_ci(text, "ISOLATION") {
        isolation_of(text)
      } else {
        self
          .default_isolation
          .unwrap_or(IsolationLevel::ReadCommitted)
      };
      let txn = self.begin_txn_with(effective_budget, isolation).await?;
      self.txn_start = Some(txn_start);
      self.txn = Some(Rc::new(Mutex::new(txn)));
      // A nested `BEGIN` is a no-op in PostgreSQL and must keep savepoints.
      self.plugin_savepoint_li.clear();
      self.routine_savepoint_li.clear();
    }
    self.ensure_plugin_txn();
    self.explicit_txn = true;
    self.txn_state = TransactionStatus::InTransaction;
    self.out_tag = String::from("BEGIN");
    Ok(())
  }

  pub(super) async fn exec_savepoint(&mut self, text: &str) -> PgResult<()> {
    let name = savepoint_name(text, "SAVEPOINT")?;
    let Some(txn_rc) = self.txn.as_ref() else {
      return Err(no_txn_diag("SAVEPOINT"));
    };
    txn_rc
      .lock()
      .await
      .savepoint(name)
      .map_err(store_error_diag)?;
    self.gin_pending.borrow_mut().savepoint(name);
    self.hnsw_pending.borrow_mut().savepoint(name);
    self
      .notify_buf
      .savepoint(name)
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    self
      .guc_savepoint_li
      .push((name.to_owned(), self.local_guc_undo_li.len()));
    self.ensure_plugin_txn();
    let mark = self
      .plugin_txn
      .as_ref()
      .map_or(0, |state| state.borrow().savepoint());
    self.plugin_savepoint_li.push((name.to_owned(), mark));
    self
      .routine_savepoint_li
      .push((name.to_owned(), self.pending_routine_li.len()));
    self.out_tag = String::from("SAVEPOINT");
    Ok(())
  }

  pub(super) async fn exec_release(&mut self, text: &str) -> PgResult<()> {
    let name = savepoint_name(text, "RELEASE")?;
    let Some(txn_rc) = self.txn.as_ref() else {
      return Err(no_txn_diag("RELEASE SAVEPOINT"));
    };
    txn_rc
      .lock()
      .await
      .release_savepoint(name)
      .map_err(store_error_diag)?;
    self.gin_pending.borrow_mut().release(name);
    self.hnsw_pending.borrow_mut().release(name);
    self
      .notify_buf
      .release_savepoint(name)
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    // PostgreSQL releases the target savepoint and every savepoint established
    // after it, so truncate the stacks instead of removing one entry.
    if let Some(pos) = self
      .guc_savepoint_li
      .iter()
      .rposition(|(saved, _)| saved == name)
    {
      self.guc_savepoint_li.truncate(pos);
    }
    if let Some(pos) = self
      .plugin_savepoint_li
      .iter()
      .rposition(|(saved, ..)| saved == name)
    {
      self.plugin_savepoint_li.truncate(pos);
    }
    if let Some(pos) = self
      .routine_savepoint_li
      .iter()
      .rposition(|(saved, _)| saved == name)
    {
      self.routine_savepoint_li.truncate(pos);
    }
    self.out_tag = String::from("RELEASE");
    Ok(())
  }

  pub(super) async fn exec_rollback_to(&mut self, text: &str) -> PgResult<()> {
    let name = savepoint_name(text, "ROLLBACK TO")?;
    let Some(txn_rc) = self.txn.as_ref() else {
      return Err(no_txn_diag("ROLLBACK TO SAVEPOINT"));
    };
    txn_rc
      .lock()
      .await
      .rollback_to_savepoint(name)
      .await
      .map_err(store_error_diag)?;
    self.gin_pending.borrow_mut().rollback_to(name);
    self.hnsw_pending.borrow_mut().rollback_to(name);
    self
      .notify_buf
      .rollback_to_savepoint(name)
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    self.rollback_local_guc_to(name);
    if let Some(pos) = self
      .routine_savepoint_li
      .iter()
      .rposition(|(saved, _)| saved == name)
    {
      let (_, pending_mark) = self.routine_savepoint_li[pos];
      self.pending_routine_li.truncate(pending_mark);
      self.routine_savepoint_li.truncate(pos + 1);
    }
    let mark = self
      .plugin_savepoint_li
      .iter()
      .rposition(|(saved, ..)| saved == name);
    if let Some(pos) = mark {
      let (_, mark) = self.plugin_savepoint_li[pos];
      self
        .rollback_plugin_to(mark, TimeoutBudget::empty())
        .await?;
      // PostgreSQL discards every savepoint established after the target, so
      // stale child marks must not survive a nested `ROLLBACK TO`.
      self.plugin_savepoint_li.truncate(pos + 1);
    }
    self.txn_state = TransactionStatus::InTransaction;
    self.out_tag = String::from("ROLLBACK");
    Ok(())
  }

  pub(super) async fn exec_commit(&mut self, budget: TimeoutBudget) -> PgResult<()> {
    self.txn_start = None;
    // Non-holdable cursors and portals close when their transaction ends.
    self.cursor.clear();
    self.clear_ended_txn_portals();
    if self.txn_state == TransactionStatus::FailedTransaction {
      if let Some(txn_rc) = self.txn.take()
        && let Err(err) = txn_rc.lock().await.rollback().await
      {
        log::warn!("transaction rollback failed: {err}");
      }
      // Transaction-level advisory locks are released only after the rollback
      // completed, so a waiter never observes the lock before the abort.
      self.release_xact_advisory().await;
      self.gin_discard();
      self.clear_pending_routine();
      self.notify_buf.rollback();
      self.restore_local_guc();
      if let Err(rollback_err) = self.rollback_plugin_txn(budget).await {
        log::warn!("plugin transaction finalisation failed: {rollback_err:?}");
      }
      self.txn_read_only = false;
      self.explicit_txn = false;
      self.txn_state = TransactionStatus::Idle;
      self.out_tag = String::from("ROLLBACK");
      return Ok(());
    }
    let mut routine_err = None;
    if let Some(txn_rc) = self.txn.take() {
      if let Err(err) = self.commit_txn_durable(txn_rc, budget).await {
        self.release_xact_advisory().await;
        self.gin_discard();
        self.clear_pending_routine();
        self.notify_buf.rollback();
        self.restore_local_guc();
        if let Err(rollback_err) = self.rollback_plugin_txn(budget).await {
          log::warn!("plugin transaction finalisation failed: {rollback_err:?}");
        }
        self.txn_read_only = false;
        self.explicit_txn = false;
        self.txn_state = TransactionStatus::Idle;
        return Err(err);
      }
      // The storage commit is durable: a routine registration failure must
      // not roll back the transaction nor discard committed session state.
      routine_err = self.flush_pending_routine_li(budget).await.err();
    }
    // The commit is durable before the transaction-level locks disappear, so
    // a waiter that acquires them observes this transaction's writes.
    self.release_xact_advisory().await;
    self.commit_plugin_txn();
    self.restore_local_guc();
    self.txn_read_only = false;
    self.explicit_txn = false;
    let committed = self.notify_buf.commit();
    self.engine.tier2.deliver_from(
      u32::try_from(self.backend_pid()).unwrap_or(0),
      self.auth.tenant_id,
      self.auth.db_id,
      &committed,
    );
    self.txn_state = TransactionStatus::Idle;
    self.out_tag = String::from("COMMIT");
    match routine_err {
      Some(err) => Err(err),
      None => Ok(()),
    }
  }

  pub(super) async fn exec_rollback(&mut self) -> PgResult<()> {
    self.txn_start = None;
    // Non-holdable cursors and portals close when their transaction ends.
    self.cursor.clear();
    self.clear_ended_txn_portals();
    let rollback_err = if let Some(txn_rc) = self.txn.take() {
      txn_rc.lock().await.rollback().await.err()
    } else {
      None
    };
    // Release only after the rollback settled, so an aborted transaction never
    // drops its locks before its writes are discarded.
    self.release_xact_advisory().await;
    // A failed rollback must not leave staged mutations or session state for
    // the next statement, so reset everything before reporting the error.
    self.gin_discard();
    self.clear_pending_routine();
    self.notify_buf.rollback();
    self.restore_local_guc();
    let plugin_err = self.rollback_plugin_txn(TimeoutBudget::empty()).await.err();
    self.txn_read_only = false;
    self.explicit_txn = false;
    self.txn_state = TransactionStatus::Idle;
    self.out_tag = String::from("ROLLBACK");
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
    let active = self.active_portal.borrow().clone();
    self
      .portal
      .retain(|name, _| active.as_deref() == Some(name.as_str()));
  }

  pub(super) async fn abort_statement(&mut self) -> PgResult<()> {
    self.active_portal.replace(None);
    // A cancel delivered mid-statement has been consumed; arm a fresh source
    // so a later statement is not immediately cancelled again.
    self.rearm_session_cancel();
    let explicit = self.txn_state == TransactionStatus::InTransaction
      || self.txn_state == TransactionStatus::FailedTransaction;
    if explicit {
      self.txn_state = TransactionStatus::FailedTransaction;
    } else {
      if let Some(txn_rc) = self.txn.take()
        && let Err(err) = txn_rc.lock().await.rollback().await
      {
        log::warn!("transaction rollback failed: {err}");
      }
      // Releasing after the rollback keeps an aborted statement from exposing
      // its transaction-level locks before its writes are gone.
      self.release_xact_advisory().await;
      self.gin_discard();
      self.clear_pending_routine();
      self.notify_buf.rollback();
      self.restore_local_guc();
      if let Err(rollback_err) = self.rollback_plugin_txn(TimeoutBudget::empty()).await {
        log::warn!("plugin transaction finalisation failed: {rollback_err:?}");
      }
      self.txn_read_only = false;
      self.explicit_txn = false;
      self.cursor.clear();
      self.txn_start = None;
      self.txn_state = TransactionStatus::Idle;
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
      .with_rc_check_ts(self.engine.enable_rc_check_ts);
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

use core::cell::Cell;

use anydb_base::{DatabaseId, now_instant};
use anydb_catalog::TableKey;
use anydb_ddl::{DEFAULT_DDL_LEASE_MS, SchemaEpoch};
use anydb_pg_server::{
  Error as ServerError, Result as ServerResult,
  notify::{NotifyLogWrite, stage_commit},
};
use anydb_spi_tenant::TenantPlaneSpi;
use anydb_store::SqlTxnOwner;
use hio_sync::AbortSource;

use super::*;
use crate::{
  engine::{OrgId, core_state::CoreState},
  sql::plane::IndexOverlayHandle,
  tier2::{GinEntry, GinKey},
};

/// Failure of one transaction commit, separated by whether the primary rows
/// already reached durable storage.
pub(in crate::sql) enum CommitError {
  /// Nothing durable was committed; rollback cleanup still owns the session.
  PreCommit(Box<PgDiag>),
  /// The primary transaction is durable and only post-commit work failed.
  PostCommit {
    /// Durable outcome of the committed transaction.
    outcome: TxnOutcome,
    /// Diagnostic of the failed post-commit step.
    err: Box<PgDiag>,
  },
}

/// Marks a dropped post-commit future so cleanup finalizes the committed
/// session instead of rolling its durable effects back.
pub(in crate::sql) struct PostCommitCancelGuard {
  core: Rc<CoreState>,
  session: u64,
  armed: Cell<bool>,
}

impl PostCommitCancelGuard {
  /// Arms a guard for one engine core and advisory session.
  pub(in crate::sql) fn new(core: Rc<CoreState>, session: u64) -> Self {
    Self {
      core,
      session,
      armed: Cell::new(true),
    }
  }

  /// Disarms the guard when the post-commit work returned normally.
  pub(in crate::sql) fn disarm(&self) {
    self.armed.set(false);
  }
}

impl Drop for PostCommitCancelGuard {
  fn drop(&mut self) {
    if self.armed.get() {
      self.core.mark_post_commit_cancelled(self.session);
    }
  }
}

/// Adapter exposing any generic `SqlTxn<B>` to [`stage_commit`].
pub(crate) struct TxnNotifyWriter<'a, B: KvStore + Clone + 'static> {
  txn: &'a mut SqlTxn<B>,
  last_err: Option<StoreError>,
}

impl<'a, B: KvStore + Clone + 'static> TxnNotifyWriter<'a, B> {
  /// Wraps `txn` for staging notification rows.
  pub(crate) fn new(txn: &'a mut SqlTxn<B>) -> Self {
    Self {
      txn,
      last_err: None,
    }
  }

  /// Takes the original storage error captured during a failed `put`.
  pub(crate) fn take_error(&mut self) -> Option<StoreError> {
    self.last_err.take()
  }
}

impl<B: KvStore + Clone + 'static> NotifyLogWrite for TxnNotifyWriter<'_, B> {
  fn put(&mut self, key: &[u8], value: &[u8]) -> ServerResult<()> {
    self.txn.put(key, value).map_err(|err| {
      let server_err = ServerError::store(err.sqlstate(), err.to_string());
      self.last_err = Some(err);
      server_err
    })
  }
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> EmbedSqlSession<B, P> {
  /// Persists one transaction and, once durable, registers its staged routines.
  pub(in crate::sql) async fn commit_txn(
    &mut self,
    txn_owner: SqlTxnOwner<B>,
    budget: TimeoutBudget,
  ) -> Result<TxnOutcome, CommitError> {
    let outcome = match self.commit_txn_durable(txn_owner, budget).await {
      Ok(outcome) => outcome,
      Err(CommitError::PostCommit { outcome, err }) => {
        if !self.txn.pending_routine_li.is_empty() {
          let guard = self.arm_post_commit_guard();
          if let Err(routine_err) = pinned(|| self.flush_pending_routine_li(budget)).await {
            log::warn!("committed routine flush failed after post-commit error: {routine_err:?}");
          }
          guard.disarm();
        }
        return Err(CommitError::PostCommit { outcome, err });
      }
      Err(err) => return Err(err),
    };
    if !self.txn.pending_routine_li.is_empty() {
      let guard = self.arm_post_commit_guard();
      let res = pinned(|| self.flush_pending_routine_li(budget)).await;
      guard.disarm();
      if let Err(err) = res {
        return Err(CommitError::PostCommit { outcome, err });
      }
    }
    Ok(outcome)
  }

  /// Commits one transaction together with every derived index mutation.
  ///
  /// GIN rows join the user transaction, so a posting list and the base row it
  /// indexes become durable at the same commit timestamp. HNSW graph rows
  /// cannot join a SQL transaction, so a replayable intent row of every graph
  /// mutation is written in the same transaction before the commit; the graph
  /// is then updated after the durability point and the intents are cleared.
  pub(super) async fn commit_txn_durable(
    &mut self,
    txn_owner: SqlTxnOwner<B>,
    budget: TimeoutBudget,
  ) -> Result<TxnOutcome, CommitError> {
    let mut txn = match txn_owner.into_inner() {
      Ok(txn) => txn,
      Err(err) => {
        self.gin_discard();
        return Err(CommitError::PreCommit(store_error_diag(err)));
      }
    };
    let pid = u32::try_from(self.backend_pid()).unwrap_or(0);
    let start_ts = txn.start_ts();
    if !self.txn.notify_buf.is_empty() {
      let org_id = OrgId::new(self.identity.auth.tenant_id.get());
      let db_id = DatabaseId::new(self.identity.auth.db_id.get());
      let sender = NotifySender {
        node_id: self.engine.node_id_wire(),
        core_id: u32::try_from(self.engine.cluster.core_id.get()).unwrap_or(u32::MAX),
        pid,
      };
      let pending_li: Vec<&Notification> = self.txn.notify_buf.pending_li().collect();
      let staged = {
        let mut writer = TxnNotifyWriter::new(&mut txn);
        stage_commit(&mut writer, org_id, db_id, start_ts, sender, &pending_li).map_err(|err| {
          writer
            .take_error()
            .map_or_else(|| Box::new(err.diag()), store_error_diag)
        })
      };
      if let Err(diag) = staged {
        if let Err(rollback_err) = txn.rollback().await {
          log::warn!("notification staging rollback failed: {rollback_err}");
        }
        self.gin_discard();
        return Err(CommitError::PreCommit(diag));
      }
    }
    let (gin_op_li, staged_gin) = self.txn.gin_pending.borrow_mut().take_all();
    let had_staged_gin = !staged_gin.is_empty();
    let gin_applied = !gin_op_li.is_empty();
    if !gin_op_li.is_empty()
      && let Err(err) =
        pinned(|| self.apply_gin_ops_in_txn(&mut txn, gin_op_li, &staged_gin, budget)).await
    {
      if let Err(rollback_err) = txn.rollback().await {
        log::warn!("gin staging rollback failed: {rollback_err}");
      }
      self.gin_discard();
      return Err(CommitError::PreCommit(err));
    }
    let hnsw_early = self.txn.hnsw_pending.borrow().has_early();
    let hnsw_stage = {
      let pending = self.txn.hnsw_pending.borrow();
      if pending.is_empty() {
        Ok(())
      } else {
        pending.stage_intent_li(
          &mut txn,
          OrgId::new(self.identity.auth.tenant_id.get()),
          DatabaseId::new(self.identity.auth.db_id.get()),
          start_ts,
        )
      }
    };
    if let Err(err) = hnsw_stage {
      if let Err(rollback_err) = txn.rollback().await {
        log::warn!("hnsw marker staging rollback failed: {rollback_err}");
      }
      self.gin_discard();
      return Err(CommitError::PreCommit(store_error_diag(err)));
    }
    if hnsw_early {
      self.txn.hnsw_pending.borrow_mut().clear_pending();
    }
    if let Err(err) = self.guard_commit_table_locks(&mut txn, budget).await {
      if let Err(rollback_err) = txn.rollback().await {
        log::warn!("table-lock guard rollback failed: {rollback_err}");
      }
      self.gin_discard();
      return Err(CommitError::PreCommit(err));
    }
    if let Err(err) = diag::check_deadline(budget) {
      if let Err(rollback_err) = txn.rollback().await {
        log::warn!("commit deadline rollback failed: {rollback_err}");
      }
      self.gin_discard();
      return Err(CommitError::PreCommit(err));
    }
    // Index creation and column type changes can stage multiple descriptors
    // for one table. Validate against its first committed version.
    for (table_id, fence) in self.txn.index_overlay.borrow().base_fences() {
      txn.clear_schema_fence(table_id);
      txn.set_schema_fence(fence);
    }
    let type_change = self.txn.index_overlay.borrow().has_type_change();
    let commit_res = txn.commit_observed(&self.txn.commit_cancelled).await;
    drop(txn);
    self.txn.fk_ref_cache.borrow_mut().clear();
    let outcome = match commit_res {
      Ok(outcome) => outcome,
      Err(err) => {
        if is_schema_fence_err(&err) {
          self.txn.stale_schema_hit = true;
        }
        self.gin_discard();
        return Err(CommitError::PreCommit(store_error_diag(err)));
      }
    };
    // The durable commit is the only point that transfers object ownership.
    self
      .engine
      .record_txn_usage(&outcome.usage, &self.identity.login_auth, outcome.commit_ts);
    self.flush_usage();
    // HNSW nodes are written outside `SqlTxn`. The intent rows are already
    // durable with the base rows, so a failed graph write is replayed from
    // them after a restart instead of leaving a silent divergence.
    if !staged_gin.is_empty() {
      self.engine.tier2.publish_gin_entries(staged_gin);
    }
    if gin_applied || had_staged_gin {
      self.engine.tier2.gin_note_applied(outcome.commit_ts);
    }
    self.publish_index_overlay();
    let guard = self.arm_post_commit_guard();
    let hnsw_usage = HnswUsageCtx {
      org_id: OrgId::new(self.identity.login_auth.tenant_id.get()),
      db_id: DatabaseId::new(self.identity.login_auth.db_id.get()),
    };
    if type_change {
      converge_type_change(
        &self.engine,
        hnsw_usage.org_id,
        hnsw_usage.db_id,
        outcome.commit_ts,
        budget,
      )
      .await;
    }
    match Box::pin(HnswBuffer::flush_commit(
      self.engine.as_ref(),
      &self.txn.hnsw_pending,
      (start_ts, hnsw_early),
      hnsw_usage,
      budget,
    ))
    .await
    {
      Ok(()) => {
        guard.disarm();
        Ok(outcome)
      }
      Err(err) => {
        guard.disarm();
        Err(CommitError::PostCommit { outcome, err })
      }
    }
  }

  /// Opens the transaction that owns a staged routine definition.
  pub(in crate::sql) async fn begin_routine_stage(
    &mut self,
    budget: TimeoutBudget,
  ) -> PgResult<()> {
    if self.txn.shared.is_none() {
      let txn = self
        .begin_txn_with(budget, self.default_isolation_level())
        .await?;
      self.txn.shared = Some(SqlTxnOwner::new(txn));
    }
    Ok(())
  }

  /// Persists and registers every routine staged by the committing transaction.
  pub(in crate::sql) async fn flush_pending_routine_li(
    &mut self,
    budget: TimeoutBudget,
  ) -> PgResult<()> {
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
          OrgId::new(self.identity.auth.tenant_id.get()),
          DatabaseId::new(self.identity.auth.db_id.get()),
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
        ddl::PersistRoutineReq {
          schema_name: &item.schema_name,
          sig_text: &item.sig_text,
          src: &item.text,
          owner_role_id: item.owner_role_id,
        },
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
        OrgId::new(self.identity.auth.tenant_id.get()),
        DatabaseId::new(self.identity.auth.db_id.get()),
        &item.text,
        &item.schema_name,
        true,
      ) {
        result = Err(pg_error(SQLSTATE_FEATURE_NOT_SUPPORTED, err));
        break;
      }
    }
    if registered {
      self.engine.bump_catalog_epoch(
        OrgId::new(self.identity.auth.tenant_id.get()),
        DatabaseId::new(self.identity.auth.db_id.get()),
        None,
      );
      self.plan.cached_catalog = None;
    }
    result
  }

  /// Drops routine definitions staged by a rolled-back transaction.
  pub(in crate::sql) fn clear_pending_routine(&mut self) {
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
    staged_gin: &[(GinKey, GinEntry)],
    budget: TimeoutBudget,
  ) -> PgResult<()> {
    let ts = self
      .engine
      .store
      .tso
      .tso()
      .await
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    let ctx = GinWriteCtx {
      org_id: OrgId::new(self.identity.auth.tenant_id.get()),
      db_id: DatabaseId::new(self.identity.auth.db_id.get()),
      tso_ms: anydb_base::tso_physical_ms(ts),
      budget,
    };
    let mut store = KvGinStore::new(txn);
    let alloc = GinDocAllocator::new(&self.engine.catalog.auto_id);
    self
      .engine
      .tier2
      .gin_apply_op_li_with_staged(&mut store, &alloc, ctx, op_li, staged_gin)
      .await
      .map_err(|err| pg_error(err.sqlstate(), err.to_string()))
  }

  /// Drops every staged index mutation after a rollback or statement failure.
  ///
  /// GIN and HNSW both keep transaction-scoped buffers, so one helper keeps
  /// them from leaking into the next transaction.
  pub(in crate::sql) fn gin_discard(&self) {
    self.txn.gin_pending.borrow_mut().clear();
    self.txn.hnsw_pending.borrow_mut().clear();
    self.txn.fk_ref_cache.borrow_mut().clear();
  }

  /// Publishes staged in-transaction `CREATE INDEX` descriptors after durable commit.
  fn publish_index_overlay(&mut self) {
    self.txn.index_savepoint_li.clear();
    if publish_index_overlay_in(&self.engine, &self.txn.index_overlay) {
      self.plan.cached_catalog = None;
    }
  }

  /// Truncates the transaction-private index overlay back to `mark` on savepoint rollback.
  pub(in crate::sql) fn rollback_index_overlay_to(&mut self, mark: usize) {
    let mut overlay = self.txn.index_overlay.borrow_mut();
    if overlay.len() <= mark {
      return;
    }
    overlay.truncate(mark);
    drop(overlay);
    self.plan.cached_catalog = None;
  }

  /// Discards all transaction-private staged index descriptors on rollback or drop.
  pub(in crate::sql) fn rollback_index_overlay(&mut self) {
    self.rollback_index_overlay_to(0);
    self.txn.index_savepoint_li.clear();
  }
}

/// Publishes every staged index descriptor in `index_overlay` into the shared
/// engine directory, evicting table-store/KV caches and pruning stale plans.
///
/// Shared between outer sessions and [`crate::pl_host::EmbedRoutineHost`] so
/// procedural `COMMIT` and top-level `COMMIT` publish identically.
pub(crate) fn publish_index_overlay_in<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  engine: &EngineCtx<B, P>,
  index_overlay: &IndexOverlayHandle,
) -> bool {
  let final_metas = index_overlay.borrow_mut().take_final_metas();
  if final_metas.is_empty() {
    return false;
  }
  let mut bumped_dbs: Vec<(OrgId, DatabaseId)> = Vec::new();
  for (org_id, db_id, meta) in final_metas {
    let key = TableKey::new(org_id, db_id, meta.schema_id, meta.table_id);
    engine.catalog.kv.cache().remove(key);
    if let Some(embed) = engine.catalog.dir.borrow_mut().table_mut_in(
      org_id,
      db_id,
      meta.schema_id,
      meta.name.as_str(),
    ) {
      embed.meta = meta.clone();
    }
    engine.evict_table_store(&meta);
    if !bumped_dbs.contains(&(org_id, db_id)) {
      bumped_dbs.push((org_id, db_id));
    }
  }
  for (org_id, db_id) in bumped_dbs {
    engine.bump_catalog_epoch(org_id, db_id, None);
    engine.prune_plan_cache(org_id, db_id);
  }
  true
}

/// Wait for peers after a durable type change in either a session or a procedure.
pub(crate) async fn converge_type_change<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  engine: &EngineCtx<B, P>,
  org_id: OrgId,
  db_id: DatabaseId,
  commit_ts: u64,
  budget: TimeoutBudget,
) {
  // Publication is durable. A lagging peer cannot turn the successful
  // transaction into an error that would invite a duplicate write.
  let fence = SchemaEpoch {
    org_id,
    db_id,
    epoch: commit_ts,
  };
  let abort = AbortSource::new();
  let limit = now_instant() + Duration::from_millis(DEFAULT_DDL_LEASE_MS);
  let budget =
    budget.with_lock_deadline(Some(budget.lock_deadline.map_or(limit, |at| at.min(limit))));
  let result = match engine.ddl_executor() {
    Ok(executor) => {
      executor
        .schema_barrier_with_local_commit(fence, budget, &abort.token())
        .await
    }
    Err(err) => Err(err),
  };
  if let Err(err) = result {
    log::warn!(
      "ALTER TYPE committed at {} but schema convergence is unconfirmed: {err}",
      commit_ts
    );
  }
}

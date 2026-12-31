//! Transaction and savepoint control for the live routine host.

use core::mem::take;
use std::rc::Rc;

use anydb_base::{DatabaseId, TimeoutBudget, tso_physical_ms};
use anydb_fts::store::KvGinStore;
use anydb_pg_plpgsql::{Error as PlError, Result as PlResult};
use anydb_pg_proto::PgResult;
use anydb_pg_server::notify::{Notification, NotifySender, stage_commit};
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::TenantPlaneSpi;
use anydb_store::{SqlTxn, SqlTxnCfg};

use super::{
  host::{EmbedRoutineHost, sp_mark::SpMark},
  util::pl_diag,
};
#[cfg(feature = "cron")]
use crate::engine::cron::cron_key_for;
use crate::{
  engine::OrgId,
  plugin_txn::{commit_plugin_state, revert_plugin_undo, revert_plugin_undo_mem},
  sql::{
    TxnNotifyWriter, converge_type_change,
    dml_host::{HnswUsageCtx, flush_hnsw},
    exec_bridge::store_diag,
    publish_index_overlay_in,
  },
  tier2::{AfterTriggerState, DeferredFireReq, GinDocAllocator, GinOp, GinWriteCtx},
};

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> EmbedRoutineHost<B, P> {
  /// Stable per-session key shared by the cron and mail replay buffers.
  fn replay_key(&self) -> u64 {
    Rc::as_ptr(&self.sequence) as usize as u64
  }

  /// Resets cron and mail replay savepoints and residual replies for this session.
  pub(crate) fn clear_session_savepoints(&self) {
    let key = self.replay_key();
    #[cfg(feature = "cron")]
    self.engine.cron.clear_savepoints(key);
    self.engine.mail.clear_savepoints(key);
  }

  /// Opens a real transaction savepoint plus its staging counterparts.
  pub(crate) async fn push_live_sp(&mut self) -> PlResult<()> {
    let next_id = self.next_sp_id.get();
    let name = format!("pl_sp_{next_id}");
    self.next_sp_id.set(next_id.saturating_add(1));
    {
      let mut guard = self.txn.lease().map_err(store_pl)?;
      guard.savepoint(&name).map_err(store_pl)?;
    }
    self.live_table_locks().savepoint(&name);
    self.gin_pending.borrow_mut().savepoint(&name);
    self.hnsw_pending.borrow_mut().savepoint(&name);
    self.fk_ref_cache.borrow_mut().savepoint(&name);
    self.after_trigger.borrow_mut().savepoint(&name);
    let key = self.replay_key();
    #[cfg(feature = "cron")]
    self
      .engine
      .cron
      .push_savepoint(cron_key_for(&self.sequence), &name);
    self.engine.mail.push_savepoint(key, &name);
    let notice_len = self.notice_li.borrow().len();
    let mark = SpMark {
      name,
      notice_len,
      notify_len: self.effect.borrow().notify_li.len(),
      guc_update_len: self.guc_update_li.borrow().len(),
      guc: self.guc.borrow().clone(),
      plugin_mark: self.plugin_txn.borrow().savepoint(),
      index_mark: self.index_overlay.borrow().len(),
      base_catalog: Rc::clone(&self.base_catalog.borrow()),
      catalog: Rc::clone(&self.catalog.borrow()),
      ddl_changed: self.ddl_changed.get(),
    };
    self.savepoint_li.borrow_mut().push(mark);
    Ok(())
  }

  /// Releases the innermost savepoint, keeping its effects.
  pub(crate) async fn release_live_sp(&mut self) -> PlResult<()> {
    let Some(mark) = self.savepoint_li.borrow_mut().pop() else {
      return Ok(());
    };
    {
      let mut guard = self.txn.lease().map_err(store_pl)?;
      guard.release_savepoint(&mark.name).map_err(store_pl)?;
    }
    self.live_table_locks().release_savepoint(&mark.name);
    self.gin_pending.borrow_mut().release(&mark.name);
    self.hnsw_pending.borrow_mut().release(&mark.name);
    self.fk_ref_cache.borrow_mut().release(&mark.name);
    self
      .after_trigger
      .borrow_mut()
      .release_savepoint(&mark.name);
    let key = self.replay_key();
    #[cfg(feature = "cron")]
    self
      .engine
      .cron
      .release_savepoint(cron_key_for(&self.sequence), &mark.name);
    self.engine.mail.release_savepoint(key, &mark.name);
    Ok(())
  }

  /// Rolls the innermost savepoint back, discarding every staged effect.
  pub(crate) async fn rollback_live_sp(&mut self) -> PlResult<()> {
    let Some(mark) = self.savepoint_li.borrow_mut().pop() else {
      return Ok(());
    };
    {
      let mut guard = self.txn.lease().map_err(store_pl)?;
      guard
        .rollback_to_savepoint(&mark.name)
        .await
        .map_err(store_pl)?;
      guard.release_savepoint(&mark.name).map_err(store_pl)?;
      self
        .index_overlay
        .borrow()
        .discard_fences_after(mark.index_mark, &mut guard);
    }
    let key = self.replay_key();
    #[cfg(feature = "cron")]
    self
      .engine
      .cron
      .rollback_savepoint(cron_key_for(&self.sequence), &mark.name);
    self.engine.mail.rollback_savepoint(key, &mark.name);
    self.gin_pending.borrow_mut().rollback_to(&mark.name);
    self.gin_pending.borrow_mut().release(&mark.name);
    self.hnsw_pending.borrow_mut().rollback_to(&mark.name);
    self.hnsw_pending.borrow_mut().release(&mark.name);
    self.fk_ref_cache.borrow_mut().rollback_to(&mark.name);
    self.fk_ref_cache.borrow_mut().release(&mark.name);
    AfterTriggerState::rollback_to(&self.after_trigger, &mark.name)
      .await
      .map_err(|err| PlError::raise(err.sqlstate_code(), err.to_string()))?;
    self
      .after_trigger
      .borrow_mut()
      .release_savepoint(&mark.name);
    self.notice_li.borrow_mut().truncate(mark.notice_len);
    self.effect.borrow_mut().notify_li.truncate(mark.notify_len);
    self
      .guc_update_li
      .borrow_mut()
      .truncate(mark.guc_update_len);
    *self.guc.borrow_mut() = mark.guc;
    self.index_overlay.borrow_mut().truncate(mark.index_mark);
    let (scope, undo_li) = {
      let mut state = self.plugin_txn.borrow_mut();
      (state.scope(), state.rollback_to(mark.plugin_mark))
    };
    if !undo_li.is_empty() {
      revert_plugin_undo(&self.engine, scope, undo_li, self.budget)
        .await
        .map_err(|err| PlError::raise(err.sqlstate, err.message.to_string()))?;
    }
    let catalog_changed = self.ddl_changed.get() != mark.ddl_changed
      || !Rc::ptr_eq(&*self.base_catalog.borrow(), &mark.base_catalog)
      || !Rc::ptr_eq(&*self.catalog.borrow(), &mark.catalog);
    *self.base_catalog.borrow_mut() = mark.base_catalog;
    *self.catalog.borrow_mut() = mark.catalog;
    if catalog_changed {
      self.rebuild_transition_catalog();
      self.clear_plan_cache();
    }
    self.ddl_changed.set(mark.ddl_changed);
    let locks = self.live_table_locks();
    let released = locks.rollback_to(&mark.name, TimeoutBudget::empty()).await;
    locks.release_savepoint(&mark.name);
    released.map_err(pl_diag)
  }

  /// Commits the live transaction and opens a fresh one for later statements.
  pub(crate) async fn commit_live_txn(&mut self) -> PlResult<()> {
    if self.after_trigger.borrow().has_pending_deferred() {
      let after_trigger = Rc::clone(&self.after_trigger);
      let engine = Rc::clone(&self.engine);
      let budget = self.budget;
      let abort = self.abort.clone();
      let mut host_clone = self.clone_host();
      engine
        .tier2
        .fire_deferred_triggers(
          &engine,
          DeferredFireReq {
            after_trigger: &after_trigger,
            filter_key_li: None,
            host: &mut host_clone,
            budget,
            abort: &abort,
          },
        )
        .await
        .map_err(|err| PlError::raise(err.sqlstate_code(), err.to_string()))?;
    }
    let notify_li = {
      let mut effect = self.effect.borrow_mut();
      take(&mut effect.notify_li)
    };
    let mut staged_li = Vec::with_capacity(notify_li.len());
    for (channel, payload) in notify_li {
      staged_li.push(
        Notification::new(&channel, &payload)
          .map_err(|err| PlError::raise("42602", err.to_string()))?,
      );
    }
    let pid = u32::try_from(self.backend_pid).unwrap_or(0);
    let (org_id, db_id) = {
      let auth = self.auth.borrow();
      (
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
      )
    };
    let outcome = async {
      let mut guard = self.txn.lease().map_err(store_pl)?;
      let start_ts = guard.start_ts();
      if !staged_li.is_empty() {
        let sender = NotifySender {
          node_id: self.engine.node_id_wire(),
          core_id: u32::try_from(self.engine.cluster.core_id.get()).unwrap_or(u32::MAX),
          pid,
        };
        let notification_li: Vec<&Notification> = staged_li.iter().collect();
        let staged = {
          let mut writer = TxnNotifyWriter::new(&mut guard);
          stage_commit(
            &mut writer,
            org_id,
            db_id,
            start_ts,
            sender,
            &notification_li,
          )
          .map_err(|err| {
            writer
              .take_error()
              .map_or_else(|| pl_diag(Box::new(err.diag())), store_pl)
          })
        };
        if let Err(err) = staged {
          let _ = guard.rollback().await;
          return Err(err);
        }
      }
      let gin_op_li = self.gin_pending.borrow_mut().take();
      let gin_applied = !gin_op_li.is_empty();
      if !gin_op_li.is_empty()
        && let Err(err) = self
          .apply_live_gin_in(&mut guard, org_id, db_id, gin_op_li)
          .await
      {
        let _ = guard.rollback().await;
        self.gin_pending.borrow_mut().clear();
        self.hnsw_pending.borrow_mut().clear();
        self.fk_ref_cache.borrow_mut().clear();
        return Err(err);
      }
      let hnsw_stage = {
        let pending = self.hnsw_pending.borrow();
        if pending.is_empty() {
          Ok(())
        } else {
          pending.stage_intent_li(&mut guard, org_id, db_id, start_ts)
        }
      };
      if let Err(err) = hnsw_stage {
        let _ = guard.rollback().await;
        self.gin_pending.borrow_mut().clear();
        self.hnsw_pending.borrow_mut().clear();
        return Err(store_pl(err));
      }
      if let Err(diag) = self
        .live_table_locks()
        .guard_commit(&mut guard, self.budget)
        .await
      {
        let _ = guard.rollback().await;
        self.gin_pending.borrow_mut().clear();
        self.hnsw_pending.borrow_mut().clear();
        self.fk_ref_cache.borrow_mut().clear();
        return Err(pl_diag(diag));
      }
      for (table_id, fence) in self.index_overlay.borrow().base_fences() {
        guard.clear_schema_fence(table_id);
        guard.set_schema_fence(fence);
      }
      match guard.commit().await {
        Ok(outcome) => Ok((outcome, start_ts, gin_applied)),
        Err(err) => {
          self.gin_pending.borrow_mut().clear();
          self.hnsw_pending.borrow_mut().clear();
          self.fk_ref_cache.borrow_mut().clear();
          Err(store_pl(err))
        }
      }
    }
    .await;
    let (outcome, start_ts, gin_applied) = match outcome {
      Ok(value) => value,
      Err(err) => {
        self.release_live_table_locks().await;
        return Err(err);
      }
    };
    let type_change = self.index_overlay.borrow().has_type_change();
    let published_overlay = publish_index_overlay_in(&self.engine, &self.index_overlay);
    commit_plugin_state(&self.engine, &mut self.plugin_txn.borrow_mut());
    self.savepoint_li.borrow_mut().clear();
    self.clear_session_savepoints();
    let ddl_changed = self.ddl_changed.replace(false);
    if type_change {
      converge_type_change(&self.engine, org_id, db_id, outcome.commit_ts, self.budget).await;
    }
    self.release_live_table_locks().await;
    if published_overlay || ddl_changed {
      let catalog = self.reload_catalog().map_err(pl_diag)?;
      self.refresh_catalog(catalog);
    }
    {
      let auth = self.auth.borrow();
      self
        .engine
        .record_txn_usage(&outcome.usage, &auth, outcome.commit_ts);
    }
    if gin_applied {
      self.engine.tier2.gin_note_applied(outcome.commit_ts);
    }
    // Graph nodes live outside the transaction, so they reach the index only
    // after the durable commit. A flush failure must not skip the session
    // close-out below: advisory locks and notifications belong to the
    // committed transaction and are released first, then the error surfaces.
    let hnsw_usage = {
      let auth = self.auth.borrow();
      HnswUsageCtx {
        org_id: OrgId::new(auth.tenant_id.get()),
        db_id: DatabaseId::new(auth.db_id.get()),
      }
    };
    let flush_res = flush_hnsw(
      self.engine.as_ref(),
      &self.hnsw_pending,
      hnsw_usage,
      Some(start_ts),
      self.budget,
    )
    .await;
    self.release_live_advisory(org_id, db_id).await;
    if !staged_li.is_empty() {
      self
        .engine
        .tier2
        .deliver_from(pid, org_id, db_id, &staged_li);
    }
    self.guc_update_li.borrow_mut().retain(|w| !w.is_local);
    self.fk_ref_cache.borrow_mut().clear();
    AfterTriggerState::clear_all(&self.after_trigger).await;
    self.txn_ended.set(true);
    self.reopen_txn().await?;
    flush_res.map_err(|err| PlError::raise("XX000", err.message.to_string()))
  }

  /// Rolls the live transaction back and opens a fresh one.
  pub(crate) async fn rollback_live_txn(&mut self) -> PlResult<()> {
    let kv_res = {
      let mut guard = self.txn.lease().map_err(store_pl)?;
      guard.rollback().await.map_err(store_pl)
    };
    self.gin_pending.borrow_mut().clear();
    self.hnsw_pending.borrow_mut().clear();
    self.fk_ref_cache.borrow_mut().clear();
    {
      let mut effect = self.effect.borrow_mut();
      effect.notify_li.clear();
      effect.sleep_sec = 0.0;
    }
    self.guc_update_li.borrow_mut().retain(|w| !w.is_local);
    let (org_id, db_id) = {
      let auth = self.auth.borrow();
      (
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
      )
    };
    self.release_live_table_locks().await;
    self.release_live_advisory(org_id, db_id).await;
    self.savepoint_li.borrow_mut().clear();
    self.clear_session_savepoints();
    self.index_overlay.borrow_mut().truncate(0);
    let (scope, undo_li) = {
      let mut state = self.plugin_txn.borrow_mut();
      (state.scope(), state.take_all())
    };
    if !undo_li.is_empty() {
      revert_plugin_undo_mem(&self.engine, scope, undo_li);
    }
    {
      let mut reg = self.engine.plugin.reg.borrow_mut();
      self
        .engine
        .plugin
        .host
        .unload_scope_if_idle(scope, &mut reg);
    }
    AfterTriggerState::clear_all(&self.after_trigger).await;
    self.ddl_changed.set(false);
    let catalog = self.reload_catalog().map_err(pl_diag)?;
    self.refresh_catalog(catalog);
    self.txn_ended.set(true);
    kv_res?;
    self.reopen_txn().await
  }

  /// Replaces the live transaction with a fresh one after `COMMIT`/`ROLLBACK`.
  pub(crate) async fn reopen_txn(&mut self) -> PlResult<()> {
    let fresh = self
      .begin_txn()
      .await
      .map_err(|err| PlError::raise("XX000", err.message.clone()))?;
    let mut guard = self.txn.lease().map_err(store_pl)?;
    *guard = fresh;
    Ok(())
  }

  async fn begin_txn(&self) -> PgResult<SqlTxn<B>> {
    let cfg = SqlTxnCfg::new()
      .with_keyspace_id(self.engine.store.keyspace.id())
      .with_budget(self.budget)
      .with_lock_wait_ms(self.lock_timeout_ms)
      .with_isolation(self.isolation)
      .with_rc_check_ts(self.engine.runtime.enable_rc_check_ts);
    let mut txn = SqlTxn::begin(self.engine.backend.clone(), cfg)
      .await
      .map_err(store_diag)?;
    self.engine.attach_schema_validator(&mut txn);
    Ok(txn)
  }

  async fn apply_live_gin_in(
    &self,
    txn: &mut SqlTxn<B>,
    org_id: anydb_base::OrgId,
    db_id: anydb_base::DatabaseId,
    op_li: Vec<GinOp>,
  ) -> PlResult<()> {
    let ts = txn.start_ts();
    let ctx = GinWriteCtx {
      org_id,
      db_id,
      tso_ms: tso_physical_ms(ts),
      budget: self.budget,
    };
    let mut store = KvGinStore::new(txn);
    let alloc = GinDocAllocator::new(&self.engine.catalog.auto_id);
    self
      .engine
      .tier2
      .gin_apply_op_li(&mut store, &alloc, ctx, op_li)
      .await
      .map_err(|err| PlError::raise(err.sqlstate(), err.to_string()))
  }

  async fn release_live_table_locks(&self) {
    // The transaction has ended. Preserve its outcome; ordinary statement
    // entry retries any holder rows still pending durable release.
    if let Err(diag) = self
      .live_table_locks()
      .release(TimeoutBudget::empty())
      .await
    {
      log::warn!("routine table lock release failed: {}", diag.message);
    }
  }

  async fn release_live_advisory(&self, org_id: anydb_base::OrgId, db_id: anydb_base::DatabaseId) {
    if let Err(err) = self
      .engine
      .cluster
      .advisory
      .release_transaction(
        org_id.get(),
        db_id.get(),
        u64::try_from(self.backend_pid.max(0)).unwrap_or(0),
        TimeoutBudget::empty(),
      )
      .await
    {
      log::warn!("routine advisory lock release failed: {err}");
    }
    self.engine.cluster.lock_wake.signal();
  }
}

fn store_pl(err: anydb_store::Error) -> PlError {
  PlError::raise(err.sqlstate(), err.to_string())
}

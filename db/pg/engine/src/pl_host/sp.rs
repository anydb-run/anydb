//! Transaction and savepoint control for the live routine host.

use core::mem::take;

use anydb_base::TimeoutBudget;
use anydb_fts::TiKvGinStore;
use anydb_kv::KvClient;
use anydb_pg_proto::PgResult;
use anydb_pg_server::notify::{
  Notification, NotifySender, encode_notification_tagged, notify_log_key,
};
use anydb_plpgsql::{Error as PlError, Result as PlResult};
use anydb_store::{SqlTxn, SqlTxnCfg};

use super::host::{EmbedRoutineHost, sp_mark::SpMark};
use crate::{
  sql::{
    dml_host::{clear_hnsw_intent_li, flush_hnsw},
    exec_bridge::store_diag,
    util::unix_now_ms,
  },
  tier2::{GinDocAllocator, GinOp, GinWriteCtx},
};

impl<B: KvClient> EmbedRoutineHost<B> {
  /// Opens a real transaction savepoint plus its staging counterparts.
  pub(crate) async fn push_live_sp(&mut self) -> PlResult<()> {
    let name = format!("pl_sp_{}", self.next_sp_id);
    self.next_sp_id = self.next_sp_id.saturating_add(1);
    {
      let mut guard = self.txn.lock().await;
      guard.savepoint(&name).map_err(store_pl)?;
    }
    self.gin_pending.borrow_mut().savepoint(&name);
    self.hnsw_pending.borrow_mut().savepoint(&name);
    self.savepoint_li.push(SpMark {
      name,
      notice_len: self.notice_li.len(),
    });
    Ok(())
  }

  /// Releases the innermost savepoint, keeping its effects.
  pub(crate) async fn release_live_sp(&mut self) -> PlResult<()> {
    let Some(mark) = self.savepoint_li.pop() else {
      return Ok(());
    };
    {
      let mut guard = self.txn.lock().await;
      guard.release_savepoint(&mark.name).map_err(store_pl)?;
    }
    self.gin_pending.borrow_mut().release(&mark.name);
    self.hnsw_pending.borrow_mut().release(&mark.name);
    Ok(())
  }

  /// Rolls the innermost savepoint back, discarding every staged effect.
  pub(crate) async fn rollback_live_sp(&mut self) -> PlResult<()> {
    let Some(mark) = self.savepoint_li.pop() else {
      return Ok(());
    };
    {
      let mut guard = self.txn.lock().await;
      guard
        .rollback_to_savepoint(&mark.name)
        .await
        .map_err(store_pl)?;
    }
    self.gin_pending.borrow_mut().rollback_to(&mark.name);
    self.hnsw_pending.borrow_mut().rollback_to(&mark.name);
    self.notice_li.truncate(mark.notice_len);
    Ok(())
  }

  /// Commits the live transaction and opens a fresh one for later statements.
  pub(crate) async fn commit_live_txn(&mut self) -> PlResult<()> {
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
    let outcome = {
      let mut guard = self.txn.lock().await;
      let start_ts = guard.start_ts();
      for (seq, notification) in staged_li.iter().enumerate() {
        let key = notify_log_key(
          self.auth.tenant_id,
          self.auth.db_id,
          start_ts,
          u64::try_from(seq).unwrap_or(0),
        );
        let sender = NotifySender {
          node_id: self.engine.node_id_wire(),
          core_id: u32::try_from(self.engine.cluster.core_id.get()).unwrap_or(u32::MAX),
          pid,
        };
        if let Err(err) = guard.put(&key, &encode_notification_tagged(sender, notification)) {
          let _ = guard.rollback().await;
          return Err(store_pl(err));
        }
      }
      let gin_op_li = self.gin_pending.borrow_mut().take();
      let gin_applied = !gin_op_li.is_empty();
      if !gin_op_li.is_empty()
        && let Err(err) = self.apply_live_gin_in(&mut guard, gin_op_li).await
      {
        let _ = guard.rollback().await;
        self.gin_pending.borrow_mut().clear();
        self.hnsw_pending.borrow_mut().clear();
        return Err(PlError::raise("XX000", err));
      }
      let hnsw_stage = {
        let pending = self.hnsw_pending.borrow();
        if pending.is_empty() {
          Ok(Vec::new())
        } else {
          pending.stage_intent_li(&mut guard, self.auth.tenant_id, self.auth.db_id, start_ts)
        }
      };
      let hnsw_intent_key_li = match hnsw_stage {
        Ok(key_li) => key_li,
        Err(err) => {
          let _ = guard.rollback().await;
          self.gin_pending.borrow_mut().clear();
          self.hnsw_pending.borrow_mut().clear();
          return Err(store_pl(err));
        }
      };
      match guard.commit().await {
        Ok(outcome) => (outcome, hnsw_intent_key_li, gin_applied),
        Err(err) => {
          self.gin_pending.borrow_mut().clear();
          self.hnsw_pending.borrow_mut().clear();
          return Err(store_pl(err));
        }
      }
    };
    let (outcome, hnsw_intent_key_li, gin_applied) = outcome;
    if gin_applied {
      self.engine.tier2.gin_note_applied(outcome.commit_ts);
    }
    // Graph nodes live outside the transaction, so they reach the index only
    // after the durable commit. A flush failure must not skip the session
    // close-out below: advisory locks and notifications belong to the
    // committed transaction and are released first, then the error surfaces.
    let flush_res = flush_hnsw(self.engine.as_ref(), &self.hnsw_pending, self.budget).await;
    if flush_res.is_ok()
      && !hnsw_intent_key_li.is_empty()
      && let Err(err) =
        clear_hnsw_intent_li(self.engine.as_ref(), &hnsw_intent_key_li, self.budget).await
    {
      log::warn!(
        "hnsw intent cleanup failed, recovery will replay it: {}",
        err.message
      );
    }
    self.release_live_advisory().await;
    if !staged_li.is_empty() {
      self
        .engine
        .tier2
        .deliver_from(pid, self.auth.tenant_id, self.auth.db_id, &staged_li);
    }
    self.guc_update_li.borrow_mut().retain(|w| !w.is_local);
    self.savepoint_li.clear();
    self.txn_ended = true;
    self.reopen_txn().await?;
    flush_res.map_err(|err| PlError::raise("XX000", err.message.to_string()))
  }

  /// Rolls the live transaction back and opens a fresh one.
  pub(crate) async fn rollback_live_txn(&mut self) -> PlResult<()> {
    {
      let mut guard = self.txn.lock().await;
      guard.rollback().await.map_err(store_pl)?;
    }
    self.gin_pending.borrow_mut().clear();
    self.hnsw_pending.borrow_mut().clear();
    {
      let mut effect = self.effect.borrow_mut();
      effect.notify_li.clear();
      effect.sleep_sec = 0.0;
    }
    self.guc_update_li.borrow_mut().retain(|w| !w.is_local);
    self.release_live_advisory().await;
    self.savepoint_li.clear();
    self.txn_ended = true;
    self.reopen_txn().await
  }

  /// Replaces the live transaction with a fresh one after `COMMIT`/`ROLLBACK`.
  pub(crate) async fn reopen_txn(&mut self) -> PlResult<()> {
    let fresh = self
      .begin_txn()
      .await
      .map_err(|err| PlError::raise("XX000", err.message.clone()))?;
    let mut guard = self.txn.lock().await;
    *guard = fresh;
    Ok(())
  }

  async fn begin_txn(&self) -> PgResult<SqlTxn<B>> {
    let cfg = SqlTxnCfg::new()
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

  async fn apply_live_gin_in(&self, txn: &mut SqlTxn<B>, op_li: Vec<GinOp>) -> Result<(), String> {
    let ctx = GinWriteCtx {
      tenant_id: self.auth.tenant_id,
      db_id: self.auth.db_id,
      now_ms: unix_now_ms(),
      budget: self.budget,
    };
    let mut store = TiKvGinStore::new(txn);
    let alloc = GinDocAllocator::new(&self.engine.catalog.auto_id);
    self
      .engine
      .tier2
      .gin_apply_op_li(&mut store, &alloc, ctx, op_li)
      .await
  }

  async fn release_live_advisory(&self) {
    let _ = self
      .engine
      .cluster
      .advisory
      .release_transaction(
        self.auth.tenant_id.get(),
        self.auth.db_id.get(),
        u64::try_from(self.backend_pid.max(0)).unwrap_or(0),
        TimeoutBudget::empty(),
      )
      .await;
    self.engine.cluster.lock_wake.signal();
  }
}

fn store_pl(err: anydb_store::Error) -> PlError {
  PlError::raise(err.sqlstate(), err.to_string())
}

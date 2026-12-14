//! Session-level `COPY` execution.
//!
//! `COPY FROM STDIN` rows are decoded incrementally by the session and handed
//! to one `InsertExec`, so statement-level triggers fire once for the whole
//! stream. `COPY TO STDOUT` keeps its scan cursor in the session and pulls one
//! record per request; the autocommit transaction opened by the statement ends
//! only once the cursor is drained.

use core::cell::Cell;

use anydb_exec::DataRow;
use anydb_kv::KvClient;

use super::{prelude::*, *};
use crate::sql::dml_host::run_copy_from;

impl<B: KvClient> EmbedSqlSession<B> {
  /// Inserts every decoded row of one `COPY FROM STDIN` stream.
  pub(super) async fn copy_in_execute(
    &mut self,
    payload: &CopyInPayload,
    row_li: Vec<DataRow>,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<u64> {
    if row_li.is_empty() {
      return Ok(0);
    }
    let owns_txn = self.txn.shared.is_none();
    if owns_txn {
      let txn = self
        .begin_txn_with(timeout, self.default_isolation_level())
        .await?;
      self.txn.shared = Some(Rc::new(Mutex::new(txn)));
    }
    let catalog = pinned(|| self.catalog_snapshot(timeout)).await?;
    let Some(txn_rc) = self.txn.shared.clone() else {
      return Err(internal("COPY transaction was not started"));
    };
    let (overlay_empty, txn_start_ts) = {
      let guard = txn_rc.lock().await;
      (
        guard.overlay().is_none_or(|overlay| overlay.is_empty()),
        guard.stmt_read_ts(),
      )
    };
    let effect = Rc::new(RefCell::new(EvalEffect::default()));
    effect
      .borrow_mut()
      .set_time_zone_name(&self.effective_time_zone());
    let guc_update_li = Rc::new(RefCell::new(Vec::new()));
    let result = {
      let bridge = BridgeCtx {
        engine: self.engine.as_ref(),
        engine_rc: Rc::clone(&self.engine),
        auth: &self.identity.auth,
        auth_clone: self.identity.auth.clone(),
        login_role_name: self.identity.login_auth.role_name.as_str(),
        bypass_rls: self.identity.bypass_rls,
        txn: Rc::clone(&txn_rc),
        overlay_empty,
        explicit_txn: self.txn.explicit,
        txn_start_ts,
        stmt_now_micro: self.env.stmt_now_micro,
        gin_pending: Rc::clone(&self.txn.gin_pending),
        hnsw_pending: Rc::clone(&self.txn.hnsw_pending),
        sequence: Rc::clone(&self.sequence),
        gin_pushdown_ok: false,
        catalog: Some(catalog),
        transition_table_map: None,
        guc: &self.guc.map,
        guc_update_li: Rc::clone(&guc_update_li),
        budget: timeout,
        lock_timeout_ms: self.effective_timeout().lock_ms,
        abort,
        backend_pid: self.backend_pid(),
        pending_sql_cpu_us: 0,
        usage_snapshot: OnceCell::new(),
        effect,
        stale_schema: Cell::new(false),
        listening_channel_li: self.engine.tier2.listening_channel_li(
          self.env.tier2_id,
          self.identity.auth.tenant_id,
          self.identity.auth.db_id,
        ),
        tier2_id: self.env.tier2_id,
      };
      run_copy_from(&bridge, payload, row_li).await
    };
    if !owns_txn {
      return result;
    }
    match result {
      Ok(cnt) => {
        let Some(txn_rc) = self.txn.shared.as_ref().map(Rc::clone) else {
          return Ok(cnt);
        };
        let dirty = !self.txn.notify_buf.is_empty()
          || !self.txn.gin_pending.borrow().is_empty()
          || !self.txn.hnsw_pending.borrow().is_empty();
        let pristine = !dirty && txn_rc.lock().await.is_autocommit_read_pristine();
        if !pristine && let Err(err) = pinned(|| self.commit_txn(txn_rc, timeout)).await {
          self.txn.shared = None;
          self.gin_discard();
          self.txn.notify_buf.rollback();
          return Err(err);
        }
        self.txn.shared = None;
        self.release_xact_advisory().await;
        if !self.txn.notify_buf.is_empty() {
          let committed = self.txn.notify_buf.commit();
          self.engine.tier2.deliver_from(
            u32::try_from(self.backend_pid()).unwrap_or(0),
            self.identity.auth.tenant_id,
            self.identity.auth.db_id,
            &committed,
          );
        }
        Ok(cnt)
      }
      Err(err) => {
        if let Some(txn_rc) = self.txn.shared.take() {
          let _ = txn_rc.lock().await.rollback().await;
        }
        self.gin_discard();
        self.txn.notify_buf.rollback();
        self.release_xact_advisory().await;
        Err(err)
      }
    }
  }

  /// Completes the active `COPY TO STDOUT` cursor and commits its transaction.
  pub(super) async fn finish_copy_out(&mut self, budget: TimeoutBudget) -> PgResult<()> {
    let Some(stream) = self.output.copy_out_stream.take() else {
      return Ok(());
    };
    let owns_txn = stream.owns_txn;
    drop(stream);
    if !owns_txn {
      return Ok(());
    }
    if let Some(txn_rc) = self.txn.shared.as_ref().map(Rc::clone) {
      let dirty = !self.txn.notify_buf.is_empty()
        || !self.txn.gin_pending.borrow().is_empty()
        || !self.txn.hnsw_pending.borrow().is_empty();
      let pristine = !dirty && txn_rc.lock().await.is_autocommit_read_pristine();
      if !pristine && let Err(err) = pinned(|| self.commit_txn(txn_rc, budget)).await {
        self.txn.shared = None;
        self.gin_discard();
        self.txn.notify_buf.rollback();
        return Err(err);
      }
      self.txn.shared = None;
    }
    self.release_xact_advisory().await;
    if !self.txn.notify_buf.is_empty() {
      let committed = self.txn.notify_buf.commit();
      self.engine.tier2.deliver_from(
        u32::try_from(self.backend_pid()).unwrap_or(0),
        self.identity.auth.tenant_id,
        self.identity.auth.db_id,
        &committed,
      );
    }
    Ok(())
  }

  /// Discards an abandoned `COPY TO STDOUT` cursor before a new statement.
  ///
  /// A client may stop pulling the stream and issue another command; the open
  /// scan cursor and the autocommit transaction it owns must not outlive it.
  pub(super) async fn reap_copy_out(&mut self, budget: TimeoutBudget) {
    if self.output.copy_out_stream.is_some() {
      self.discard_copy_out(budget).await;
    }
  }

  /// Drops an interrupted `COPY TO STDOUT` cursor and rolls its transaction back.
  pub(super) async fn discard_copy_out(&mut self, budget: TimeoutBudget) {
    let owns_txn = self
      .output
      .copy_out_stream
      .take()
      .is_some_and(|stream| stream.owns_txn);
    if !owns_txn {
      return;
    }
    if let Some(txn_rc) = self.txn.shared.take() {
      let _ = txn_rc.lock().await.rollback().await;
    }
    self.gin_discard();
    self.txn.notify_buf.rollback();
    if let Err(rollback_err) = self.rollback_plugin_txn(budget).await {
      log::warn!("plugin transaction finalisation failed: {rollback_err:?}");
    }
    self.release_xact_advisory().await;
  }
}

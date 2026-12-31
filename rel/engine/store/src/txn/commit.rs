//! Transaction commit, rollback, split-domain coordination and DDL implicit commit.

use core::cell::Cell;
use std::mem::take;

use anydb_base::{hlc_to_tso_u64, now_instant, tso_to_hlc_u64};
use anydb_spi_kv::{KvErr, KvStore, KvTxn};
use anydb_tuple::KeyBuf;
use hio_exec::cold_stack;
use ihash::{HashSet, HashSetExt};

use super::{
  SqlTxn,
  commit_util::{CommitAttemptGuard, commit_error},
  types::{SqlTxnCfg, TsoClock, TxnDdlPolicy, TxnLifecycle, TxnOutcome},
};
use crate::error::{Error, Result, undetermined_err};

impl<B: KvStore> SqlTxn<B> {
  /// Applies the pre-DDL half of an implicit-commit policy.
  ///
  /// PostgreSQL keeps the transaction open. MariaDB and Oracle commit the
  /// pending work before executing the DDL statement, then start a fresh
  /// transaction so the DDL write and [`Self::ddl_post_commit`] have a live
  /// handle. The committed outcome is returned so the caller can publish the
  /// buffered notifications and billing delta.
  pub async fn ddl_pre_commit(&mut self, policy: TxnDdlPolicy) -> Result<Option<TxnOutcome>> {
    if !policy.implicit_commit() {
      return Ok(None);
    }
    self.sync_undetermined();
    match self.lifecycle {
      TxnLifecycle::Failed => return Err(Error::InFailedTransaction),
      TxnLifecycle::Undetermined => return Err(undetermined_err()),
      TxnLifecycle::Idle => {
        self.restart().await?;
        return Ok(None);
      }
      TxnLifecycle::Active | TxnLifecycle::Staged { .. } => {}
    }
    let outcome = self.commit().await?;
    self.restart().await?;
    Ok(Some(outcome))
  }

  /// Applies the post-DDL half of an implicit-commit policy.
  ///
  /// The DDL statement has already written its catalog changes, so a second
  /// commit publishes them immediately instead of waiting for the session. An
  /// idle transaction is a no-op. The committed outcome is returned so the
  /// caller can publish its notifications and billing delta.
  pub async fn ddl_post_commit(&mut self, policy: TxnDdlPolicy) -> Result<Option<TxnOutcome>> {
    if !policy.implicit_commit() {
      return Ok(None);
    }
    self.sync_undetermined();
    match self.lifecycle {
      TxnLifecycle::Failed => Err(Error::InFailedTransaction),
      TxnLifecycle::Undetermined => Err(undetermined_err()),
      TxnLifecycle::Idle => Ok(None),
      TxnLifecycle::Active | TxnLifecycle::Staged { .. } => self.commit().await.map(Some),
    }
  }

  /// Lazily pin an independent control-plane snapshot only for split backends.
  /// The SQL transaction remains the sole owner of the savepoint log.
  pub async fn open_system_snapshot(&mut self, backend: &B) -> Result<()>
  where
    B: Clone,
  {
    self.guard()?;
    if self.system.is_none() {
      let cfg = SqlTxnCfg::new()
        .with_budget(self.budget)
        .with_isolation(self.isolation)
        .with_lock_wait_ms(self.lock_wait_ms)
        .with_rc_check_ts(self.enable_rc_check_ts)
        .with_txn_source(self.txn_source)
        .with_owner(self.owner);
      let mut system = Self::begin(backend.clone(), cfg).await?;
      if let Err(err) = system.pin_autocommit_snapshot().await {
        let _ = system.rollback().await;
        return Err(err);
      }
      self.system = Some(Box::new(system));
    } else if let Some(system) = &mut self.system
      && !system.has_stmt_snapshot()
    {
      system.begin_stmt_snapshot().await?;
    }
    Ok(())
  }

  pub(crate) fn system_view(&mut self) -> &mut Self {
    match self.system {
      Some(ref mut system) => system,
      None => self,
    }
  }

  /// Point-reads a batch of raw system-table keys through the active system view.
  pub async fn batch_get_system_raw(&mut self, key_li: &[Vec<u8>]) -> Result<Vec<Option<Vec<u8>>>> {
    self.system_view().batch_get(key_li).await
  }

  /// Commits exactly one write domain. In a split deployment the other
  /// snapshot is validated and released before the writer can become durable.
  pub async fn commit(&mut self) -> Result<TxnOutcome> {
    self.commit_observed(&Cell::new(false)).await
  }

  /// Notify an enclosing request only if cancellation drops a submitted
  /// storage commit before its reply. A cancelled preflight does not signal.
  pub async fn commit_observed(&mut self, cancelled: &Cell<bool>) -> Result<TxnOutcome> {
    self.sync_undetermined();
    if self.system.is_some() && self.lifecycle == TxnLifecycle::Active {
      return self.commit_split(cancelled).await;
    }
    self.commit_one(cancelled).await
  }

  async fn take_split_reader(&mut self) -> Result<(B::Txn, Option<B::Txn>)> {
    self.guard()?;
    // Its rollback must never release a lock protecting a pending write
    // on the other backend, or discard mutations staged behind the overlay.
    if self.has_write() || self.has_locks() {
      return Err(Error::Unsupported(
        "cannot release a locked or writable split snapshot",
      ));
    }
    self.validate_ssi_snapshot_proof().await?;
    self.validate_commit_fences(self.start_ts()).await?;
    self.validate_schema_fence_li().await?;
    let Some(txn) = self.txn.take() else {
      return Err(Error::NotActive);
    };
    self.stmt_ts = None;
    let stmt_txn = self.stmt_txn.take();
    Ok((txn, stmt_txn))
  }

  async fn commit_split(&mut self, cancelled: &Cell<bool>) -> Result<TxnOutcome> {
    let system = self.system.as_deref_mut().ok_or(Error::NotActive)?;
    let system_writes = system.has_write();
    let reader = if system_writes { &mut *self } else { system };
    let read_res = reader.take_split_reader().await;
    // Fail both domains on preflight errors. After detach only a full abort is safe.
    self.lifecycle = TxnLifecycle::Failed;
    let (read_txn, read_stmt_txn) = read_res?;
    let read_rb = read_txn.rollback().await;
    if let Some(stmt_tx) = read_stmt_txn {
      let _ = stmt_tx.rollback().await;
    }
    read_rb?;
    if system_writes {
      // Keep the original backend bound for a later implicit DDL restart.
      let writer = self.system.as_deref_mut().ok_or(Error::NotActive)?;
      writer.end_stmt_snapshot().await;
      let outcome = writer.commit_one(cancelled).await?;
      if let Some(mut system) = self.system.take() {
        system.clear_local().await;
      }
      return Ok(self.finish_committed(outcome.commit_ts).await);
    }
    if let Some(mut system) = self.system.take() {
      system.clear_local().await;
    }
    self.lifecycle = TxnLifecycle::Active;
    self.commit_one(cancelled).await
  }

  async fn commit_one(&mut self, cancelled: &Cell<bool>) -> Result<TxnOutcome> {
    match self.lifecycle {
      TxnLifecycle::Idle => return Err(Error::NotActive),
      TxnLifecycle::Failed => return Err(Error::InFailedTransaction),
      TxnLifecycle::Undetermined => return Err(undetermined_err()),
      TxnLifecycle::Active => {
        if let Some(outcome) = self.stage_before_commit().await? {
          return Ok(outcome);
        }
      }
      TxnLifecycle::Staged { ssi_done } => {
        if let Some(outcome) = self.resume_staged_before_commit(ssi_done).await? {
          return Ok(outcome);
        }
      }
    }
    self.commit_staged(cancelled).await
  }

  /// Validates the read set and stages every local write.
  ///
  /// Returns a finished outcome for a read-only transaction, or `None` when the
  /// caller must still commit the staged mutations.
  async fn stage_before_commit(&mut self) -> Result<Option<TxnOutcome>> {
    self.check_deadline()?;
    let start_ts = self.start_ts();
    if let Err(err) = self.validate_ssi_snapshot_proof().await {
      self.lifecycle = TxnLifecycle::Failed;
      return Err(err);
    }
    if let Err(err) = self.validate_commit_fences(start_ts).await {
      self.lifecycle = TxnLifecycle::Failed;
      return Err(err);
    }
    let written_li = self.collect_staged_written_li();
    let write_n = match self.stage_overlay() {
      Ok(cnt) => cnt,
      Err(err) => {
        self.lifecycle = TxnLifecycle::Failed;
        return Err(err);
      }
    };
    let has_flushed = self.is_flushed();
    let has_kv_write = self.write_ref().is_some_and(|state| state.has_kv_write);
    if write_n == 0 && !has_flushed && !has_kv_write {
      return Ok(Some(self.finish_read_only(start_ts).await?));
    }
    let has_epoch_writes = self
      .write_ref()
      .is_some_and(|state| !state.epoch_write_li.is_empty());
    // Handoff succeeded: keep the transaction out of `Active` and never fall
    // back to `finish_read_only` even if a later await is cancelled.
    self.lifecycle = TxnLifecycle::Staged {
      ssi_done: !self.isolation.is_serializable() && !has_epoch_writes,
    };
    self.finish_ssi_staging(&written_li).await?;
    Ok(None)
  }

  /// Resumes a commit whose overlay writes were already staged into KV.
  async fn resume_staged_before_commit(&mut self, ssi_done: bool) -> Result<Option<TxnOutcome>> {
    if let Some(commit_ts) = self.commit_ts {
      return Ok(Some(self.finish_committed(commit_ts).await));
    }
    if self.txn.is_none() {
      self.lifecycle = TxnLifecycle::Undetermined;
      return Err(undetermined_err());
    }
    self.check_deadline()?;
    let start_ts = self.start_ts();
    if let Err(err) = self.validate_ssi_snapshot_proof().await {
      self.lifecycle = TxnLifecycle::Failed;
      return Err(err);
    }
    if !ssi_done {
      if let Err(err) = self.validate_commit_fences(start_ts).await {
        self.lifecycle = TxnLifecycle::Failed;
        return Err(err);
      }
      let written_li = self.collect_staged_written_li();
      self.finish_ssi_staging(&written_li).await?;
    }
    Ok(None)
  }

  /// Collects every written or flushed key that must stay out of read-set locks.
  fn collect_staged_written_li(&self) -> HashSet<KeyBuf> {
    if !self.isolation.is_serializable() {
      return HashSet::new();
    }
    let Some(state) = self.write_ref() else {
      return HashSet::new();
    };
    let mut out: HashSet<KeyBuf> = state.overlay.keys().cloned().collect();
    out.extend(state.staged_key_li.iter().cloned());
    out.extend(state.flushed.keys().cloned());
    out
  }

  /// Stages epoch writes and serializable read-set locks after overlay handoff.
  async fn finish_ssi_staging(&mut self, written_li: &HashSet<KeyBuf>) -> Result<()> {
    if let Err(err) = self.stage_ssi_write().await {
      self.lifecycle = TxnLifecycle::Failed;
      return Err(err);
    }
    if self.isolation.is_serializable()
      && let Err(err) = self.lock_read_set(written_li).await
    {
      self.lifecycle = TxnLifecycle::Failed;
      return Err(err);
    }
    self.lifecycle = TxnLifecycle::Staged { ssi_done: true };
    Ok(())
  }

  /// Drives `KvTxn::commit` while guarding against cancelled commit attempts.
  async fn commit_staged(&mut self, cancelled: &Cell<bool>) -> Result<TxnOutcome> {
    self.end_stmt_snapshot().await;
    if let Err(err) = self.validate_staged_fences(self.start_ts()).await {
      self.lifecycle = TxnLifecycle::Failed;
      if let Some(txn) = self.txn.take() {
        let _ = txn.rollback().await;
      }
      return Err(err);
    }
    let deadline = match self.budget.effective_deadline_checked() {
      Ok(deadline) => deadline,
      Err(err) => {
        self.lifecycle = TxnLifecycle::Failed;
        return Err(err.into());
      }
    };
    let Some(txn) = self.txn.take() else {
      self.lifecycle = TxnLifecycle::Undetermined;
      return Err(undetermined_err());
    };
    let mut guard = CommitAttemptGuard::arm(&mut self.lifecycle, cancelled);
    let result = cold_stack(txn.commit(self.shard_fences.write_li(), deadline)).await;
    guard.disarm();
    drop(guard);
    match result {
      Ok(outcome) => {
        let commit_ts = hlc_to_tso_u64(outcome.commit_ts)?;
        self.commit_ts = Some(commit_ts);
        Ok(self.finish_committed(commit_ts).await)
      }
      Err(err) => {
        if matches!(
          err,
          KvErr::Undetermined | KvErr::Unavailable(_) | KvErr::Internal(_)
        ) {
          self.lifecycle = TxnLifecycle::Undetermined;
        } else {
          self.lifecycle = TxnLifecycle::Failed;
        }
        Err(commit_error(err))
      }
    }
  }

  /// Finishes a transaction that wrote nothing.
  async fn finish_read_only(&mut self, start_ts: u64) -> Result<TxnOutcome> {
    if let Err(err) = self.validate_schema_fence_li().await {
      self.lifecycle = TxnLifecycle::Failed;
      if let Some(txn) = self.txn.take() {
        let _ = txn.rollback().await;
      }
      self.end_stmt_snapshot().await;
      return Err(err);
    }
    if let Some(txn) = self.txn.take() {
      self.lifecycle = TxnLifecycle::Failed;
      if let Err(err) = txn.rollback().await {
        self.end_stmt_snapshot().await;
        return Err(err.into());
      }
    }
    Ok(self.finish_committed(start_ts).await)
  }

  /// Drains notices and usage, clears local state, and returns the session to idle.
  async fn finish_committed(&mut self, commit_ts: u64) -> TxnOutcome {
    let notice_li = take(&mut self.notice_li);
    let usage = self.take_usage();
    self.clear_local().await;
    self.lifecycle = TxnLifecycle::Idle;
    TxnOutcome {
      commit_ts,
      notice_li,
      usage,
    }
  }

  /// Rolls the transaction back and releases every held lock immediately.
  pub async fn rollback(&mut self) -> Result<()> {
    self.sync_undetermined();
    if matches!(
      self.lifecycle,
      TxnLifecycle::Active | TxnLifecycle::Staged { .. }
    ) {
      self.lifecycle = TxnLifecycle::Failed;
    }
    let system_err = match self.system.take() {
      Some(mut system) => {
        let txn_err = match system.txn.take() {
          Some(txn) => txn.rollback().await.err(),
          None => None,
        };
        system.end_stmt_snapshot().await;
        txn_err
      }
      None => None,
    };
    if self.lifecycle == TxnLifecycle::Idle {
      self.clear_local().await;
      return system_err.map_or(Ok(()), |err| Err(err.into()));
    }
    if self.lifecycle == TxnLifecycle::Undetermined {
      self.clear_local().await;
      self.lifecycle = TxnLifecycle::Idle;
      return Err(undetermined_err());
    }
    if self.commit_ts.is_some() {
      self.clear_local().await;
      self.lifecycle = TxnLifecycle::Idle;
      return Err(Error::Kv(KvErr::Unavailable(
        "transaction is already committed".into(),
      )));
    }
    let txn_res = match self.txn.take() {
      Some(txn) => txn.rollback().await,
      None => Ok(()),
    };
    self.end_stmt_snapshot().await;
    txn_res?;
    if let Some(err) = system_err {
      return Err(err.into());
    }
    self.clear_local().await;
    self.lifecycle = TxnLifecycle::Idle;
    Ok(())
  }

  /// Restarts a fresh transaction after an implicit commit.
  async fn restart(&mut self) -> Result<()> {
    self.clear_local().await;
    if let Some(old_txn) = self.txn.take() {
      let _ = old_txn.rollback().await;
    }
    let deadline = self.budget.effective_deadline_checked()?;
    let mut txn = self.backend.begin(deadline).await?;
    txn.set_txn_source(self.txn_source & 0xFF);
    let raw_ts = match hlc_to_tso_u64(txn.start_ts()) {
      Ok(ts) => ts,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err.into());
      }
    };
    let override_ts = self.snapshot_ts.filter(|&ts| ts != 0);
    let effective_ts = override_ts.unwrap_or(raw_ts);
    self.txn = Some(txn);
    self.start_ts = effective_ts;
    self.read_hlc = override_ts.map(tso_to_hlc_u64);
    self.commit_ts = None;
    self.clock = TsoClock::new(effective_ts, now_instant());
    self.lifecycle = TxnLifecycle::Active;
    self.depth = 0;
    Ok(())
  }
}

//! Transaction and savepoint control for the live routine host.

use std::fmt;

use anydb_plpgsql::{Error as PlError, Result as PlResult};

use super::host::{EmbedRoutineHost, SpMark};

impl EmbedRoutineHost {
  /// Opens a real transaction savepoint plus its staging counterparts.
  pub(crate) async fn push_live_sp(&mut self) -> PlResult<()> {
    let name = format!("pl_sp_{}", self.next_sp_id);
    self.next_sp_id = self.next_sp_id.saturating_add(1);
    {
      let mut guard = self.txn.lock().await;
      guard.savepoint(&name).map_err(store_pl)?;
    }
    self.gin_pending.borrow_mut().savepoint(&name);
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
    self.notice_li.truncate(mark.notice_len);
    Ok(())
  }

  /// Commits the live transaction and opens a fresh one for later statements.
  pub(crate) async fn commit_live_txn(&mut self) -> PlResult<()> {
    {
      let mut guard = self.txn.lock().await;
      guard.commit().await.map_err(store_pl)?;
    }
    self.gin_pending.borrow_mut().clear();
    self.savepoint_li.clear();
    self.txn_commit = true;
    self.txn_rollback = false;
    self.reopen_txn().await
  }

  /// Rolls the live transaction back and opens a fresh one.
  pub(crate) async fn rollback_live_txn(&mut self) -> PlResult<()> {
    {
      let mut guard = self.txn.lock().await;
      guard.rollback().await.map_err(store_pl)?;
    }
    self.gin_pending.borrow_mut().clear();
    self.savepoint_li.clear();
    self.txn_commit = false;
    self.txn_rollback = true;
    self.reopen_txn().await
  }
}

fn store_pl(err: impl fmt::Display) -> PlError {
  PlError::raise("XX000", err.to_string())
}

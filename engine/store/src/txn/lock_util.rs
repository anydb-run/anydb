//! Shared guards and helpers for pessimistic lock requests.
//!
//! One request restores the base transaction budget after a bounded lock wait
//! and must never leak a primary key that the request neither completed nor
//! recorded as locked, even when the caller drops the future mid-await.

use std::time::{Duration, Instant};

use anydb_base::{LockStrength, TimeoutBudget};
use anydb_kv::{KvBackend, KvError, TiKvTxn};

use crate::error::Error;

/// Whether a lock strength uses a TiKV 9 shared lock.
#[inline]
pub(super) const fn is_shared(strength: LockStrength) -> bool {
  matches!(strength, LockStrength::Share | LockStrength::KeyShare)
}

/// Maps a failed lock acquisition onto its SQLSTATE-bearing error.
pub(super) fn lock_error(err: KvError) -> Error {
  match err {
    KvError::KeyLocked(_) => Error::LockUnavailable("row is locked by another transaction"),
    other => Error::from(other),
  }
}

/// Restores the base transaction budget even if an awaited lock wait is cancelled.
pub(super) struct LockBudgetGuard<'a> {
  /// Transaction whose budget the guard swapped.
  pub(super) txn: &'a mut TiKvTxn<KvBackend>,
  saved: TimeoutBudget,
  armed: bool,
}

impl<'a> LockBudgetGuard<'a> {
  /// Arms the per-statement lock deadline when the transaction has none.
  pub(super) fn arm(
    txn: &'a mut TiKvTxn<KvBackend>,
    saved: TimeoutBudget,
    lock_wait_ms: u64,
  ) -> Self {
    let armed = if saved.lock_deadline.is_none() && lock_wait_ms != 0 {
      let wait_deadline = Instant::now().checked_add(Duration::from_millis(lock_wait_ms));
      txn.set_budget(saved.with_lock_deadline(wait_deadline));
      true
    } else {
      false
    };
    Self { txn, saved, armed }
  }
}

impl Drop for LockBudgetGuard<'_> {
  fn drop(&mut self) {
    if self.armed {
      self.txn.set_budget(self.saved);
    }
  }
}

/// Clears a primary key that a failed or cancelled lock request never locked.
///
/// The transaction installs its primary before the first pessimistic request,
/// but the server may reject that request or never observe it. Leaving the
/// primary on an unowned key would make a later `ROLLBACK TO SAVEPOINT` believe
/// it still holds an outer lock, so the guard refreshes the primary on unwind
/// unless the request completed and recorded its key as locked.
pub(super) struct PrimaryGuard<'a> {
  /// Transaction whose primary the guard may clear.
  pub(super) txn: &'a mut TiKvTxn<KvBackend>,
  armed: bool,
}

impl<'a> PrimaryGuard<'a> {
  /// Ensures `first` is the primary and arms cleanup when none existed before.
  pub(super) fn arm(txn: &'a mut TiKvTxn<KvBackend>, first: &[u8]) -> Self {
    let armed = txn.state().primary.is_none();
    txn.ensure_primary(first);
    Self { txn, armed }
  }

  /// Keeps the primary installed by a request that completed.
  pub(super) fn disarm(&mut self) {
    self.armed = false;
  }
}

impl Drop for PrimaryGuard<'_> {
  fn drop(&mut self) {
    if self.armed {
      // A completed request recorded its key as locked, so this only drops a
      // primary that the aborted request left unowned.
      self.txn.refresh_primary();
    }
  }
}

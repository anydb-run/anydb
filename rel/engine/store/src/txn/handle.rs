//! Single-owner transaction handle that lends short mutable leases.
//!
//! The owner carries the unique lifecycle authority (`commit`, `rollback`) and
//! lends shared [`SqlTxnHandle`] references that borrow the transaction only
//! for the duration of one statement. A [`RefCell`] slot rejects overlapping
//! borrows with [`Error::TxnBusy`] instead of blocking, and closing the slot
//! on commit or rollback makes every later lease fail with [`Error::TxnClosed`].

use std::{
  cell::{Cell, RefCell, RefMut},
  ops::{Deref, DerefMut},
  rc::Rc,
};

use anydb_spi_kv::KvStore;

use super::{SqlTxn, types::TxnOutcome};
use crate::error::{Error, Result};

/// Borrows the live transaction from `slot` or reports why it is unavailable.
fn borrow_slot<B: KvStore>(slot: &RefCell<Option<SqlTxn<B>>>) -> Result<SqlTxnLease<'_, B>> {
  let guard = slot.try_borrow_mut().map_err(|_| Error::TxnBusy)?;
  let inner = RefMut::filter_map(guard, Option::as_mut).map_err(|_| Error::TxnClosed)?;
  Ok(SqlTxnLease { inner })
}

/// Unique lifecycle owner of one SQL transaction.
///
/// Cloning is deliberately unavailable: only the owner can commit or roll
/// back, while callers that need to run statements hold a [`SqlTxnHandle`].
pub struct SqlTxnOwner<B: KvStore> {
  slot: Rc<RefCell<Option<SqlTxn<B>>>>,
}

impl<B: KvStore> SqlTxnOwner<B> {
  /// Wraps a started transaction in a unique owner.
  pub fn new(txn: SqlTxn<B>) -> Self {
    Self {
      slot: Rc::new(RefCell::new(Some(txn))),
    }
  }

  /// Creates another shared handle to the same transaction slot.
  pub fn handle(&self) -> SqlTxnHandle<B> {
    SqlTxnHandle {
      slot: Rc::clone(&self.slot),
    }
  }

  /// Borrows the transaction for one scoped operation.
  pub fn lease(&self) -> Result<SqlTxnLease<'_, B>> {
    borrow_slot(&self.slot)
  }

  /// Takes the transaction out of the shared slot, closing every handle.
  pub fn into_inner(self) -> Result<SqlTxn<B>> {
    let mut slot = self.slot.try_borrow_mut().map_err(|_| Error::TxnBusy)?;
    slot.take().ok_or(Error::TxnClosed)
  }

  /// Commits the owned transaction and closes every shared handle.
  pub async fn commit(self) -> Result<TxnOutcome> {
    let mut txn = self.into_inner()?;
    txn.commit().await
  }

  /// Commits the owned transaction while forwarding cancellation observations.
  pub async fn commit_observed(self, cancelled: &Cell<bool>) -> Result<TxnOutcome> {
    let mut txn = self.into_inner()?;
    txn.commit_observed(cancelled).await
  }

  /// Rolls the owned transaction back and closes every shared handle.
  pub async fn rollback(self) -> Result<()> {
    let mut txn = self.into_inner()?;
    txn.rollback().await
  }
}

/// Shared handle that lends the transaction without owning its lifecycle.
pub struct SqlTxnHandle<B: KvStore> {
  slot: Rc<RefCell<Option<SqlTxn<B>>>>,
}

impl<B: KvStore> Clone for SqlTxnHandle<B> {
  fn clone(&self) -> Self {
    Self {
      slot: Rc::clone(&self.slot),
    }
  }
}

impl<B: KvStore> SqlTxnHandle<B> {
  /// Borrows the transaction for one scoped operation.
  pub fn lease(&self) -> Result<SqlTxnLease<'_, B>> {
    borrow_slot(&self.slot)
  }
}

/// Exclusive mutable borrow of one transaction for a single statement scope.
pub struct SqlTxnLease<'a, B: KvStore> {
  inner: RefMut<'a, SqlTxn<B>>,
}

impl<B: KvStore> Deref for SqlTxnLease<'_, B> {
  type Target = SqlTxn<B>;

  fn deref(&self) -> &Self::Target {
    &self.inner
  }
}

impl<B: KvStore> DerefMut for SqlTxnLease<'_, B> {
  fn deref_mut(&mut self) -> &mut Self::Target {
    &mut self.inner
  }
}

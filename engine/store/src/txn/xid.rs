//! Per-transaction durable 32-bit write transaction-id binding.
//!
//! Each write transaction lazily claims exactly one normal identifier
//! (`>= FIRST_NORMAL_TXID`) from its database domain's [`TxIdAllocator`] before
//! the first row write, then reuses that cached value for every row and
//! `RETURNING xmin` expression in the same transaction. Callers that never
//! allocate an identifier fail loudly with [`Error::MissingWriteXid`] instead
//! of truncating `start_ts`.

use std::rc::Rc;

use anydb_catalog::{FIRST_NORMAL_TXID, TxIdAllocator};
use anydb_kv::KvClient;

use super::SqlTxn;
use crate::error::{Error, Result};

impl<B: KvClient> SqlTxn<B> {
  /// Binds this transaction to one database domain's durable write-xid allocator.
  #[inline]
  pub fn attach_txid_allocator(&mut self, alloc: Rc<TxIdAllocator<B>>) {
    self.txid_alloc = Some(alloc);
  }

  /// Explicitly assigns a pre-allocated normal write transaction id (`>= 3`).
  ///
  /// Rejects PostgreSQL reserved identifiers `0..=2`.
  #[inline]
  pub fn set_write_xid(&mut self, xid: u32) -> Result<()> {
    if xid < FIRST_NORMAL_TXID {
      return Err(Error::ReservedWriteXid { xid });
    }
    self.write_xid = Some(xid);
    Ok(())
  }

  /// Returns the cached write transaction id, if one has already been allocated.
  #[inline]
  pub const fn write_xid_opt(&self) -> Option<u32> {
    self.write_xid
  }

  /// Returns the allocated write transaction id or fails without timestamp fallback.
  #[inline]
  pub fn write_xid(&self) -> Result<u32> {
    self.write_xid.ok_or(Error::MissingWriteXid)
  }

  /// Lazily allocates and caches one durable write transaction id for this transaction.
  ///
  /// Repeated calls within the same transaction return the cached value with
  /// zero control-plane RPCs.
  pub async fn ensure_write_xid(&mut self) -> Result<u32> {
    if let Some(xid) = self.write_xid {
      return Ok(xid);
    }
    let Some(alloc) = self.txid_alloc.as_ref().map(Rc::clone) else {
      return Err(Error::MissingWriteXid);
    };
    let budget = self.budget;
    // Box the cold refill path so every DML state machine keeps a shallow future type.
    let xid = Box::pin(alloc.alloc_with_budget(budget)).await?;
    if xid < FIRST_NORMAL_TXID {
      return Err(Error::ReservedWriteXid { xid });
    }
    self.write_xid = Some(xid);
    Ok(xid)
  }
}

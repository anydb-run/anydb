//! Per-transaction 64-bit write transaction-id binding derived from the TSO.
//!
//! Each write transaction reuses its 64-bit `start_ts` TSO (clamped to
//! `>= FIRST_NORMAL_TXID`) or an explicit caller-assigned 64-bit `xid` for
//! every row trailer and `RETURNING xmin` expression in the same transaction,
//! eliminating any extra control-plane `SYS_AUTOID` CAS RPC per write.

use anydb_catalog::FIRST_NORMAL_TXID;
use anydb_spi_kv::KvStore;

use super::SqlTxn;
use crate::error::{Error, Result};

impl<B: KvStore> SqlTxn<B> {
  /// Explicitly assigns a pre-allocated normal 64-bit write transaction id (`>= 3`).
  ///
  /// Rejects PostgreSQL reserved identifiers `0..=2`.
  #[inline]
  pub fn set_write_xid(&mut self, xid: u64) -> Result<()> {
    if xid < FIRST_NORMAL_TXID {
      return Err(Error::ReservedWriteXid { xid });
    }
    self.write_xid = Some(xid);
    Ok(())
  }

  /// Returns the transaction's 64-bit write transaction id.
  ///
  /// Uses an explicit `set_write_xid` override when present, or derives it
  /// directly from `start_ts` without issuing an extra allocator RPC.
  #[inline]
  pub fn write_xid(&self) -> Result<u64> {
    if let Some(xid) = self.write_xid {
      return Ok(xid);
    }
    if self.start_ts == 0 {
      return Err(Error::MissingWriteXid);
    }
    Ok(self.start_ts.max(FIRST_NORMAL_TXID))
  }

  /// Caches and returns the 64-bit write transaction id for this transaction.
  #[inline]
  pub async fn ensure_write_xid(&mut self) -> Result<u64> {
    let xid = self.write_xid()?;
    self.write_xid = Some(xid);
    Ok(xid)
  }
}

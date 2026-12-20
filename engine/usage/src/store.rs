//! Persistence boundary for encoded usage rows.
//!
//! Every method is scoped to one keyspace because TiKV API v2 forbids a
//! distributed transaction across keyspaces. Node-owned ledger rows include
//! `(node_id, boot_epoch)` in their keys, so writes are pure blind overwrites
//! with zero reads, zero cross-node conflicts, and naturally idempotent retries.

use core::future::Future;

use anydb_base::{KeyRange, TimeoutBudget};
use hio_sync::AbortToken;

use crate::{
  bucket::{UsageRow, UsageTarget},
  error::Result,
  sink::default_boot_epoch,
};

/// Reads and writes encoded usage rows of one keyspace at a time.
pub trait UsageStore {
  /// Returns an ordered boot epoch used to isolate rows written by one node
  /// process from earlier incarnations of the same node.
  fn writer_epoch(&self) -> impl Future<Output = Result<u64>> {
    async { default_boot_epoch() }
  }

  /// Blind-overwrites encoded rows of exactly one keyspace in large batches.
  ///
  /// Retrying the same batch must be idempotent without performing read-modify-write.
  fn write_target(
    &self,
    target: UsageTarget,
    row_li: &[UsageRow],
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> impl Future<Output = Result<()>>;

  /// Scans one half-open key range inside one keyspace.
  fn scan_range(
    &self,
    target: UsageTarget,
    range: &KeyRange,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> impl Future<Output = Result<Vec<UsageRow>>>;

  /// Deletes one half-open key range inside one keyspace.
  fn delete_range(
    &self,
    target: UsageTarget,
    range: &KeyRange,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> impl Future<Output = Result<()>>;
}

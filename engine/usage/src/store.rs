//! Persistence boundary for encoded raw usage rows.

use core::future::Future;

use anydb_base::{KeyRange, TimeoutBudget};
use hio_sync::AbortToken;

use crate::{
  bucket::UsageRow,
  bucket::UsageTarget,
  error::Result,
  sink::default_boot_epoch,
};

/// Reads and writes encoded usage rows of one keyspace at a time.
pub trait UsageStore {
  /// Returns an ordered boot epoch isolating one node process incarnation.
  fn writer_epoch(&self) -> impl Future<Output = Result<u64>> {
    async { default_boot_epoch() }
  }

  /// Blind-overwrites encoded rows of exactly one keyspace in bounded batches.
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

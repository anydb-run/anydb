//! Worker-core raw usage aggregation table backed by the shared bounded delta table.

use anydb_base::{DatabaseId, OrgId, RawUsageDelta, UserId};
use ihash::HashMap;

use super::hash_usage_bucket_key;
use crate::table::{BoundedDeltaTable, UsageDelta};

/// Default entry threshold triggering an early batch handoff.
pub const LOCAL_USAGE_FLUSH_THRESHOLD: usize = 4_096;
/// Hard cap on distinct keys retained on one worker core during an outage.
pub const LOCAL_USAGE_HARD_CAP: usize = 65_536;

/// Aggregation key: organization, database, session user and UTC hour bucket.
pub type LocalUsageKey = (OrgId, DatabaseId, UserId, u64);

/// Worker-local raw usage map transferred via `mem::take`.
pub type LocalUsageBatch = HashMap<LocalUsageKey, RawUsageDelta>;

impl UsageDelta for RawUsageDelta {
  #[inline]
  fn is_zero(&self) -> bool {
    RawUsageDelta::is_zero(*self)
  }

  #[inline]
  fn add(&mut self, other: Self) {
    RawUsageDelta::add(self, other);
  }
}

/// Single-core, lock-free raw usage aggregation table over contiguous flat slots.
pub struct LocalUsageMap {
  table: BoundedDeltaTable<LocalUsageKey, RawUsageDelta>,
}

impl Default for LocalUsageMap {
  fn default() -> Self {
    Self::new()
  }
}

impl LocalUsageMap {
  /// Builds an empty table with default flush and memory-cap thresholds.
  #[must_use]
  pub fn new() -> Self {
    Self::with_limits(LOCAL_USAGE_FLUSH_THRESHOLD, LOCAL_USAGE_HARD_CAP)
  }

  /// Builds an empty table with explicit flush and hard-cap limits.
  #[must_use]
  pub fn with_limits(flush_threshold: usize, hard_cap: usize) -> Self {
    Self {
      table: BoundedDeltaTable::with_limits(flush_threshold, hard_cap, hash_usage_bucket_key),
    }
  }

  /// Number of distinct non-zero buckets currently buffered.
  #[inline]
  #[must_use]
  pub const fn len(&self) -> usize {
    self.table.len()
  }

  /// Whether no usage delta is buffered.
  #[inline]
  #[must_use]
  pub const fn is_empty(&self) -> bool {
    self.table.is_empty()
  }

  /// Entry threshold that should trigger a batch handoff.
  #[inline]
  #[must_use]
  pub const fn flush_threshold(&self) -> usize {
    self.table.flush_threshold()
  }

  /// Hard cap on distinct buckets retained during an outage.
  #[inline]
  #[must_use]
  pub const fn hard_cap(&self) -> usize {
    self.table.hard_cap()
  }

  /// Number of new keys dropped after the hard cap was reached.
  #[inline]
  #[must_use]
  pub const fn dropped_cnt(&self) -> u64 {
    self.table.dropped_cnt()
  }

  /// Folds one raw delta into `(org, db, user, hour)`.
  ///
  /// Returns `false` when a new key exceeds the hard cap and was dropped.
  pub fn record(
    &mut self,
    org: OrgId,
    db: DatabaseId,
    user: UserId,
    hour: u64,
    delta: RawUsageDelta,
  ) -> bool {
    self.table.record((org, db, user, hour), delta)
  }

  /// Swaps out all non-zero accumulated entries into a transferable batch in `O(n)`.
  #[inline]
  #[must_use]
  pub fn take_batch(&mut self) -> LocalUsageBatch {
    self.table.take_batch()
  }

  /// Merges a rejected batch back without growing past the hard cap,
  /// returning the number of distinct entries dropped at capacity.
  pub fn restore_batch(&mut self, batch: LocalUsageBatch) -> usize {
    self.table.restore_batch(batch)
  }
}

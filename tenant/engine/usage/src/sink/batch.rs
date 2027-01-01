//! Unified raw usage batch with incremental dirty emission.

use anydb_base::{DatabaseId, OrgId, RawUsageDelta, UserId};
use ihash::HashSet;

use super::LocalUsageBatch;
use crate::{
  Result,
  table::{HourKey, HourlyDeltaTable},
};

/// High-water ceiling for pending billing buckets before backpressure.
pub const BILLING_HIGH_WATER_CAP: usize = 524_288;
/// Pending bucket count that triggers a post-flush epoch rotation.
pub const BILLING_ROTATE_CAP: usize = 1_048_576;
/// Hard capacity ceiling protecting the collector from unbounded growth.
pub const BILLING_HARD_CAP: usize = 2_097_152;

/// Bucket identity inside a [`UnifiedUsageBatch`].
pub type UsageBucketKey = (OrgId, DatabaseId, UserId, u64);

impl HourKey for UsageBucketKey {
  #[inline]
  fn hour(&self) -> u64 {
    self.3
  }
}

/// Unified cumulative raw usage batch with one boot epoch.
pub struct UnifiedUsageBatch {
  table: HourlyDeltaTable<UsageBucketKey, RawUsageDelta>,
}

impl Default for UnifiedUsageBatch {
  fn default() -> Self {
    Self::new()
  }
}

impl UnifiedUsageBatch {
  /// Creates an empty batch with production capacity ceilings.
  #[must_use]
  pub fn new() -> Self {
    Self::with_limits(BILLING_HIGH_WATER_CAP, BILLING_ROTATE_CAP, BILLING_HARD_CAP)
  }

  /// Creates an empty batch with explicit high-water and rotation caps.
  #[must_use]
  pub fn with_caps(high_water_cap: usize, rotate_cap: usize) -> Self {
    Self::with_limits(high_water_cap, rotate_cap, high_water_cap.max(rotate_cap))
  }

  /// Creates an empty batch with explicit water, rotation and hard caps.
  #[must_use]
  pub fn with_limits(high_water_cap: usize, rotate_cap: usize, hard_cap: usize) -> Self {
    Self {
      table: HourlyDeltaTable::with_limits(high_water_cap, rotate_cap, hard_cap),
    }
  }

  /// Folds one raw delta into `key` and marks it dirty.
  ///
  /// Returns `false` when a new key exceeds the hard capacity ceiling.
  pub fn record(&mut self, key: UsageBucketKey, delta: RawUsageDelta) -> bool {
    self.table.record(key, delta)
  }

  /// Number of cumulative pending buckets.
  #[inline]
  #[must_use]
  pub fn len(&self) -> usize {
    self.table.len()
  }

  /// Whether no cumulative bucket is pending.
  #[inline]
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.table.is_empty()
  }

  /// Number of buckets awaiting a flush write.
  #[inline]
  #[must_use]
  pub fn dirty_cnt(&self) -> usize {
    self.table.dirty_cnt()
  }

  /// Whether every dirty bucket has been flushed clean.
  #[inline]
  #[must_use]
  pub fn is_clean(&self) -> bool {
    self.table.is_clean()
  }

  /// Whether pending or dirty buckets reached the high-water ceiling.
  #[inline]
  #[must_use]
  pub fn high_water(&self) -> bool {
    self.table.high_water()
  }

  /// Whether this batch reached its rotation threshold.
  #[inline]
  #[must_use]
  pub fn needs_rotate(&self) -> bool {
    self.table.needs_rotate()
  }

  /// Hard capacity ceiling of the batch.
  #[inline]
  #[must_use]
  pub const fn hard_cap(&self) -> usize {
    self.table.hard_cap()
  }

  /// Reads the cumulative delta of one bucket.
  #[inline]
  #[must_use]
  pub fn get(&self, key: UsageBucketKey) -> Option<RawUsageDelta> {
    self.table.get(key)
  }

  /// A blind overwrite for a subject must also include its unchanged users
  /// or databases. Visit only in memory, and only on the collector.
  pub(super) fn visit_clean(
    &self,
    hours: HashSet<u64>,
    visit: impl FnMut(UsageBucketKey, RawUsageDelta),
  ) {
    self.table.visit_clean(hours, visit);
  }

  /// Snapshots every dirty bucket in insertion order, failing closed on missing pending state.
  pub fn try_snapshot_dirty_li(&self) -> Result<Vec<(UsageBucketKey, RawUsageDelta)>> {
    self.table.snapshot_dirty_li()
  }

  /// Clears persisted dirty keys after `write_target` succeeds.
  pub fn clear_dirty_li(&mut self, written_li: &[(UsageBucketKey, RawUsageDelta)]) {
    self.table.clear_dirty_li(written_li);
  }

  /// Drops every cumulative bucket only when no dirty key remains.
  pub fn clear_if_clean(&mut self) -> bool {
    self.table.clear_if_clean()
  }

  /// Evicts already-flushed buckets whose hour is older than `cutoff_hour`.
  ///
  /// Dirty buckets are always retained so an in-flight write cannot lose its
  /// unflushed cumulative value.
  pub fn evict_clean_before(&mut self, cutoff_hour: u64) -> usize {
    self.table.evict_clean_before(cutoff_hour)
  }

  /// Merges a worker-local batch, returning how many new keys were dropped.
  pub fn merge_local(&mut self, batch: LocalUsageBatch) -> usize {
    self.table.merge(batch)
  }
}

//! Independent worker-local and collector-local metadata usage buffers.

use anydb_base::{DatabaseId, MetaUsageDelta, OrgId};
use ihash::HashMap;

use crate::{
  Result,
  table::{BoundedDeltaTable, HourKey, HourlyDeltaTable, UsageDelta},
};

/// Default metadata entry threshold triggering an early worker handoff.
pub const LOCAL_META_FLUSH_THRESHOLD: usize = 1_024;
/// Hard cap on distinct metadata buckets retained on one worker core.
pub const LOCAL_META_HARD_CAP: usize = 16_384;
/// High-water ceiling for pending metadata buckets before backpressure.
pub const META_HIGH_WATER_CAP: usize = 65_536;
/// Pending metadata bucket count that triggers a post-flush epoch rotation.
pub const META_ROTATE_CAP: usize = 131_072;
/// Hard capacity ceiling protecting the collector metadata batch.
pub const META_HARD_CAP: usize = 262_144;

/// Metadata aggregation key: organization, database and UTC hour bucket.
pub type LocalMetaUsageKey = (OrgId, DatabaseId, u64);

impl HourKey for LocalMetaUsageKey {
  #[inline]
  fn hour(&self) -> u64 {
    self.2
  }
}

/// Worker-local metadata usage map transferred via `mem::take`.
pub type LocalMetaUsageBatch = HashMap<LocalMetaUsageKey, MetaUsageDelta>;

#[inline]
fn hash_meta_bucket_key(key: LocalMetaUsageKey) -> u64 {
  let mut buf = [0_u8; 24];
  buf[..8].copy_from_slice(&key.0.get().to_be_bytes());
  buf[8..16].copy_from_slice(&key.1.get().to_be_bytes());
  buf[16..24].copy_from_slice(&key.2.to_be_bytes());
  ihash::hash64(&buf)
}

impl UsageDelta for MetaUsageDelta {
  #[inline]
  fn is_zero(&self) -> bool {
    MetaUsageDelta::is_zero(*self)
  }

  #[inline]
  fn add(&mut self, other: Self) {
    MetaUsageDelta::add(self, other);
  }
}

/// Single-core, lock-free metadata usage aggregation table over contiguous flat slots.
pub struct LocalMetaUsageMap {
  table: BoundedDeltaTable<LocalMetaUsageKey, MetaUsageDelta>,
}

impl Default for LocalMetaUsageMap {
  fn default() -> Self {
    Self::new()
  }
}

impl LocalMetaUsageMap {
  /// Builds an empty table with default metadata thresholds.
  #[must_use]
  pub fn new() -> Self {
    Self::with_limits(LOCAL_META_FLUSH_THRESHOLD, LOCAL_META_HARD_CAP)
  }

  /// Builds an empty table with explicit flush and hard-cap limits.
  #[must_use]
  pub fn with_limits(flush_threshold: usize, hard_cap: usize) -> Self {
    Self {
      table: BoundedDeltaTable::with_limits(flush_threshold, hard_cap, hash_meta_bucket_key),
    }
  }

  /// Number of distinct non-zero metadata buckets currently buffered.
  #[inline]
  #[must_use]
  pub const fn len(&self) -> usize {
    self.table.len()
  }

  /// Whether no metadata delta is buffered.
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

  /// Hard cap on distinct metadata buckets retained during an outage.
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

  /// Folds one metadata delta into `(org, db, hour)`.
  ///
  /// Returns `false` when a new key exceeds the hard cap and was dropped.
  pub fn record(&mut self, org: OrgId, db: DatabaseId, hour: u64, delta: MetaUsageDelta) -> bool {
    self.table.record((org, db, hour), delta)
  }

  /// Swaps out all non-zero accumulated metadata entries into a transferable batch in O(n).
  #[inline]
  #[must_use]
  pub fn take_batch(&mut self) -> LocalMetaUsageBatch {
    self.table.take_batch()
  }

  /// Merges a rejected metadata batch back without growing past the hard cap,
  /// returning the number of distinct entries dropped at capacity.
  pub fn restore_batch(&mut self, batch: LocalMetaUsageBatch) -> usize {
    self.table.restore_batch(batch)
  }
}

/// Collector-local cumulative metadata batch with dirty tracking.
pub struct UnifiedMetaUsageBatch {
  table: HourlyDeltaTable<LocalMetaUsageKey, MetaUsageDelta>,
}

impl Default for UnifiedMetaUsageBatch {
  fn default() -> Self {
    Self::new()
  }
}

impl UnifiedMetaUsageBatch {
  /// Creates an empty metadata batch with production capacity ceilings.
  #[must_use]
  pub fn new() -> Self {
    Self::with_limits(META_HIGH_WATER_CAP, META_ROTATE_CAP, META_HARD_CAP)
  }

  /// Creates an empty metadata batch with explicit high-water and rotation caps.
  #[must_use]
  pub fn with_caps(high_water_cap: usize, rotate_cap: usize) -> Self {
    Self::with_limits(high_water_cap, rotate_cap, high_water_cap.max(rotate_cap))
  }

  /// Creates an empty metadata batch with explicit water, rotation and hard caps.
  #[must_use]
  pub fn with_limits(high_water_cap: usize, rotate_cap: usize, hard_cap: usize) -> Self {
    Self {
      table: HourlyDeltaTable::with_limits(high_water_cap, rotate_cap, hard_cap),
    }
  }

  /// Folds one metadata delta into `key` and marks it dirty.
  pub fn record(&mut self, key: LocalMetaUsageKey, delta: MetaUsageDelta) -> bool {
    self.table.record(key, delta)
  }

  /// Number of cumulative pending metadata buckets.
  #[inline]
  #[must_use]
  pub fn len(&self) -> usize {
    self.table.len()
  }

  /// Whether no cumulative metadata bucket is pending.
  #[inline]
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.table.is_empty()
  }

  /// Number of metadata buckets awaiting a flush write.
  #[inline]
  #[must_use]
  pub fn dirty_cnt(&self) -> usize {
    self.table.dirty_cnt()
  }

  /// Whether every dirty metadata bucket has been flushed clean.
  #[inline]
  #[must_use]
  pub fn is_clean(&self) -> bool {
    self.table.is_clean()
  }

  /// Whether pending or dirty metadata buckets reached the high-water ceiling.
  #[inline]
  #[must_use]
  pub fn high_water(&self) -> bool {
    self.table.high_water()
  }

  /// Whether this metadata batch reached its rotation threshold.
  #[inline]
  #[must_use]
  pub fn needs_rotate(&self) -> bool {
    self.table.needs_rotate()
  }

  /// Hard capacity ceiling of the metadata batch.
  #[inline]
  #[must_use]
  pub const fn hard_cap(&self) -> usize {
    self.table.hard_cap()
  }

  /// Reads the cumulative delta of one metadata bucket.
  #[inline]
  #[must_use]
  pub fn get(&self, key: LocalMetaUsageKey) -> Option<MetaUsageDelta> {
    self.table.get(key)
  }

  /// Snapshots every dirty metadata bucket in insertion order, failing closed on missing pending state.
  pub fn try_snapshot_dirty_li(&self) -> Result<Vec<(LocalMetaUsageKey, MetaUsageDelta)>> {
    self.table.snapshot_dirty_li()
  }

  /// Clears persisted dirty metadata keys after `write_target` succeeds.
  pub fn clear_dirty_li(&mut self, written_li: &[(LocalMetaUsageKey, MetaUsageDelta)]) {
    self.table.clear_dirty_li(written_li);
  }

  /// Drops every cumulative metadata bucket only when no dirty key remains.
  pub fn clear_if_clean(&mut self) -> bool {
    self.table.clear_if_clean()
  }

  /// Evicts already-flushed metadata buckets older than `cutoff_hour`.
  pub fn evict_clean_before(&mut self, cutoff_hour: u64) -> usize {
    self.table.evict_clean_before(cutoff_hour)
  }

  /// Merges a worker-local metadata batch, returning dropped key count.
  pub fn merge_local(&mut self, batch: LocalMetaUsageBatch) -> usize {
    self.table.merge(batch)
  }
}

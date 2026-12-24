//! Independent worker-local and collector-local metadata usage buffers.

use core::mem::take;

use anydb_base::{DatabaseId, MetaUsageDelta, OrgId};
use ihash::{HashMap, HashSet};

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
/// Worker-local metadata usage map transferred via `mem::take`.
pub type LocalMetaUsageBatch = HashMap<LocalMetaUsageKey, MetaUsageDelta>;

/// Single-core, lock-free metadata usage aggregation table.
pub struct LocalMetaUsageMap {
  map: LocalMetaUsageBatch,
  flush_threshold: usize,
  hard_cap: usize,
  dropped_cnt: u64,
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
    let cap = hard_cap.max(1);
    let threshold = flush_threshold.max(1).min(cap);
    Self {
      map: HashMap::default(),
      flush_threshold: threshold,
      hard_cap: cap,
      dropped_cnt: 0,
    }
  }

  /// Number of distinct metadata buckets currently buffered.
  #[inline]
  #[must_use]
  pub fn len(&self) -> usize {
    self.map.len()
  }

  /// Whether no metadata delta is buffered.
  #[inline]
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.map.is_empty()
  }

  /// Entry threshold that should trigger a batch handoff.
  #[inline]
  #[must_use]
  pub const fn flush_threshold(&self) -> usize {
    self.flush_threshold
  }

  /// Hard cap on distinct metadata buckets retained during an outage.
  #[inline]
  #[must_use]
  pub const fn hard_cap(&self) -> usize {
    self.hard_cap
  }

  /// Number of new keys dropped after the hard cap was reached.
  #[inline]
  #[must_use]
  pub const fn dropped_cnt(&self) -> u64 {
    self.dropped_cnt
  }

  /// Folds one metadata delta into `(org, db, hour)`.
  ///
  /// Returns `false` when a new key exceeds the hard cap and was dropped.
  pub fn record(&mut self, org: OrgId, db: DatabaseId, hour: u64, delta: MetaUsageDelta) -> bool {
    if delta.is_zero() {
      return true;
    }
    let key = (org, db, hour);
    if let Some(entry) = self.map.get_mut(&key) {
      entry.add(delta);
      if entry.is_zero() {
        self.map.remove(&key);
      }
      return true;
    }
    if self.map.len() >= self.hard_cap {
      self.dropped_cnt = self.dropped_cnt.saturating_add(1);
      return false;
    }
    self.map.insert(key, delta);
    true
  }

  /// Swaps out the accumulated metadata batch in O(1).
  #[inline]
  #[must_use]
  pub fn take_batch(&mut self) -> LocalMetaUsageBatch {
    take(&mut self.map)
  }

  /// Merges a rejected metadata batch back without growing past the hard cap.
  pub fn restore_batch(&mut self, batch: LocalMetaUsageBatch) {
    for (key, delta) in batch {
      if let Some(entry) = self.map.get_mut(&key) {
        entry.add(delta);
      } else if self.map.len() < self.hard_cap {
        self.map.insert(key, delta);
      } else {
        self.dropped_cnt = self.dropped_cnt.saturating_add(1);
      }
    }
  }
}

/// Collector-local cumulative metadata batch with dirty tracking.
pub struct UnifiedMetaUsageBatch {
  pending: HashMap<LocalMetaUsageKey, MetaUsageDelta>,
  dirty: HashSet<LocalMetaUsageKey>,
  high_water_cap: usize,
  rotate_cap: usize,
  hard_cap: usize,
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
    let high = high_water_cap.max(1);
    let rotate = rotate_cap.max(1);
    let hard = hard_cap.max(high).max(rotate);
    Self {
      pending: HashMap::default(),
      dirty: HashSet::default(),
      high_water_cap: high,
      rotate_cap: rotate,
      hard_cap: hard,
    }
  }

  /// Folds one metadata delta into `key` and marks it dirty.
  pub fn record(&mut self, key: LocalMetaUsageKey, delta: MetaUsageDelta) -> bool {
    if delta.is_zero() {
      return true;
    }
    if let Some(entry) = self.pending.get_mut(&key) {
      entry.add(delta);
      if entry.is_zero() {
        self.pending.remove(&key);
      }
      self.dirty.insert(key);
      return true;
    }
    if self.pending.len() >= self.hard_cap {
      return false;
    }
    self.pending.insert(key, delta);
    self.dirty.insert(key);
    true
  }

  /// Number of cumulative pending metadata buckets.
  #[inline]
  #[must_use]
  pub fn len(&self) -> usize {
    self.pending.len()
  }

  /// Whether no cumulative metadata bucket is pending.
  #[inline]
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.pending.is_empty()
  }

  /// Number of metadata buckets awaiting a flush write.
  #[inline]
  #[must_use]
  pub fn dirty_cnt(&self) -> usize {
    self.dirty.len()
  }

  /// Whether every dirty metadata bucket has been flushed clean.
  #[inline]
  #[must_use]
  pub fn is_clean(&self) -> bool {
    self.dirty.is_empty()
  }

  /// Whether pending or dirty metadata buckets reached the high-water ceiling.
  #[inline]
  #[must_use]
  pub fn high_water(&self) -> bool {
    self.pending.len() >= self.high_water_cap || self.dirty.len() >= self.high_water_cap
  }

  /// Whether this metadata batch reached its rotation threshold.
  #[inline]
  #[must_use]
  pub fn needs_rotate(&self) -> bool {
    self.pending.len() >= self.rotate_cap || self.dirty.len() >= self.rotate_cap
  }

  /// Hard capacity ceiling of the metadata batch.
  #[inline]
  #[must_use]
  pub const fn hard_cap(&self) -> usize {
    self.hard_cap
  }

  /// Reads the cumulative delta of one metadata bucket.
  #[inline]
  #[must_use]
  pub fn get(&self, key: LocalMetaUsageKey) -> Option<MetaUsageDelta> {
    self.pending.get(&key).copied()
  }

  /// Snapshots every dirty metadata bucket in deterministic sorted order without clearing dirty tracking.
  pub(crate) fn snapshot_dirty_li(&self) -> Vec<(LocalMetaUsageKey, MetaUsageDelta)> {
    let mut key_li: Vec<LocalMetaUsageKey> = self.dirty.iter().copied().collect();
    key_li.sort_unstable();
    key_li
      .into_iter()
      .map(|key| (key, self.pending.get(&key).copied().unwrap_or_default()))
      .collect()
  }

  /// Clears persisted dirty metadata keys after `write_target` succeeds.
  pub(crate) fn clear_dirty_li(&mut self, written_li: &[(LocalMetaUsageKey, MetaUsageDelta)]) {
    for (key, _) in written_li {
      self.dirty.remove(key);
    }
  }

  /// Drops every cumulative metadata bucket only when no dirty key remains.
  pub fn clear_if_clean(&mut self) -> bool {
    if !self.dirty.is_empty() {
      return false;
    }
    self.pending.clear();
    self.pending.shrink_to_fit();
    true
  }

  /// Evicts already-flushed metadata buckets older than `cutoff_hour`.
  pub fn evict_clean_before(&mut self, cutoff_hour: u64) -> usize {
    let evict_li: Vec<LocalMetaUsageKey> = self
      .pending
      .keys()
      .filter(|key| key.2 < cutoff_hour && !self.dirty.contains(*key))
      .copied()
      .collect();
    let evicted = evict_li.len();
    for key in evict_li {
      self.pending.remove(&key);
    }
    evicted
  }

  /// Merges a worker-local metadata batch, returning dropped key count.
  pub fn merge_local(&mut self, batch: LocalMetaUsageBatch) -> usize {
    let mut dropped = 0_usize;
    for (key, delta) in batch {
      if !self.record(key, delta) {
        dropped = dropped.saturating_add(1);
      }
    }
    dropped
  }
}

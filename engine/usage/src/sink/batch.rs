//! Unified raw usage batch with `heavy_keeper` hot-bucket tracking and sorted dirty emission.

use anydb_base::{DatabaseId, OrgId, RawUsageDelta, UserId};
use heavy_keeper::HeavyKeeper;
use ihash::{HashMap, HashSet};

use super::LocalUsageBatch;

/// High-water ceiling for pending billing buckets before backpressure.
pub const BILLING_HIGH_WATER_CAP: usize = 524_288;
/// Pending bucket count that triggers a post-flush epoch rotation.
pub const BILLING_ROTATE_CAP: usize = 1_048_576;
/// Hard capacity ceiling protecting the collector from unbounded growth.
pub const BILLING_HARD_CAP: usize = 2_097_152;
const COLLECTOR_HOT_K: usize = 512;

/// Bucket identity inside a [`UnifiedUsageBatch`].
pub type UsageBucketKey = (OrgId, DatabaseId, UserId, u64);

#[inline]
fn hash_bucket_key(key: UsageBucketKey) -> u64 {
  let mut buf = [0_u8; 32];
  buf[..8].copy_from_slice(&key.0.get().to_be_bytes());
  buf[8..16].copy_from_slice(&key.1.get().to_be_bytes());
  buf[16..24].copy_from_slice(&key.2.get().to_be_bytes());
  buf[24..32].copy_from_slice(&key.3.to_be_bytes());
  ihash::hash64(&buf)
}

/// Unified cumulative raw usage batch with one boot epoch and hot-bucket tracking.
pub struct UnifiedUsageBatch {
  pending: HashMap<UsageBucketKey, RawUsageDelta>,
  dirty: HashSet<UsageBucketKey>,
  hot: HeavyKeeper,
  high_water_cap: usize,
  rotate_cap: usize,
  hard_cap: usize,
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
    let high = high_water_cap.max(1);
    let rotate = rotate_cap.max(1);
    let hard = hard_cap.max(high).max(rotate);
    Self {
      pending: HashMap::default(),
      dirty: HashSet::default(),
      hot: HeavyKeeper::with_k(COLLECTOR_HOT_K),
      high_water_cap: high,
      rotate_cap: rotate,
      hard_cap: hard,
    }
  }

  /// Estimated hotness score from `HeavyKeeper` for `key`.
  #[inline]
  #[must_use]
  pub fn hot_bucket_score(&self, key: UsageBucketKey) -> u32 {
    self.hot.estimate_hash(hash_bucket_key(key))
  }

  /// Folds one raw delta into `key` and marks it dirty.
  ///
  /// Returns `false` when a new key exceeds the hard capacity ceiling.
  pub fn record(&mut self, key: UsageBucketKey, delta: RawUsageDelta) -> bool {
    if delta.is_zero() {
      return true;
    }
    let _ = self.hot.record_hash(hash_bucket_key(key));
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

  /// Folds one storage byte delta into `key`.
  pub fn record_storage(&mut self, key: UsageBucketKey, storage_byte_delta: i64) -> bool {
    self.record(key, RawUsageDelta::new(0, 0, storage_byte_delta))
  }

  /// Number of cumulative pending buckets.
  #[inline]
  #[must_use]
  pub fn len(&self) -> usize {
    self.pending.len()
  }

  /// Whether no cumulative bucket is pending.
  #[inline]
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.pending.is_empty()
  }

  /// Number of buckets awaiting a flush write.
  #[inline]
  #[must_use]
  pub fn dirty_cnt(&self) -> usize {
    self.dirty.len()
  }

  /// Whether every dirty bucket has been flushed clean.
  #[inline]
  #[must_use]
  pub fn is_clean(&self) -> bool {
    self.dirty.is_empty()
  }

  /// Whether pending or dirty buckets reached the high-water ceiling.
  #[inline]
  #[must_use]
  pub fn high_water(&self) -> bool {
    self.pending.len() >= self.high_water_cap || self.dirty.len() >= self.high_water_cap
  }

  /// Whether this batch reached its rotation threshold.
  #[inline]
  #[must_use]
  pub fn needs_rotate(&self) -> bool {
    self.pending.len() >= self.rotate_cap || self.dirty.len() >= self.rotate_cap
  }

  /// Hard capacity ceiling of the batch.
  #[inline]
  #[must_use]
  pub const fn hard_cap(&self) -> usize {
    self.hard_cap
  }

  /// Reads the cumulative delta of one bucket.
  #[inline]
  #[must_use]
  pub fn get(&self, key: UsageBucketKey) -> Option<RawUsageDelta> {
    self.pending.get(&key).copied()
  }

  /// Snapshots every dirty bucket in deterministic sorted order without clearing dirty tracking.
  pub(crate) fn snapshot_dirty_li(&self) -> Vec<(UsageBucketKey, RawUsageDelta)> {
    let mut key_li: Vec<UsageBucketKey> = self.dirty.iter().copied().collect();
    key_li.sort_unstable();
    key_li
      .into_iter()
      .map(|key| (key, self.pending.get(&key).copied().unwrap_or_default()))
      .collect()
  }

  /// Clears persisted dirty keys after `write_target` succeeds.
  pub(crate) fn clear_dirty_li(&mut self, written_li: &[(UsageBucketKey, RawUsageDelta)]) {
    for (key, _) in written_li {
      self.dirty.remove(key);
    }
  }

  /// Drops every cumulative bucket only when no dirty key remains.
  pub fn clear_if_clean(&mut self) -> bool {
    if !self.dirty.is_empty() {
      return false;
    }
    self.pending.clear();
    self.pending.shrink_to_fit();
    true
  }

  /// Evicts already-flushed buckets whose hour is older than `cutoff_hour`.
  ///
  /// Dirty buckets are always retained so an in-flight write cannot lose its
  /// unflushed cumulative value.
  pub fn evict_clean_before(&mut self, cutoff_hour: u64) -> usize {
    let evict_li: Vec<UsageBucketKey> = self
      .pending
      .keys()
      .filter(|key| key.3 < cutoff_hour && !self.dirty.contains(*key))
      .copied()
      .collect();
    let evicted = evict_li.len();
    for key in evict_li {
      self.pending.remove(&key);
    }
    evicted
  }

  /// Merges a worker-local batch, returning how many new keys were dropped.
  pub fn merge_local(&mut self, batch: LocalUsageBatch) -> usize {
    let mut dropped = 0_usize;
    for (key, delta) in batch {
      if !self.record(key, delta) {
        dropped = dropped.saturating_add(1);
      }
    }
    dropped
  }
}

//! Worker-core raw usage aggregation map transferred via `mem::take`.

use core::mem::take;

use anydb_base::{DatabaseId, OrgId, RawUsageDelta, UserId};
use ihash::HashMap;

/// Default entry threshold triggering an early batch handoff.
pub const LOCAL_USAGE_FLUSH_THRESHOLD: usize = 4_096;
/// Hard cap on distinct keys retained on one worker core during an outage.
pub const LOCAL_USAGE_HARD_CAP: usize = 65_536;

/// Aggregation key: organization, database, session user and UTC hour bucket.
pub type LocalUsageKey = (OrgId, DatabaseId, UserId, u64);

/// Worker-local raw usage map owned by one core.
pub type LocalUsageBatch = HashMap<LocalUsageKey, RawUsageDelta>;

/// Single-core, lock-free raw usage aggregation table.
pub struct LocalUsageMap {
  map: LocalUsageBatch,
  flush_threshold: usize,
  hard_cap: usize,
  dropped_cnt: u64,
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
    let cap = hard_cap.max(1);
    let threshold = flush_threshold.max(1).min(cap);
    Self {
      map: HashMap::default(),
      flush_threshold: threshold,
      hard_cap: cap,
      dropped_cnt: 0,
    }
  }

  /// Number of distinct buckets currently buffered.
  #[inline]
  #[must_use]
  pub fn len(&self) -> usize {
    self.map.len()
  }

  /// Whether no usage delta is buffered.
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

  /// Hard cap on distinct buckets retained during an outage.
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
    if delta.is_zero() {
      return true;
    }
    let key = (org, db, user, hour);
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

  /// Folds one storage byte delta into `(org, db, user, hour)`.
  pub fn record_storage(
    &mut self,
    org: OrgId,
    db: DatabaseId,
    user: UserId,
    hour: u64,
    storage_byte_delta: i64,
  ) -> bool {
    self.record(
      org,
      db,
      user,
      hour,
      RawUsageDelta::new(0, 0, storage_byte_delta),
    )
  }

  /// Swaps out the accumulated batch in O(1).
  #[inline]
  #[must_use]
  pub fn take_batch(&mut self) -> LocalUsageBatch {
    take(&mut self.map)
  }

  /// Merges a rejected batch back without growing past the hard cap.
  pub fn restore_batch(&mut self, batch: LocalUsageBatch) {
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

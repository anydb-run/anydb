//! Worker-core raw usage aggregation table backed by `flat_ht::FlatGroupTable`
//! and `heavy_keeper::HeavyKeeper` hot-bucket tracking (shared-nothing per-core).

use anydb_base::{DatabaseId, OrgId, RawUsageDelta, UserId};
use flat_ht::FlatGroupTable;
use heavy_keeper::HeavyKeeper;
use ihash::HashMap;

use super::hash_usage_bucket_key;

/// Default entry threshold triggering an early batch handoff.
pub const LOCAL_USAGE_FLUSH_THRESHOLD: usize = 4_096;
/// Hard cap on distinct keys retained on one worker core during an outage.
pub const LOCAL_USAGE_HARD_CAP: usize = 65_536;
/// Hot-bucket top-K tracker size inside each worker-core aggregation table.
const HOT_BUCKET_K: usize = 256;

/// Aggregation key: organization, database, session user and UTC hour bucket.
pub type LocalUsageKey = (OrgId, DatabaseId, UserId, u64);

/// Worker-local raw usage map transferred via `mem::take`.
pub type LocalUsageBatch = HashMap<LocalUsageKey, RawUsageDelta>;

/// Single-core, lock-free raw usage aggregation table over contiguous flat slots.
pub struct LocalUsageMap {
  table: FlatGroupTable,
  slot_li: Vec<(LocalUsageKey, RawUsageDelta)>,
  active_cnt: usize,
  hot: HeavyKeeper,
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
      table: FlatGroupTable::new(threshold.min(256)),
      slot_li: Vec::new(),
      active_cnt: 0,
      hot: HeavyKeeper::with_k(HOT_BUCKET_K),
      flush_threshold: threshold,
      hard_cap: cap,
      dropped_cnt: 0,
    }
  }

  /// Number of distinct non-zero buckets currently buffered.
  #[inline]
  #[must_use]
  pub const fn len(&self) -> usize {
    self.active_cnt
  }

  /// Whether no usage delta is buffered.
  #[inline]
  #[must_use]
  pub const fn is_empty(&self) -> bool {
    self.active_cnt == 0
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

  /// Estimated hotness score from `HeavyKeeper` for `key`.
  #[inline]
  #[must_use]
  pub fn hot_bucket_score(&self, key: LocalUsageKey) -> u32 {
    self.hot.estimate_hash(hash_usage_bucket_key(key))
  }

  fn compact_zero_slots(&mut self) {
    self.slot_li.retain(|(_, delta)| !delta.is_zero());
    self.table.clear();
    for idx in 0..self.slot_li.len() {
      let key = self.slot_li[idx].0;
      let hash = hash_usage_bucket_key(key);
      let slots = &self.slot_li;
      match self
        .table
        .find_or_insert(hash, |gid| slots[gid as usize].0 == key)
      {
        Ok((gid, inserted)) if inserted && gid as usize == idx => {}
        _ => {
          let lost = self.slot_li.len().saturating_sub(idx) as u64;
          self.slot_li.truncate(idx);
          self.dropped_cnt = self.dropped_cnt.saturating_add(lost);
          debug_assert!(false, "compacted usage table reindex invariant violated");
          break;
        }
      }
    }
    self.active_cnt = self.slot_li.len();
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
    let hash = hash_usage_bucket_key(key);
    let _ = self.hot.record_hash(hash);

    if let Some(gid) = self
      .table
      .find(hash, |id| self.slot_li[id as usize].0 == key)
    {
      let entry = &mut self.slot_li[gid as usize].1;
      let was_zero = entry.is_zero();
      entry.add(delta);
      let now_zero = entry.is_zero();
      if was_zero && !now_zero {
        self.active_cnt = self.active_cnt.saturating_add(1);
      } else if !was_zero && now_zero {
        self.active_cnt = self.active_cnt.saturating_sub(1);
      }
      return true;
    }

    if self.active_cnt >= self.hard_cap {
      self.dropped_cnt = self.dropped_cnt.saturating_add(1);
      return false;
    }

    if self.slot_li.len() >= self.hard_cap {
      self.compact_zero_slots();
    }

    let slots = &self.slot_li;
    match self
      .table
      .find_or_insert(hash, |gid| slots[gid as usize].0 == key)
    {
      Ok((gid, inserted)) => {
        if inserted {
          debug_assert_eq!(gid as usize, self.slot_li.len());
          self.slot_li.push((key, delta));
          self.active_cnt = self.active_cnt.saturating_add(1);
        }
        true
      }
      Err(_) => {
        self.dropped_cnt = self.dropped_cnt.saturating_add(1);
        false
      }
    }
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

  /// Swaps out all non-zero accumulated entries into a transferable batch in `O(n)`.
  #[inline]
  #[must_use]
  pub fn take_batch(&mut self) -> LocalUsageBatch {
    let mut batch = LocalUsageBatch::with_capacity_and_hasher(self.active_cnt, Default::default());
    for (key, delta) in self.slot_li.drain(..) {
      if !delta.is_zero() {
        batch.insert(key, delta);
      }
    }
    self.table.clear();
    self.active_cnt = 0;
    batch
  }

  /// Merges a rejected batch back without growing past the hard cap,
  /// returning the number of distinct entries dropped at capacity.
  pub fn restore_batch(&mut self, batch: LocalUsageBatch) -> usize {
    let mut dropped = 0_usize;
    for (key, delta) in batch {
      if !self.record(key.0, key.1, key.2, key.3, delta) {
        dropped = dropped.saturating_add(1);
      }
    }
    dropped
  }
}

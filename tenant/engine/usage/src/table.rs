//! Generic bounded slot-folding aggregation table shared by the worker-local
//! raw and metadata usage maps.

use core::{hash::Hash, mem::replace};
use std::collections::BTreeMap;

use flat_ht::FlatGroupTable;
use ihash::{HashMap, HashSet};

use crate::{Error, Result};

/// Delta arithmetic required by [`BoundedDeltaTable`] and [`HourlyDeltaTable`].
pub(crate) trait UsageDelta: Copy + Default {
  /// Whether every counter is zero.
  fn is_zero(&self) -> bool;

  /// Adds another delta into this one with saturating arithmetic.
  fn add(&mut self, other: Self);
}

/// Hour extraction required by [`HourlyDeltaTable`].
pub(crate) trait HourKey: Copy + Eq + Hash {
  /// UTC hour bucket of this aggregation key.
  fn hour(&self) -> u64;
}

/// Single-core, lock-free aggregation table over contiguous flat slots.
///
/// Keys are folded into a flat slot list, zero-folded slots are compacted on
/// demand and the table never grows past its hard cap.
pub(crate) struct BoundedDeltaTable<K, D> {
  table: FlatGroupTable,
  slot_li: Vec<(K, D)>,
  active_cnt: usize,
  flush_threshold: usize,
  hard_cap: usize,
  dropped_cnt: u64,
  hash_key: fn(K) -> u64,
}

impl<K, D> BoundedDeltaTable<K, D> {
  /// Builds an empty table with explicit flush and hard-cap limits.
  pub(crate) fn with_limits(
    flush_threshold: usize,
    hard_cap: usize,
    hash_key: fn(K) -> u64,
  ) -> Self {
    let cap = hard_cap.max(1);
    let threshold = flush_threshold.max(1).min(cap);
    Self {
      table: FlatGroupTable::new(threshold.min(256)),
      slot_li: Vec::new(),
      active_cnt: 0,
      flush_threshold: threshold,
      hard_cap: cap,
      dropped_cnt: 0,
      hash_key,
    }
  }

  /// Number of distinct non-zero buckets currently buffered.
  #[inline]
  #[must_use]
  pub(crate) const fn len(&self) -> usize {
    self.active_cnt
  }

  /// Whether no delta is buffered.
  #[inline]
  #[must_use]
  pub(crate) const fn is_empty(&self) -> bool {
    self.active_cnt == 0
  }

  /// Entry threshold that should trigger a batch handoff.
  #[inline]
  #[must_use]
  pub(crate) const fn flush_threshold(&self) -> usize {
    self.flush_threshold
  }

  /// Hard cap on distinct buckets retained during an outage.
  #[inline]
  #[must_use]
  pub(crate) const fn hard_cap(&self) -> usize {
    self.hard_cap
  }

  /// Number of new keys dropped after the hard cap was reached.
  #[inline]
  #[must_use]
  pub(crate) const fn dropped_cnt(&self) -> u64 {
    self.dropped_cnt
  }
}

impl<K: Copy + Eq + Hash, D: UsageDelta> BoundedDeltaTable<K, D> {
  // Rebuilds the slot table without zero entries. Returns false without touching
  // the current state when the table cannot index every retained bucket, so a
  // compaction never silently drops accounted usage.
  fn compact_zero_slots(&mut self) -> bool {
    let hash_key = self.hash_key;
    let mut table = FlatGroupTable::new(self.slot_li.len());
    let mut slot_li: Vec<(K, D)> = Vec::with_capacity(self.slot_li.len());
    for &(key, delta) in &self.slot_li {
      if delta.is_zero() {
        continue;
      }
      let hash = hash_key(key);
      let slots = &slot_li;
      match table.find_or_insert(hash, |gid| slots[gid as usize].0 == key) {
        Ok((_gid, true)) => slot_li.push((key, delta)),
        Ok((gid, false)) => slot_li[gid as usize].1.add(delta),
        Err(_) => return false,
      }
    }
    self.active_cnt = slot_li.iter().filter(|(_, d)| !d.is_zero()).count();
    self.table = table;
    self.slot_li = slot_li;
    true
  }

  // Keeps the active bucket count in sync with a zero/non-zero transition.
  #[inline]
  fn sync_active(&mut self, was_zero: bool, now_zero: bool) {
    if was_zero && !now_zero {
      self.active_cnt = self.active_cnt.saturating_add(1);
    } else if !was_zero && now_zero {
      self.active_cnt = self.active_cnt.saturating_sub(1);
    }
  }

  /// Folds one delta into `key`.
  ///
  /// Returns `false` when a new key exceeds the hard cap and was dropped.
  pub(crate) fn record(&mut self, key: K, delta: D) -> bool {
    if delta.is_zero() {
      return true;
    }
    let hash = (self.hash_key)(key);

    if let Some(gid) = self
      .table
      .find(hash, |id| self.slot_li[id as usize].0 == key)
    {
      let entry = &mut self.slot_li[gid as usize].1;
      let was_zero = entry.is_zero();
      entry.add(delta);
      let now_zero = entry.is_zero();
      self.sync_active(was_zero, now_zero);
      return true;
    }

    if self.active_cnt >= self.hard_cap {
      self.dropped_cnt = self.dropped_cnt.saturating_add(1);
      return false;
    }

    if self.slot_li.len() >= self.hard_cap
      && (!self.compact_zero_slots() || self.slot_li.len() >= self.hard_cap)
    {
      self.dropped_cnt = self.dropped_cnt.saturating_add(1);
      return false;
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
        } else {
          let entry = &mut self.slot_li[gid as usize].1;
          let was_zero = entry.is_zero();
          entry.add(delta);
          let now_zero = entry.is_zero();
          self.sync_active(was_zero, now_zero);
        }
        true
      }
      Err(_) => {
        self.dropped_cnt = self.dropped_cnt.saturating_add(1);
        false
      }
    }
  }

  /// Swaps out all non-zero accumulated entries into a transferable batch in `O(n)`.
  #[inline]
  pub(crate) fn take_batch(&mut self) -> HashMap<K, D> {
    let mut batch = HashMap::with_capacity_and_hasher(self.active_cnt, Default::default());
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
  pub(crate) fn restore_batch(&mut self, batch: HashMap<K, D>) -> usize {
    let mut dropped = 0_usize;
    for (key, delta) in batch {
      if !self.record(key, delta) {
        dropped = dropped.saturating_add(1);
      }
    }
    dropped
  }
}

/// Collector-side hourly aggregation table shared by raw and metadata batches.
///
/// Keys supply their hour bucket while deltas supply merge and zero semantics.
/// The table tracks dirty keys for incremental emission and never clears dirty
/// state implicitly.
pub(crate) struct HourlyDeltaTable<K, D> {
  pending: BTreeMap<u64, HashMap<K, D>>,
  dirty: HashSet<K>,
  dirty_li: Vec<K>,
  zero_dirty: HashSet<K>,
  pending_cnt: usize,
  high_water_cap: usize,
  rotate_cap: usize,
  hard_cap: usize,
}

impl<K, D> HourlyDeltaTable<K, D> {
  /// Builds an empty table with explicit water, rotation and hard caps.
  pub(crate) fn with_limits(high_water_cap: usize, rotate_cap: usize, hard_cap: usize) -> Self {
    let high = high_water_cap.max(1);
    let rotate = rotate_cap.max(1);
    let hard = hard_cap.max(high).max(rotate);
    Self {
      pending: BTreeMap::new(),
      dirty: HashSet::default(),
      dirty_li: Vec::new(),
      zero_dirty: HashSet::default(),
      pending_cnt: 0,
      high_water_cap: high,
      rotate_cap: rotate,
      hard_cap: hard,
    }
  }
}

impl<K: HourKey, D: UsageDelta> HourlyDeltaTable<K, D> {
  /// Folds one delta into `key` and marks it dirty.
  ///
  /// Returns `false` when a new key exceeds the hard capacity ceiling.
  pub(crate) fn record(&mut self, key: K, delta: D) -> bool {
    if delta.is_zero() {
      return true;
    }
    let hour = key.hour();
    let base_cnt = self.pending_cnt;
    let (accepted, next_cnt, zeroed) = {
      let bucket = self.pending.entry(hour).or_default();
      if let Some(entry) = bucket.get_mut(&key) {
        entry.add(delta);
        let mut cnt = base_cnt;
        let zeroed = entry.is_zero();
        if zeroed {
          bucket.remove(&key);
          cnt = cnt.saturating_sub(1);
        }
        (true, cnt, zeroed)
      } else if base_cnt < self.hard_cap {
        bucket.insert(key, delta);
        (true, base_cnt.saturating_add(1), false)
      } else {
        (false, base_cnt, false)
      }
    };
    self.pending_cnt = next_cnt;
    if self
      .pending
      .get(&hour)
      .is_some_and(|bucket| bucket.is_empty())
    {
      self.pending.remove(&hour);
    }
    if accepted {
      if zeroed {
        self.zero_dirty.insert(key);
      } else {
        self.zero_dirty.remove(&key);
      }
      if self.dirty.insert(key) {
        self.dirty_li.push(key);
      }
    }
    accepted
  }

  /// Number of cumulative pending buckets.
  #[inline]
  #[must_use]
  pub(crate) fn len(&self) -> usize {
    self.pending_cnt
  }

  /// Whether no cumulative bucket is pending.
  #[inline]
  #[must_use]
  pub(crate) fn is_empty(&self) -> bool {
    self.pending_cnt == 0
  }

  /// Number of buckets awaiting a flush write.
  #[inline]
  #[must_use]
  pub(crate) fn dirty_cnt(&self) -> usize {
    self.dirty.len()
  }

  /// Whether every dirty bucket has been flushed clean.
  #[inline]
  #[must_use]
  pub(crate) fn is_clean(&self) -> bool {
    self.dirty.is_empty()
  }

  /// Whether pending or dirty buckets reached the high-water ceiling.
  #[inline]
  #[must_use]
  pub(crate) fn high_water(&self) -> bool {
    self.pending_cnt >= self.high_water_cap || self.dirty.len() >= self.high_water_cap
  }

  /// Whether this table reached its rotation threshold.
  #[inline]
  #[must_use]
  pub(crate) fn needs_rotate(&self) -> bool {
    self.pending_cnt >= self.rotate_cap || self.dirty.len() >= self.rotate_cap
  }

  /// Hard capacity ceiling of the table.
  #[inline]
  #[must_use]
  pub(crate) const fn hard_cap(&self) -> usize {
    self.hard_cap
  }

  /// Reads the cumulative delta of one bucket.
  #[inline]
  #[must_use]
  pub(crate) fn get(&self, key: K) -> Option<D> {
    self.pending.get(&key.hour())?.get(&key).copied()
  }

  /// Visits clean buckets inside the requested hours.
  pub(crate) fn visit_clean(&self, hours: HashSet<u64>, mut visit: impl FnMut(K, D)) {
    for hour in hours {
      let Some(bucket) = self.pending.get(&hour) else {
        continue;
      };
      for (&key, &delta) in bucket {
        if !self.dirty.contains(&key) {
          visit(key, delta);
        }
      }
    }
  }

  /// Snapshots every dirty bucket in insertion order without clearing dirty tracking.
  pub(crate) fn snapshot_dirty_li(&self) -> Result<Vec<(K, D)>> {
    let mut out = Vec::with_capacity(self.dirty_li.len());
    for &key in &self.dirty_li {
      if let Some(delta) = self.get(key) {
        out.push((key, delta));
      } else if self.zero_dirty.contains(&key) {
        out.push((key, D::default()));
      } else {
        return Err(Error::CorruptValue);
      }
    }
    Ok(out)
  }

  /// Clears persisted dirty keys after a durable write succeeds.
  pub(crate) fn clear_dirty_li(&mut self, written_li: &[(K, D)]) {
    for (key, _) in written_li {
      self.dirty.remove(key);
      self.zero_dirty.remove(key);
    }
    let dirty = &self.dirty;
    self.dirty_li.retain(|key| dirty.contains(key));
  }

  /// Drops every cumulative bucket only when no dirty key remains.
  pub(crate) fn clear_if_clean(&mut self) -> bool {
    if !self.dirty.is_empty() {
      return false;
    }
    self.pending.clear();
    self.pending_cnt = 0;
    self.dirty_li.clear();
    self.dirty_li.shrink_to_fit();
    self.zero_dirty.clear();
    true
  }

  /// Evicts clean buckets whose hour is older than `cutoff_hour`.
  pub(crate) fn evict_clean_before(&mut self, cutoff_hour: u64) -> usize {
    let kept_future = self.pending.split_off(&cutoff_hour);
    let expired = replace(&mut self.pending, kept_future);
    let mut removed = 0_usize;
    for (hour, bucket) in expired {
      let mut kept: Option<HashMap<K, D>> = None;
      for (key, delta) in bucket {
        if self.dirty.contains(&key) {
          kept.get_or_insert_with(HashMap::default).insert(key, delta);
        } else {
          removed = removed.saturating_add(1);
        }
      }
      if let Some(keep) = kept {
        self.pending.insert(hour, keep);
      }
    }
    self.pending_cnt = self.pending_cnt.saturating_sub(removed);
    removed
  }

  /// Merges a worker-local batch, returning how many new keys were dropped.
  pub(crate) fn merge(&mut self, batch: HashMap<K, D>) -> usize {
    let mut dropped = 0_usize;
    for (key, delta) in batch {
      if !self.record(key, delta) {
        dropped = dropped.saturating_add(1);
      }
    }
    dropped
  }
}

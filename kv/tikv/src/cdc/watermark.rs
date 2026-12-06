//! Bounded old-value cache and per-region resolved watermark.

use std::{
  cmp::Reverse,
  collections::{BTreeMap, BinaryHeap},
};

use ihash::{HashMap, HashMapExt, HashSet};

/// Default number of recovered old values kept resident.
pub(crate) const OLD_VALUE_CACHE_CAP: usize = 256;

/// One cached old value and its recency tick.
#[derive(Debug, Clone)]
struct OldValueEntry {
  value: Option<Vec<u8>>,
  tick: u64,
}

/// Bounded LRU cache of old values recovered through a snapshot read.
///
/// `OldValue` events normally carry the previous value on the wire, so this
/// cache only serves cold misses where the subscriber asked for `OldValue` but
/// the region payload omitted it. An unbounded cache would grow with every
/// updated key of a long-running subscription.
#[derive(Debug)]
pub struct OldValueCache {
  /// Values keyed first by timestamp, so a miss never allocates a composite key.
  entry_map: HashMap<u64, HashMap<Vec<u8>, OldValueEntry>>,
  tick_map: BTreeMap<u64, (u64, Vec<u8>)>,
  clock: u64,
  capacity: usize,
  cnt: usize,
}

impl OldValueCache {
  /// Creates a cache with the default capacity.
  pub fn new() -> Self {
    Self::with_capacity(OLD_VALUE_CACHE_CAP)
  }

  /// Creates a cache holding at most `capacity` values.
  pub fn with_capacity(capacity: usize) -> Self {
    Self {
      entry_map: HashMap::new(),
      tick_map: BTreeMap::new(),
      clock: 0,
      capacity: capacity.max(1),
      cnt: 0,
    }
  }

  /// Looks up one `(key, ts)` pair and marks it as most recently used.
  pub fn get(&mut self, key: &[u8], ts: u64) -> Option<Option<Vec<u8>>> {
    let entry = self.entry_map.get(&ts)?.get(key)?;
    let (value, tick) = (entry.value.clone(), entry.tick);
    self.tick_map.remove(&tick);
    self.clock = self.clock.saturating_add(1);
    self.tick_map.insert(self.clock, (ts, key.to_vec()));
    if let Some(entry) = self.entry_map.get_mut(&ts).and_then(|map| map.get_mut(key)) {
      entry.tick = self.clock;
    }
    Some(value)
  }

  /// Stores one value, evicting the least recently used entry when full.
  pub fn insert(&mut self, key: &[u8], ts: u64, value: Option<Vec<u8>>) {
    if let Some(entry) = self.entry_map.get_mut(&ts).and_then(|map| map.get_mut(key)) {
      self.tick_map.remove(&entry.tick);
      self.clock = self.clock.saturating_add(1);
      self.tick_map.insert(self.clock, (ts, key.to_vec()));
      entry.value = value;
      entry.tick = self.clock;
      return;
    }
    while self.cnt >= self.capacity {
      let Some((&tick, (old_ts, old_key))) = self.tick_map.iter().next() else {
        break;
      };
      let (old_ts, old_key) = (*old_ts, old_key.clone());
      self.tick_map.remove(&tick);
      if let Some(map) = self.entry_map.get_mut(&old_ts) {
        map.remove(&old_key);
        if map.is_empty() {
          self.entry_map.remove(&old_ts);
        }
      }
      self.cnt = self.cnt.saturating_sub(1);
    }
    self.clock = self.clock.saturating_add(1);
    self.tick_map.insert(self.clock, (ts, key.to_vec()));
    self.entry_map.entry(ts).or_default().insert(
      key.to_vec(),
      OldValueEntry {
        value,
        tick: self.clock,
      },
    );
    self.cnt = self.cnt.saturating_add(1);
  }

  /// Number of cached values.
  #[inline]
  pub fn len(&self) -> usize {
    self.cnt
  }

  /// Whether the cache is empty.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.cnt == 0
  }
}

impl Default for OldValueCache {
  fn default() -> Self {
    Self::new()
  }
}

/// Per-region resolved timestamp watermark.
#[derive(Debug, Default)]
pub struct ResolvedWatermark {
  heap: BinaryHeap<Reverse<(u64, u64)>>,
  latest: HashMap<u64, u64>,
}

impl ResolvedWatermark {
  /// Creates an empty watermark.
  pub fn new() -> Self {
    Self {
      heap: BinaryHeap::new(),
      latest: HashMap::new(),
    }
  }

  /// Records the resolved timestamp of one region.
  pub fn observe(&mut self, region_id: u64, ts: u64) {
    let current = self.latest.get(&region_id).copied().unwrap_or(0);
    if ts <= current {
      return;
    }
    self.latest.insert(region_id, ts);
    self.heap.push(Reverse((ts, region_id)));
  }

  /// Records the resolved timestamp of a region only while it stays active.
  ///
  /// A response may still carry a resolution for a region that `retain` just
  /// retired. Re-inserting it would resurrect the stale region and could pull
  /// `min_resolved()` back below the checkpoint, so only a retained, seeded
  /// region is updated.
  pub fn observe_existing(&mut self, region_id: u64, ts: u64) {
    if !self.latest.contains_key(&region_id) {
      return;
    }
    self.observe(region_id, ts);
  }

  /// Seeds a region that has not reported a resolved timestamp yet.
  ///
  /// A newly discovered region must not be missing from the watermark, or
  /// `min_resolved()` would ignore it and the checkpoint would advance past
  /// events the region has not released. An existing observation is kept.
  pub fn seed(&mut self, region_id: u64, ts: u64) {
    if self.latest.contains_key(&region_id) {
      return;
    }
    self.latest.insert(region_id, ts);
    self.heap.push(Reverse((ts, region_id)));
  }

  /// Earliest resolved timestamp across every observed region.
  ///
  /// Stale heap entries left behind by a newer observation of the same region
  /// are popped lazily, so the heap cannot stay pinned to an initial value.
  pub fn min_resolved(&mut self) -> Option<u64> {
    while let Some(Reverse((ts, region_id))) = self.heap.peek().copied() {
      if self.latest.get(&region_id).copied() == Some(ts) {
        return Some(ts);
      }
      self.heap.pop();
    }
    None
  }

  /// Drops one region whose feed disappeared.
  pub fn prune(&mut self, region_id: u64) {
    self.latest.remove(&region_id);
  }

  /// Keeps only regions that are still registered.
  ///
  /// A split or merge retires the old `region_id`; without pruning, its last
  /// observation would pin `min_resolved()` forever and stall event delivery.
  pub fn retain(&mut self, region_li: &[u64]) {
    let keep: HashSet<u64> = region_li.iter().copied().collect();
    self.latest.retain(|region_id, _| keep.contains(region_id));
    self.heap.clear();
    for (region_id, ts) in &self.latest {
      self.heap.push(Reverse((*ts, *region_id)));
    }
  }

  /// Number of tracked regions.
  pub fn len(&self) -> usize {
    self.latest.len()
  }

  /// Whether no region was observed.
  pub fn is_empty(&self) -> bool {
    self.latest.is_empty()
  }
}

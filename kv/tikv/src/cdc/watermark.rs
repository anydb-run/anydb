//! Bounded old-value cache and per-region resolved watermark.

use std::{cmp::Reverse, collections::BinaryHeap};

use anydb_base::BoundedLru;
use ihash::{HashMap, HashMapExt, HashSet};

/// Default number of recovered old values kept resident.
pub(crate) const OLD_VALUE_CACHE_CAP: usize = 256;

/// Bounded LRU cache of old values recovered through a snapshot read.
///
/// `OldValue` events normally carry the previous value on the wire, so this
/// cache only serves cold misses where the subscriber asked for `OldValue` but
/// the region payload omitted it. An unbounded cache would grow with every
/// updated key of a long-running subscription.
/// Composite old-value key: commit timestamp plus encoded key.
type OldValueKey = (u64, Vec<u8>);

pub struct OldValueCache {
  inner: BoundedLru<OldValueKey, Option<Vec<u8>>>,
}

impl OldValueCache {
  /// Creates a cache with the default capacity.
  pub fn new() -> Self {
    Self::with_capacity(OLD_VALUE_CACHE_CAP)
  }

  /// Creates a cache holding at most `capacity` values.
  pub fn with_capacity(capacity: usize) -> Self {
    Self {
      inner: BoundedLru::with_capacity_clamped(capacity),
    }
  }

  /// Looks up one `(key, ts)` pair and marks it as most recently used.
  pub fn get(&mut self, key: &[u8], ts: u64) -> Option<Option<Vec<u8>>> {
    self.inner.get(&(ts, key.to_vec()))
  }

  /// Stores one value, evicting the least recently used entry when full.
  pub fn insert(&mut self, key: &[u8], ts: u64, value: Option<Vec<u8>>) {
    self.inner.insert((ts, key.to_vec()), value);
  }

  /// Number of cached values.
  #[inline]
  pub fn len(&self) -> usize {
    self.inner.len()
  }

  /// Whether the cache is empty.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.inner.is_empty()
  }
}

impl Default for OldValueCache {
  fn default() -> Self {
    Self::new()
  }
}

/// One heap entry: resolved timestamp, observation version and region id.
type ResolvedEntry = (u64, u64, u64);

/// Lazy-deletion min-heap of resolved timestamps.
type WatermarkHeap = BinaryHeap<Reverse<ResolvedEntry>>;

/// Per-region resolved timestamp watermark.
///
/// Every observation carries a monotonically increasing version for its region,
/// so a superseded heap entry is dropped lazily by `min_resolved` instead of
/// rebuilding the heap. Adding, pruning and retaining regions therefore cost one
/// map update each, which keeps a keyspace with millions of regions from paying
/// an `O(R log R)` rebuild on every poll.
#[derive(Debug, Default)]
pub struct ResolvedWatermark {
  heap: WatermarkHeap,
  latest: HashMap<u64, (u64, u64)>,
  version: u64,
}

impl ResolvedWatermark {
  /// Creates an empty watermark.
  pub fn new() -> Self {
    Self {
      heap: BinaryHeap::new(),
      latest: HashMap::new(),
      version: 0,
    }
  }

  /// Allocates the version of one new observation.
  fn next_version(&mut self) -> u64 {
    self.version = self.version.saturating_add(1);
    self.version
  }

  /// Records the resolved timestamp of one region.
  pub fn observe(&mut self, region_id: u64, ts: u64) {
    let current = self
      .latest
      .get(&region_id)
      .map_or(0, |(current, _)| *current);
    if ts <= current {
      return;
    }
    let version = self.next_version();
    self.latest.insert(region_id, (ts, version));
    self.heap.push(Reverse((ts, version, region_id)));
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
    let version = self.next_version();
    self.latest.insert(region_id, (ts, version));
    self.heap.push(Reverse((ts, version, region_id)));
  }

  /// Earliest resolved timestamp across every observed region.
  ///
  /// A heap entry is stale when the region was updated again, pruned or
  /// retained away; those entries are popped lazily, so no periodic rebuild is
  /// needed and the heap cannot stay pinned to an initial value.
  pub fn min_resolved(&mut self) -> Option<u64> {
    while let Some(Reverse((ts, version, region_id))) = self.heap.peek().copied() {
      if self
        .latest
        .get(&region_id)
        .is_some_and(|(_, current)| *current == version)
      {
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
  /// Retired entries stay in the heap as tombstones and are skipped lazily.
  pub fn retain(&mut self, region_li: &[u64]) {
    let keep: HashSet<u64> = region_li.iter().copied().collect();
    self.latest.retain(|region_id, _| keep.contains(region_id));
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

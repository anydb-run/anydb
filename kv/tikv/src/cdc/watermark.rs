//! Bounded old-value cache and per-region resolved watermark.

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

/// One tracked region's resolved timestamp and its heap position.
#[derive(Debug)]
struct Node {
  ts: u64,
  region_id: u64,
  pos: usize,
}

/// Per-region resolved timestamp watermark.
///
/// `heap` is a min-heap of node slots ordered by resolved timestamp and `latest`
/// maps each region to its node slot. Updating a region rewrites its node in
/// place and restores the heap, so the entry count always equals the tracked
/// region count and a pinned minimum cannot let superseded entries accumulate.
#[derive(Debug, Default)]
pub struct ResolvedWatermark {
  heap: Vec<u32>,
  node_li: Vec<Node>,
  latest: HashMap<u64, u32>,
}

impl ResolvedWatermark {
  /// Creates an empty watermark.
  pub fn new() -> Self {
    Self {
      heap: Vec::new(),
      node_li: Vec::new(),
      latest: HashMap::new(),
    }
  }

  /// Records the resolved timestamp of one region.
  pub fn observe(&mut self, region_id: u64, ts: u64) {
    let Some(&slot) = self.latest.get(&region_id) else {
      self.push(region_id, ts);
      return;
    };
    let node = &mut self.node_li[slot as usize];
    if ts <= node.ts {
      return;
    }
    node.ts = ts;
    let pos = node.pos;
    self.sift_down(pos);
  }

  /// Appends one new entry and restores the heap order.
  fn push(&mut self, region_id: u64, ts: u64) {
    let slot = self.node_li.len() as u32;
    let pos = self.heap.len();
    self.node_li.push(Node {
      ts,
      region_id,
      pos,
    });
    self.heap.push(slot);
    self.latest.insert(region_id, slot);
    self.sift_up(pos);
  }

  /// Swaps two heap entries and keeps their node positions in sync.
  fn swap(&mut self, left: usize, right: usize) {
    self.heap.swap(left, right);
    let left_slot = self.heap[left] as usize;
    let right_slot = self.heap[right] as usize;
    self.node_li[left_slot].pos = left;
    self.node_li[right_slot].pos = right;
  }

  /// Moves one entry toward the root until the parent is not greater.
  fn sift_up(&mut self, mut pos: usize) {
    while pos > 0 {
      let parent = (pos - 1) / 2;
      let parent_ts = self.node_li[self.heap[parent] as usize].ts;
      let pos_ts = self.node_li[self.heap[pos] as usize].ts;
      if parent_ts <= pos_ts {
        break;
      }
      self.swap(parent, pos);
      pos = parent;
    }
  }

  /// Moves one entry away from the root until both children are not smaller.
  fn sift_down(&mut self, mut pos: usize) {
    let len = self.heap.len();
    loop {
      let left = pos * 2 + 1;
      if left >= len {
        break;
      }
      let right = left + 1;
      let pos_ts = self.node_li[self.heap[pos] as usize].ts;
      let mut child = left;
      let mut child_ts = self.node_li[self.heap[left] as usize].ts;
      if right < len {
        let right_ts = self.node_li[self.heap[right] as usize].ts;
        if right_ts < child_ts {
          child = right;
          child_ts = right_ts;
        }
      }
      if pos_ts <= child_ts {
        break;
      }
      self.swap(pos, child);
      pos = child;
    }
  }

  /// Restores heap order around one index after an arbitrary key change.
  fn fix(&mut self, pos: usize) {
    if pos > 0 {
      let parent = (pos - 1) / 2;
      let parent_ts = self.node_li[self.heap[parent] as usize].ts;
      let pos_ts = self.node_li[self.heap[pos] as usize].ts;
      if pos_ts < parent_ts {
        self.sift_up(pos);
        return;
      }
    }
    self.sift_down(pos);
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
    self.push(region_id, ts);
  }

  /// Earliest resolved timestamp across every observed region.
  pub fn min_resolved(&self) -> Option<u64> {
    self.heap.first().map(|&slot| self.node_li[slot as usize].ts)
  }

  /// Drops one region whose feed disappeared.
  pub fn prune(&mut self, region_id: u64) {
    let Some(slot) = self.latest.remove(&region_id) else {
      return;
    };
    let slot = slot as usize;
    let pos = self.node_li[slot].pos;
    self.heap.swap_remove(pos);
    if pos < self.heap.len() {
      let moved_slot = self.heap[pos] as usize;
      self.node_li[moved_slot].pos = pos;
      self.fix(pos);
    }
    let last = self.node_li.len() - 1;
    if slot != last {
      let moved = self.node_li.pop().expect("node slot exists");
      let moved_heap_pos = moved.pos;
      let moved_region_id = moved.region_id;
      self.node_li[slot] = moved;
      self.heap[moved_heap_pos] = slot as u32;
      self.latest.insert(moved_region_id, slot as u32);
    } else {
      self.node_li.pop();
    }
  }

  /// Keeps only regions that are still registered.
  ///
  /// A split or merge retires the old `region_id`; without pruning, its last
  /// observation would pin `min_resolved()` forever and stall event delivery.
  pub fn retain(&mut self, region_li: &[u64]) {
    let keep: HashSet<u64> = region_li.iter().copied().collect();
    let retired_li: Vec<u64> = self
      .latest
      .keys()
      .copied()
      .filter(|region_id| !keep.contains(region_id))
      .collect();
    for region_id in retired_li {
      self.prune(region_id);
    }
  }

  /// Number of tracked regions.
  pub fn len(&self) -> usize {
    self.latest.len()
  }

  /// Number of stored heap entries.
  ///
  /// Equals `len()` when superseded entries are updated in place.
  #[inline]
  pub fn entry_cnt(&self) -> usize {
    self.heap.len()
  }

  /// Whether no region was observed.
  pub fn is_empty(&self) -> bool {
    self.latest.is_empty()
  }
}

//! Per-core region and bucket routing cache.
//!
//! The cache is an ordered map from a region start key to its metadata plus a
//! direct identifier index. A split or `EpochNotMatch` atomically evicts every
//! stale overlapping interval, and concurrent misses for the same key are
//! coalesced into a single PD `ScanRegions` call by [`anydb_base::SingleFlight`].

use std::{
  cell::{Cell, RefCell},
  collections::{BTreeMap, VecDeque, btree_map},
  ops::Bound,
  rc::Rc,
};

use anydb_kv_proto::metapb;
use hio::{ReclaimId, r#trait::ReclaimHook, try_register_reclaim, unregister_reclaim};
use ihash::{HashMap, HashMapExt};

mod mesh;
mod recover;

pub(crate) use mesh::{build_region_mesh_endpoints, clear_region_mesh, current_region_mesh};
#[doc(hidden)]
pub use mesh::{
  L2Entry, L2RouteCache, MESH_L1_REGION_CAPACITY, MESH_L2_SHARD_CAPACITY, RegionMeshService,
  RegionRouteMesh, RouteQuerySource, build_region_mesh_test,
};
pub(crate) use recover::decode_region_bound;
use recover::epoch_older;
pub use recover::{RegionRecovery, recover_region_error};

mod meta;
pub use meta::{BucketMeta, RegionMeta};

use crate::{error::KvResult, txn::ReadMode};

/// One region split entry: metadata plus the clipped sub-range.
pub(crate) type RegionSplitLi = Vec<(Rc<RegionMeta>, Vec<u8>, Vec<u8>)>;

/// Result of attempting to insert a PD route snapshot into [`LocalRegionCache`].
#[derive(Debug, Clone)]
pub(crate) enum RouteInsert {
  /// The route was accepted and is now resident in the cache.
  Inserted(Rc<RegionMeta>),
  /// The incoming route carried an older epoch than the cached entry, so the
  /// cached entry was retained instead.
  RejectedStale(Rc<RegionMeta>),
}

/// Hottest regions kept resident per core.
///
/// One `RegionMeta` is dominated by its two boundary keys and peer list, a few
/// hundred bytes at steady state, so 16K residents stay inside a low-tens-of
/// MiB budget per core and absorb the working set of a multi-million-region
/// keyspace without thrashing. The upper bound is deliberate: a per-core cache
/// that tried to hold every region of a huge cluster would spend more memory
/// than the routing misses it saves.
pub const DEFAULT_REGION_CAPACITY: usize = 16_384;

/// Number of adjacent regions prefetched by one miss.
pub const PREFETCH_REGION_CNT: i32 = 64;


/// Mutable state shared with the reclaim hook.
///
/// This ring-sampled recency policy is deliberately not `BoundedLru`: the
/// shared LRU has no zero-allocation `touch` for a shared-borrow hot lookup and
/// no sampled eviction, so replacing it would change which regions stay
/// resident. The ring overwrites its oldest sample instead, keeping a lookup
/// allocation-free.
struct CacheState {
  map: BTreeMap<Vec<u8>, Rc<RegionMeta>>,
  by_id: HashMap<u64, Rc<RegionMeta>>,
  /// Recency stamp of every resident region; zero means "never looked up".
  ///
  /// The stamp lives in a [`Cell`] so a hot lookup updates it through a shared
  /// borrow and never takes the whole cache mutably.
  stamp: HashMap<u64, Cell<u64>>,
  /// Bounded ring of recent `(stamp, region_id)` samples.
  ///
  /// A lookup appends one sample and overwrites the oldest one when the ring
  /// is full, so tracking recency never allocates and never runs the O(N)
  /// `retain` that used to compact a growing queue.
  ring: RefCell<VecDeque<(u64, u64)>>,
  clock: Cell<u64>,
  capacity: usize,
}

impl CacheState {
  /// Marks one region as the most recently used without allocating.
  fn touch(&self, region_id: u64) {
    let next = self.clock.get().saturating_add(1);
    self.clock.set(next);
    if let Some(stamp) = self.stamp.get(&region_id) {
      stamp.set(next);
    }
    let mut ring = self.ring.borrow_mut();
    ring.push_back((next, region_id));
    // Overwrite the oldest sample instead of growing or compacting the ring.
    let ring_cap = self.capacity.saturating_mul(8).max(64);
    while ring.len() > ring_cap {
      ring.pop_front();
    }
  }

  /// Removes the least recently used region in amortized O(1).
  fn evict_one(&mut self) -> bool {
    while let Some((stamp, region_id)) = self.ring.get_mut().pop_front() {
      // A sample is stale when the region was touched again or evicted since.
      if self.stamp.get(&region_id).map(Cell::get) == Some(stamp) {
        self.remove_by_id(region_id);
        return true;
      }
    }
    let Some(region_id) = self.map.values().next().map(|meta| meta.id) else {
      return false;
    };
    self.remove_by_id(region_id);
    true
  }

  /// Removes one region through the identifier index.
  fn remove_by_id(&mut self, region_id: u64) {
    self.stamp.remove(&region_id);
    let Some(meta) = self.by_id.remove(&region_id) else {
      return;
    };
    if let btree_map::Entry::Occupied(entry) = self.map.entry(meta.start_key.clone())
      && entry.get().id == region_id
    {
      entry.remove();
    }
  }

  /// Trims the cache down to `target` residents.
  fn trim_to(&mut self, target: usize) {
    while self.map.len() > target && self.evict_one() {}
  }

  /// Evicts least recently used regions above the configured capacity.
  fn evict_to_capacity(&mut self) {
    self.trim_to(self.capacity);
  }
}

/// Reclaim hook that trims idle region metadata.
struct CacheReclaim {
  state: Rc<RefCell<CacheState>>,
}

impl ReclaimHook for CacheReclaim {
  fn on_reclaim(&self, _now_ns: u64) {
    let mut state = self.state.borrow_mut();
    let target = state.capacity / 2;
    state.trim_to(target);
  }

  fn has_reclaim(&self) -> bool {
    !self.state.borrow().map.is_empty()
  }
}

/// Single-core region metadata cache.
pub struct LocalRegionCache {
  state: Rc<RefCell<CacheState>>,
  reclaim: Option<ReclaimId>,
  mesh: Option<Rc<RegionRouteMesh>>,
}

impl LocalRegionCache {
  /// Creates an empty cache with the requested capacity.
  pub fn new(capacity: usize) -> Self {
    let capacity = capacity.max(1);
    let state = Rc::new(RefCell::new(CacheState {
      map: BTreeMap::new(),
      by_id: HashMap::new(),
      stamp: HashMap::new(),
      ring: RefCell::new(VecDeque::new()),
      clock: Cell::new(0),
      capacity,
    }));
    let reclaim = try_register_reclaim(Rc::new(CacheReclaim {
      state: Rc::clone(&state),
    }))
    .ok();
    Self {
      state,
      reclaim,
      mesh: None,
    }
  }

  /// Creates a compact node-mesh L1 cache attached to the shared route mesh.
  #[doc(hidden)]
  pub fn new_with_mesh(capacity: usize, mesh: Option<Rc<RegionRouteMesh>>) -> Self {
    let mut cache = Self::new(capacity);
    cache.mesh = mesh;
    cache
  }

  /// Number of resident regions.
  #[inline]
  pub fn len(&self) -> usize {
    self.state.borrow().map.len()
  }

  /// Whether no region is cached.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.state.borrow().map.is_empty()
  }

  /// Region containing `key`, or `None` on a miss.
  pub fn find(&self, key: &[u8]) -> Option<Rc<RegionMeta>> {
    let state = self.state.borrow();
    let found = state
      .map
      .range::<[u8], _>((Bound::Unbounded, Bound::Included(key)))
      .next_back()
      .map(|(_, meta)| Rc::clone(meta))?;
    if found.end_key.is_empty() || key < found.end_key.as_slice() {
      state.touch(found.id);
      Some(found)
    } else {
      None
    }
  }

  /// Region holding the largest key strictly below `key`.
  ///
  /// A descending scan walks one region at a time from the exclusive upper
  /// bound, so it never needs the whole range resident at once. The resident
  /// region with the largest start key may still end before `key`, which means
  /// the interval `[end_key, key)` is not cached; returning it would silently
  /// skip that interval, so a hole reports a miss and the caller refreshes it.
  pub fn find_before(&self, key: &[u8]) -> Option<Rc<RegionMeta>> {
    let state = self.state.borrow();
    let found = state
      .map
      .range::<[u8], _>((Bound::Unbounded, Bound::Excluded(key)))
      .next_back()
      .map(|(_, meta)| Rc::clone(meta))?;
    if found.end_key.is_empty() || key <= found.end_key.as_slice() {
      state.touch(found.id);
      Some(found)
    } else {
      None
    }
  }

  /// Region with the given identifier.
  #[inline]
  pub fn by_id(&self, region_id: u64) -> Option<Rc<RegionMeta>> {
    self.state.borrow().by_id.get(&region_id).cloned()
  }

  /// Every resident region ordered by start key.
  pub fn region_li(&self) -> Vec<Rc<RegionMeta>> {
    self.state.borrow().map.values().cloned().collect()
  }

  /// Inserts or refreshes one region, evicting every stale overlapping interval.
  pub fn insert(&mut self, meta: RegionMeta) {
    let _ = self.insert_route(meta);
  }

  /// Retains this route for the caller even if the next insertion evicts it,
  /// reporting when an older epoch snapshot was rejected.
  pub(crate) fn insert_route(&mut self, meta: RegionMeta) -> RouteInsert {
    let start = meta.start_key.clone();
    let inserted = {
      let mut state = self.state.borrow_mut();
      // A delayed response must never regress a newer epoch. One borrowed lookup
      // both checks the cached epoch and exposes the previous start key.
      let old = state.by_id.get(&meta.id).cloned();
      if let Some(old) = &old
        && epoch_older(&meta.epoch, &old.epoch)
      {
        return RouteInsert::RejectedStale(Rc::clone(old));
      }
      // A merge can move an existing region's start key leftward. Remove the
      // previous start-key slot first, otherwise it stays resident forever and
      // `invalidate(region_id)` can no longer reach it through `by_id`.
      if let Some(old) = &old
        && old.start_key != meta.start_key
        && state
          .map
          .get(old.start_key.as_slice())
          .is_some_and(|cached| cached.id == meta.id)
      {
        state.map.remove(old.start_key.as_slice());
      }
      let stale_li = collect_overlap_keys(&state, &start, &meta.end_key, Some(meta.id));
      for key in stale_li {
        evict_slot(&mut state, &key);
      }
      let shared = Rc::new(meta);
      if let Some(old) = state.map.insert(start, Rc::clone(&shared))
        && old.id != shared.id
      {
        state.by_id.remove(&old.id);
        state.stamp.remove(&old.id);
      }
      state.by_id.insert(shared.id, Rc::clone(&shared));
      state.stamp.entry(shared.id).or_insert_with(|| Cell::new(0));
      state.touch(shared.id);
      state.evict_to_capacity();
      shared
    };
    RouteInsert::Inserted(inserted)
  }

  /// Inserts a batch of regions returned by one PD scan.
  #[doc(hidden)]
  pub fn insert_route_rejected_stale_for_test(&mut self, meta: RegionMeta) -> Option<Rc<RegionMeta>> {
    match self.insert_route(meta) {
      RouteInsert::RejectedStale(old) => Some(old),
      RouteInsert::Inserted(_) => None,
    }
  }

  pub fn insert_li(&mut self, meta_li: impl IntoIterator<Item = RegionMeta>) {
    for meta in meta_li {
      self.insert(meta);
    }
  }

  /// Evicts every region whose interval overlaps `[start, end)`.
  pub fn invalidate_range(&mut self, start: &[u8], end: &[u8]) {
    {
      let mut state = self.state.borrow_mut();
      for key in collect_overlap_keys(&state, start, end, None) {
        evict_slot(&mut state, &key);
      }
    }
    if let Some(mesh) = &self.mesh {
      mesh.broadcast_range(start, end);
    }
  }

  /// Evicts one region by identifier.
  pub fn invalidate(&mut self, region_id: u64) {
    self.state.borrow_mut().remove_by_id(region_id);
    if let Some(mesh) = &self.mesh {
      mesh.broadcast_region(region_id);
    }
  }

  /// Updates the cached leader of one region without a PD round trip.
  ///
  /// `NotLeader` carries the new leader peer, so the routing entry can follow
  /// the leader immediately and the retried request reaches the right store.
  pub fn set_leader(&mut self, region_id: u64, leader: &metapb::Peer) {
    self.update_meta(region_id, |meta| {
      meta.leader = Some(*leader);
      meta.store_id = leader.store_id;
    });
    if let Some(mesh) = &self.mesh {
      mesh.broadcast_region(region_id);
    }
  }

  /// Drops cached bucket boundaries whose version a TiKV response superseded.
  ///
  /// Recording the newer version while keeping the old boundaries would make
  /// every following request advertise a version that matches TiKV but split
  /// the range at stale points, permanently routing keys into the wrong
  /// bucket. Until PD reports the new boundaries the region degrades to
  /// whole-region routing, which is slower but never skips a key.
  pub fn advance_bucket_version(&mut self, region_id: u64, version: u64) {
    let stale = {
      let state = self.state.borrow();
      state.by_id.get(&region_id).is_some_and(|meta| {
        meta
          .bucket
          .as_ref()
          .is_some_and(|bucket| bucket.version < version)
      })
    };
    if stale {
      self.update_meta(region_id, |meta| meta.bucket = None);
      if let Some(mesh) = &self.mesh {
        mesh.broadcast_region(region_id);
      }
    }
  }

  /// Replaces the bucket boundaries after `BucketVersionNotMatch`.
  pub fn set_bucket(&mut self, region_id: u64, version: u64, key_li: Vec<Vec<u8>>) {
    self.update_meta(region_id, |meta| {
      meta.bucket = Some(BucketMeta { version, key_li });
    });
    if let Some(mesh) = &self.mesh {
      mesh.broadcast_region(region_id);
    }
  }

  /// Drops the bucket boundaries so the next request skips bucket routing.
  pub fn clear_bucket(&mut self, region_id: u64) {
    self.update_meta(region_id, |meta| meta.bucket = None);
    if let Some(mesh) = &self.mesh {
      mesh.broadcast_region(region_id);
    }
  }

  /// Applies `mutate` to the cached metadata of one region in place.
  ///
  /// The start key and identifier are unchanged, so the ordered slot is updated
  /// directly and the identifier index keeps the same key without hashing a
  /// clone of the start key.
  fn update_meta(&mut self, region_id: u64, mutate: impl FnOnce(&mut RegionMeta)) {
    let mut state = self.state.borrow_mut();
    let shared = {
      let Some(slot) = state.by_id.get_mut(&region_id) else {
        return;
      };
      let mut meta = (**slot).clone();
      mutate(&mut meta);
      let shared = Rc::new(meta);
      *slot = Rc::clone(&shared);
      shared
    };
    if let Some(map_slot) = state.map.get_mut(shared.start_key.as_slice())
      && map_slot.id == region_id
    {
      *map_slot = Rc::clone(&shared);
    }
    state.touch(region_id);
  }

  /// Clips `[start, end)` to the resident regions covering it.
  ///
  /// A gap is reported by returning `None`; the caller then refreshes from PD.
  /// The whole range is walked on one locked `BTreeMap::range` scan instead of
  /// one `find` per region, so a K-region range costs O(log R + K) and never
  /// takes the cache mutably.
  pub fn split_range(&self, start: &[u8], end: &[u8]) -> Option<RegionSplitLi> {
    if start >= end {
      return Some(Vec::new());
    }
    let state = self.state.borrow();
    let mut meta = region_at(&state, start)?;
    // One forward scan from the first region serves the whole walk, so a
    // K-region range costs O(log R + K) instead of a tree lookup per region.
    let mut iter = state
      .map
      .range::<[u8], _>((Bound::Excluded(meta.start_key.as_slice()), Bound::Unbounded));
    let mut out = Vec::new();
    let mut cursor = start.to_vec();
    loop {
      let sub_end = clip_region_end(&meta, end);
      if sub_end.as_slice() <= cursor.as_slice() {
        return None;
      }
      out.push((Rc::clone(&meta), cursor.clone(), sub_end.clone()));
      if sub_end.as_slice() >= end {
        return Some(out);
      }
      cursor = sub_end;
      let next = iter.next().map(|(_, next)| Rc::clone(next))?;
      // A gap between the two start keys means the interval `[cursor, next)` is
      // not resident; the caller must refresh it from PD.
      if next.start_key.as_slice() > cursor.as_slice() {
        return None;
      }
      meta = next;
    }
  }

  /// Collects at most `max_region` contiguous resident regions from `start`.
  ///
  /// Unlike [`Self::split_range`] this stops at the cache boundary instead of
  /// reporting a gap, so a range spanning more regions than the cache holds is
  /// still dispatched chunk by chunk. An empty result means the first region
  /// is not resident yet.
  pub fn split_range_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> RegionSplitLi {
    if start >= end || max_region == 0 {
      return Vec::new();
    }
    let state = self.state.borrow();
    let Some(mut meta) = region_at(&state, start) else {
      return Vec::new();
    };
    // One forward scan from the first region serves the whole prefix walk.
    let mut iter = state
      .map
      .range::<[u8], _>((Bound::Excluded(meta.start_key.as_slice()), Bound::Unbounded));
    let mut out = Vec::with_capacity(max_region.min(16));
    let mut cursor = start.to_vec();
    loop {
      let sub_end = clip_region_end(&meta, end);
      if sub_end.as_slice() <= cursor.as_slice() {
        break;
      }
      out.push((Rc::clone(&meta), cursor.clone(), sub_end.clone()));
      if sub_end.as_slice() >= end || out.len() >= max_region {
        break;
      }
      cursor = sub_end;
      let Some(next) = iter.next().map(|(_, next)| Rc::clone(next)) else {
        break;
      };
      if next.start_key.as_slice() > cursor.as_slice() {
        break;
      }
      meta = next;
    }
    out
  }

  /// Collects up to `max_region` contiguous resident regions ending at `upper`.
  ///
  /// The pieces are returned from the highest key downward, matching the order
  /// a descending scan consumes them. An empty result means the region covering
  /// the upper boundary is not resident yet.
  pub fn split_range_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> RegionSplitLi {
    if lower >= upper || max_region == 0 {
      return Vec::new();
    }
    let state = self.state.borrow();
    let Some(mut meta) = region_before(&state, upper) else {
      return Vec::new();
    };
    // One backward scan from the first region serves the whole walk.
    let mut iter = state
      .map
      .range::<[u8], _>((Bound::Unbounded, Bound::Excluded(meta.start_key.as_slice())))
      .rev();
    let mut out = Vec::with_capacity(max_region.min(16));
    let mut cursor = upper.to_vec();
    loop {
      let sub_start = if meta.start_key.as_slice() < lower {
        lower.to_vec()
      } else {
        meta.start_key.clone()
      };
      if sub_start.as_slice() >= cursor.as_slice() {
        break;
      }
      out.push((Rc::clone(&meta), sub_start.clone(), cursor.clone()));
      if sub_start.as_slice() <= lower || out.len() >= max_region {
        break;
      }
      cursor = sub_start;
      let Some(prev) = iter.next().map(|(_, prev)| Rc::clone(prev)) else {
        break;
      };
      // A hole below the cursor is not resident; stop so the caller refreshes.
      if !(prev.end_key.is_empty() || cursor.as_slice() <= prev.end_key.as_slice()) {
        break;
      }
      meta = prev;
    }
    out
  }
}

/// Start keys of resident regions overlapping `[start, end)`.
///
/// One ascending tree scan checks overlap, skips `skip_id` (the incoming
/// region's own slot), and clones only keys that must be evicted. A predecessor
/// ending at or before `start` is separated by a hole and is not selected, and
/// an overlap-free or self-only insert allocates nothing.
fn collect_overlap_keys(
  state: &CacheState,
  start: &[u8],
  end: &[u8],
  skip_id: Option<u64>,
) -> Vec<Vec<u8>> {
  collect_overlap_keys_by(
    &state.map,
    start,
    end,
    skip_id,
    |meta| meta.id,
    |meta, start, end| meta.overlaps(start, end),
  )
}

/// Collects every key whose interval overlaps `[start, end)` in `O(log R + K)`.
pub(super) fn collect_overlap_keys_by<T>(
  map: &BTreeMap<Vec<u8>, T>,
  start: &[u8],
  end: &[u8],
  skip_id: Option<u64>,
  id_of: impl Fn(&T) -> u64,
  overlaps: impl Fn(&T, &[u8], &[u8]) -> bool,
) -> Vec<Vec<u8>> {
  let mut out = Vec::new();
  let lower = map
    .range::<[u8], _>((Bound::Unbounded, Bound::Included(start)))
    .next_back()
    .map(|(key, _)| key.as_slice());
  let iter = match lower {
    Some(key) => map.range::<[u8], _>((Bound::Included(key), Bound::Unbounded)),
    None => map.range::<[u8], _>((Bound::Unbounded, Bound::Unbounded)),
  };
  for (candidate, entry) in iter {
    if !end.is_empty() && candidate.as_slice() >= end {
      break;
    }
    if skip_id != Some(id_of(entry)) && overlaps(entry, start, end) {
      out.push(candidate.clone());
    }
  }
  out
}

/// Removes one resident start-key slot and its identifier and stamp entries.
fn evict_slot(state: &mut CacheState, key: &[u8]) {
  if let Some(meta) = state.map.remove(key) {
    state.by_id.remove(&meta.id);
    state.stamp.remove(&meta.id);
  }
}

/// Resident region containing `key`, without a recency update.
fn region_at(state: &CacheState, key: &[u8]) -> Option<Rc<RegionMeta>> {
  let meta = state
    .map
    .range::<[u8], _>((Bound::Unbounded, Bound::Included(key)))
    .next_back()
    .map(|(_, meta)| Rc::clone(meta))?;
  meta.contains(key).then_some(meta)
}

/// Resident region covering the exclusive boundary `key`, without a recency update.
fn region_before(state: &CacheState, key: &[u8]) -> Option<Rc<RegionMeta>> {
  let meta = state
    .map
    .range::<[u8], _>((Bound::Unbounded, Bound::Excluded(key)))
    .next_back()
    .map(|(_, meta)| Rc::clone(meta))?;
  let covers = meta.end_key.is_empty() || key <= meta.end_key.as_slice();
  covers.then_some(meta)
}

/// Clips one region's end key to the requested exclusive upper bound.
fn clip_region_end(meta: &RegionMeta, end: &[u8]) -> Vec<u8> {
  if meta.end_key.is_empty() || meta.end_key.as_slice() > end {
    end.to_vec()
  } else {
    meta.end_key.clone()
  }
}

impl Drop for LocalRegionCache {
  fn drop(&mut self) {
    if let Some(id) = self.reclaim.take() {
      unregister_reclaim(id);
    }
  }
}

impl Default for LocalRegionCache {
  fn default() -> Self {
    Self::new(DEFAULT_REGION_CAPACITY)
  }
}


//! Per-core region and bucket routing cache.
//!
//! The cache is an ordered map from a region start key to its metadata plus a
//! direct identifier index. A split or `EpochNotMatch` atomically evicts every
//! stale overlapping interval, and concurrent misses for the same key are
//! coalesced into a single PD `ScanRegions` call by [`SingleFlight`].

use std::{
  cell::{Cell, RefCell},
  collections::{BTreeMap, VecDeque, btree_map},
  ops::Bound,
  rc::Rc,
};

use anydb_kv_proto::metapb;
use hio::{
  ReclaimId, sync::oneshot, r#trait::ReclaimHook, try_register_reclaim, unregister_reclaim,
};
use ihash::{HashMap, HashMapExt};

mod recover;

pub use recover::{RegionRecovery, recover_region_error};
use recover::{decode_region_key, epoch_older};

use crate::txn::ReadMode;

/// Key/value pairs of one bucket split.
type PairLi = Vec<(Vec<u8>, Vec<u8>)>;

/// One region split entry: metadata plus the clipped sub-range.
pub(crate) type RegionSplitLi = Vec<(Rc<RegionMeta>, Vec<u8>, Vec<u8>)>;

/// One waiter list of an in-flight lookup.
type WaiterLi<T> = Vec<oneshot::Sender<Result<T, &'static str>>>;

/// In-flight lookup indexed by requested key.
type PendingMap<T> = HashMap<Vec<u8>, WaiterLi<T>>;

/// Hottest regions kept resident per core.
pub const DEFAULT_REGION_CAPACITY: usize = 1024;

/// Number of adjacent regions prefetched by one miss.
pub const PREFETCH_REGION_CNT: i32 = 64;

/// Hot bucket boundaries reported for one region.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BucketMeta {
  /// Bucket version reported by TiKV.
  pub version: u64,
  /// Ordered bucket boundaries including the region start and end.
  pub key_li: Vec<Vec<u8>>,
}

impl BucketMeta {
  /// Builds bucket boundaries from one PD `metapb::Buckets` entry.
  ///
  /// PD encodes every boundary with MemComparable order, so each key is
  /// decoded back into a plain physical key.
  pub fn from_pd(bucket: &metapb::Buckets) -> Self {
    Self {
      version: bucket.version,
      key_li: bucket
        .key_li
        .iter()
        .map(|raw| decode_region_key(raw))
        .collect(),
    }
  }

  /// Splits `[start, end)` at the bucket boundaries, clamped to the region.
  pub fn sub_range_li(&self, start: &[u8], end: &[u8]) -> PairLi {
    let mut out = Vec::new();
    let mut lower = start.to_vec();
    for key in &self.key_li {
      if key.as_slice() <= lower.as_slice() || key.as_slice() >= end {
        continue;
      }
      out.push((lower.clone(), key.clone()));
      lower = key.clone();
    }
    if lower.as_slice() < end {
      out.push((lower, end.to_vec()));
    }
    out
  }
}

/// Routing metadata of one region.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegionMeta {
  /// Region identifier.
  pub id: u64,
  /// Inclusive start key; empty means the beginning of the keyspace.
  pub start_key: Vec<u8>,
  /// Exclusive end key; empty means the end of the keyspace.
  pub end_key: Vec<u8>,
  /// Region epoch used to detect stale metadata.
  pub epoch: metapb::RegionEpoch,
  /// Current leader peer.
  pub leader: Option<metapb::Peer>,
  /// Full Raft peer list for follower/stale routing.
  pub peer_li: Vec<metapb::Peer>,
  /// Latest known Raft term for stale-leader rejection.
  pub term: u64,
  /// Store serving the leader.
  pub store_id: u64,
  /// Bucket boundaries when TiKV reported them.
  pub bucket: Option<BucketMeta>,
}

impl RegionMeta {
  /// Builds routing metadata from one PD region and its leader.
  pub fn from_pd(region: &metapb::Region, leader: Option<&metapb::Peer>) -> Self {
    Self {
      id: region.id,
      start_key: region.start_key.clone(),
      end_key: region.end_key.clone(),
      epoch: region.region_epoch.unwrap_or(metapb::RegionEpoch {
        conf_ver: 0,
        version: 0,
      }),
      leader: leader.cloned(),
      peer_li: region.peer_li.clone(),
      term: 0,
      store_id: leader.map_or(0, |peer| peer.store_id),
      bucket: None,
    }
  }

  /// Picks the peer serving `mode`, round-robin across non-leader replicas for follower/stale reads.
  pub fn select_peer(&self, mode: ReadMode, cursor: usize) -> Option<&metapb::Peer> {
    if mode.is_follower() || mode.is_stale() {
      let leader_id = self.leader.as_ref().map(|peer| peer.id);
      let follower_cnt = self
        .peer_li
        .iter()
        .filter(|peer| Some(peer.id) != leader_id && !peer.is_witness)
        .count();
      if follower_cnt > 0 {
        return self
          .peer_li
          .iter()
          .filter(|peer| Some(peer.id) != leader_id && !peer.is_witness)
          .nth(cursor % follower_cnt);
      }
    }
    self.leader.as_ref()
  }

  /// Whether `key` lies inside this region.
  #[inline]
  pub fn contains(&self, key: &[u8]) -> bool {
    key >= self.start_key.as_slice() && (self.end_key.is_empty() || key < self.end_key.as_slice())
  }

  /// Whether this region intersects the half-open range `[start, end)`.
  #[inline]
  pub fn overlaps(&self, start: &[u8], end: &[u8]) -> bool {
    let upper_ok = self.end_key.is_empty() || start < self.end_key.as_slice();
    let lower_ok = end.is_empty() || self.start_key.as_slice() < end;
    upper_ok && lower_ok
  }
}

/// Mutable state shared with the reclaim hook.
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
    Self { state, reclaim }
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

  /// Resident region with the largest start key strictly below `key`,
  /// regardless of where its interval ends.
  ///
  /// A descending walk uses its `end_key` as the start of the interval that
  /// must be refreshed from PD when [`Self::find_before`] reports a hole.
  pub(crate) fn nearest_before(&self, key: &[u8]) -> Option<Rc<RegionMeta>> {
    self
      .state
      .borrow()
      .map
      .range::<[u8], _>((Bound::Unbounded, Bound::Excluded(key)))
      .next_back()
      .map(|(_, meta)| Rc::clone(meta))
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
    let start = meta.start_key.clone();
    let end = meta.end_key.clone();
    let mut state = self.state.borrow_mut();
    // A delayed response must never regress a newer epoch. Reject an entry
    // whose version or configuration version is strictly older than what is
    // already cached for the same region.
    if let Some(old) = state.by_id.get(&meta.id).cloned()
      && epoch_older(&meta.epoch, &old.epoch)
    {
      return;
    }
    // A merge can move an existing region's start key leftward. Remove the
    // previous start-key slot first, otherwise it stays resident forever and
    // `invalidate(region_id)` can no longer reach it through `by_id`.
    if let Some(old) = state.by_id.get(&meta.id).cloned()
      && old.start_key != meta.start_key
      && let btree_map::Entry::Occupied(entry) = state.map.entry(old.start_key.clone())
      && entry.get().id == meta.id
    {
      entry.remove();
    }
    let lower = state
      .map
      .range::<[u8], _>((Bound::Unbounded, Bound::Included(start.as_slice())))
      .next_back()
      .map(|(key, _)| key.clone());
    let mut stale_li = Vec::new();
    match lower {
      Some(key) => {
        for (candidate, old) in state.map.range(key..) {
          if !end.is_empty() && candidate.as_slice() >= end.as_slice() {
            break;
          }
          if old.id != meta.id && old.overlaps(&start, &end) {
            stale_li.push(candidate.clone());
          }
        }
      }
      None => {
        for (candidate, old) in state.map.iter() {
          if !end.is_empty() && candidate.as_slice() >= end.as_slice() {
            break;
          }
          if old.id != meta.id && old.overlaps(&start, &end) {
            stale_li.push(candidate.clone());
          }
        }
      }
    }
    for key in stale_li {
      if let Some(old) = state.map.remove(&key) {
        state.by_id.remove(&old.id);
        state.stamp.remove(&old.id);
      }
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
  }

  /// Inserts a batch of regions returned by one PD scan.
  pub fn insert_li(&mut self, meta_li: impl IntoIterator<Item = RegionMeta>) {
    for meta in meta_li {
      self.insert(meta);
    }
  }

  /// Evicts every region whose interval overlaps `[start, end)`.
  pub fn invalidate_range(&mut self, start: &[u8], end: &[u8]) {
    let mut state = self.state.borrow_mut();
    let lower = state
      .map
      .range::<[u8], _>((Bound::Unbounded, Bound::Included(start)))
      .next_back()
      .map(|(key, _)| key.clone());
    let mut stale_li = Vec::new();
    match lower {
      Some(key) => {
        for (candidate, meta) in state.map.range(key..) {
          if !end.is_empty() && candidate.as_slice() >= end {
            break;
          }
          if meta.overlaps(start, end) {
            stale_li.push(candidate.clone());
          }
        }
      }
      None => {
        for (candidate, meta) in state.map.iter() {
          if !end.is_empty() && candidate.as_slice() >= end {
            break;
          }
          if meta.overlaps(start, end) {
            stale_li.push(candidate.clone());
          }
        }
      }
    }
    for key in stale_li {
      if let Some(meta) = state.map.remove(&key) {
        state.by_id.remove(&meta.id);
        state.stamp.remove(&meta.id);
      }
    }
  }

  /// Evicts one region by identifier.
  pub fn invalidate(&mut self, region_id: u64) {
    self.state.borrow_mut().remove_by_id(region_id);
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
  }

  /// Records the latest bucket version of one region.
  pub fn set_bucket_version(&mut self, region_id: u64, version: u64) {
    self.update_meta(region_id, |meta| match meta.bucket.as_mut() {
      Some(bucket) => bucket.version = version,
      None => {
        meta.bucket = Some(BucketMeta {
          version,
          key_li: Vec::new(),
        });
      }
    });
  }

  /// Replaces the bucket boundaries after `BucketVersionNotMatch`.
  pub fn set_bucket(&mut self, region_id: u64, version: u64, key_li: Vec<Vec<u8>>) {
    self.update_meta(region_id, |meta| {
      meta.bucket = Some(BucketMeta { version, key_li });
    });
  }

  /// Drops the bucket boundaries so the next request skips bucket routing.
  pub fn clear_bucket(&mut self, region_id: u64) {
    self.update_meta(region_id, |meta| meta.bucket = None);
  }

  /// Applies `mutate` to the cached metadata of one region and re-indexes it.
  fn update_meta(&mut self, region_id: u64, mutate: impl FnOnce(&mut RegionMeta)) {
    let mut state = self.state.borrow_mut();
    let Some(old) = state.by_id.get(&region_id).cloned() else {
      return;
    };
    let mut meta = (*old).clone();
    mutate(&mut meta);
    let shared = Rc::new(meta);
    state
      .map
      .insert(shared.start_key.clone(), Rc::clone(&shared));
    state.by_id.insert(region_id, Rc::clone(&shared));
    state.stamp.entry(region_id).or_insert_with(|| Cell::new(0));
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

/// One in-flight region lookup keyed by the requested key.
///
/// The first caller becomes the leader and issues the PD request; later
/// callers receive a one-shot receiver and share the leader's result.
pub(crate) struct SingleFlight<T> {
  pending: RefCell<PendingMap<T>>,
}

impl<T> SingleFlight<T> {
  /// Creates an empty coalescer.
  pub fn new() -> Self {
    Self {
      pending: RefCell::new(HashMap::new()),
    }
  }

  /// Registers a follower for `key`, or returns `None` when the caller leads.
  pub fn wait(&self, key: &[u8]) -> Option<oneshot::Receiver<Result<T, &'static str>>> {
    let mut pending = self.pending.borrow_mut();
    match pending.get_mut(key) {
      Some(waiter_li) => {
        let (tx, rx) = oneshot::channel();
        waiter_li.push(tx);
        Some(rx)
      }
      None => {
        pending.insert(key.to_vec(), Vec::new());
        None
      }
    }
  }

  /// Publishes the leader result to every follower.
  pub fn complete(&self, key: &[u8], value: Result<T, &'static str>)
  where
    T: Clone,
  {
    let Some(waiter_li) = self.pending.borrow_mut().remove(key) else {
      return;
    };
    for tx in waiter_li {
      let _ = tx.send(value.clone());
    }
  }
}

impl<T> Default for SingleFlight<T> {
  fn default() -> Self {
    Self::new()
  }
}

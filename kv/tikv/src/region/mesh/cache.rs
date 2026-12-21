//! Bounded L2 region route cache owned by one shard core.

use core::{cell::Cell, ops::Bound};
use std::{
  cell::RefCell,
  collections::{BTreeMap, VecDeque},
};

use anydb_kv_proto::{metapb, pdpb};
use ihash::{HashMap, HashMapExt};

use super::super::{
  collect_overlap_keys_by,
  recover::{decode_region_bound, epoch_older},
};

/// One L2 route entry decoded for comparisons and kept in PD wire shape.
#[doc(hidden)]
pub struct L2Entry {
  pub id: u64,
  pub start: Vec<u8>,
  pub end: Vec<u8>,
  pub raw: pdpb::RegionResponse,
}

impl L2Entry {
  fn overlaps(&self, start: &[u8], end: &[u8]) -> bool {
    let upper_ok = self.end.is_empty() || start < self.end.as_slice();
    let lower_ok = end.is_empty() || self.start.as_slice() < end;
    upper_ok && lower_ok
  }

  fn ready(&self) -> bool {
    self
      .raw
      .leader
      .as_ref()
      .is_some_and(|peer| peer.store_id != 0)
  }

  fn epoch(&self) -> Option<&metapb::RegionEpoch> {
    self
      .raw
      .region
      .as_ref()
      .and_then(|region| region.region_epoch.as_ref())
  }

  fn older_than(&self, other: &Self) -> bool {
    match (self.epoch(), other.epoch()) {
      (Some(next), Some(current)) => epoch_older(next, current),
      _ => false,
    }
  }
}

/// Bounded L2 route table owned by one shard core.
#[doc(hidden)]
pub struct L2RouteCache {
  cap: usize,
  map: BTreeMap<Vec<u8>, L2Entry>,
  by_id: HashMap<u64, Vec<u8>>,
  stamp: HashMap<u64, Cell<u64>>,
  ring: RefCell<VecDeque<(u64, u64)>>,
  clock: Cell<u64>,
}

impl L2RouteCache {
  #[doc(hidden)]
  pub fn new(cap: usize) -> Self {
    Self {
      cap: cap.max(1),
      map: BTreeMap::new(),
      by_id: HashMap::new(),
      stamp: HashMap::new(),
      ring: RefCell::new(VecDeque::new()),
      clock: Cell::new(0),
    }
  }

  fn touch(&self, id: u64) {
    let next = self.clock.get().saturating_add(1);
    self.clock.set(next);
    if let Some(stamp) = self.stamp.get(&id) {
      stamp.set(next);
    }
    let mut ring = self.ring.borrow_mut();
    ring.push_back((next, id));
    let ring_cap = self.cap.saturating_mul(8).max(64);
    while ring.len() > ring_cap {
      ring.pop_front();
    }
  }

  fn remove_start(&mut self, start: &[u8]) {
    if let Some(entry) = self.map.remove(start) {
      if self
        .by_id
        .get(&entry.id)
        .is_some_and(|known| known.as_slice() == start)
      {
        self.by_id.remove(&entry.id);
      }
      self.stamp.remove(&entry.id);
    }
  }

  fn remove_id(&mut self, id: u64) {
    self.stamp.remove(&id);
    let Some(start) = self.by_id.remove(&id) else {
      return;
    };
    if self
      .map
      .get(start.as_slice())
      .is_some_and(|entry| entry.id == id)
    {
      self.map.remove(start.as_slice());
    }
  }

  fn evict_one(&mut self) -> bool {
    loop {
      let candidate = self.ring.borrow_mut().pop_front();
      let Some((stamp, region_id)) = candidate else {
        break;
      };
      if self.stamp.get(&region_id).map(Cell::get) == Some(stamp) {
        self.remove_id(region_id);
        return true;
      }
    }
    let victim = self.by_id.keys().next().copied();
    let Some(region_id) = victim else {
      return false;
    };
    self.remove_id(region_id);
    true
  }

  fn evict_to_capacity(&mut self) {
    while self.map.len() > self.cap && self.evict_one() {}
  }

  #[doc(hidden)]
  pub fn entry_len_for_test(&self) -> usize {
    self.map.len()
  }

  #[doc(hidden)]
  pub fn insert_entry(&mut self, entry: L2Entry) {
    if !entry.ready() {
      self.remove_id(entry.id);
      return;
    }
    if let Some(old_start) = self.by_id.get(&entry.id).cloned()
      && let Some(old) = self.map.get(old_start.as_slice())
      && entry.older_than(old)
    {
      return;
    }
    let overlap_key_li = collect_overlap_keys_by(
      &self.map,
      &entry.start,
      &entry.end,
      Some(entry.id),
      |old| old.id,
      |old, start, end| old.overlaps(start, end),
    );
    for key in &overlap_key_li {
      if let Some(old) = self.map.get(key.as_slice())
        && entry.older_than(old)
      {
        return;
      }
    }
    let id = entry.id;
    let start = entry.start.clone();
    self.remove_id(id);
    for key in overlap_key_li {
      self.remove_start(key.as_slice());
    }
    self.by_id.insert(id, start.clone());
    self.stamp.insert(id, Cell::new(0));
    self.map.insert(start, entry);
    self.touch(id);
    self.evict_to_capacity();
  }

  pub(super) fn insert_response(&mut self, resp: &pdpb::QueryRegionResponse) {
    for entry in resp.regions_by_id.values() {
      if let Some(decoded) = decode_entry(entry) {
        self.insert_entry(decoded);
      }
    }
  }

  pub(super) fn invalidate_region(&mut self, id: u64) {
    self.remove_id(id);
  }

  #[doc(hidden)]
  pub fn invalidate_range(&mut self, start: &[u8], end: &[u8]) {
    let stale = collect_overlap_keys_by(
      &self.map,
      start,
      end,
      None,
      |old| old.id,
      |old, start, end| old.overlaps(start, end),
    );
    for key in stale {
      self.remove_start(key.as_slice());
    }
  }

  fn lookup_id(&self, id: u64) -> Option<&L2Entry> {
    let start = self.by_id.get(&id)?;
    self
      .map
      .get(start.as_slice())
      .filter(|entry| entry.ready())
  }

  fn covering(&self, key: &[u8]) -> Option<&L2Entry> {
    let (_, entry) = self
      .map
      .range::<[u8], _>((Bound::Unbounded, Bound::Included(key)))
      .next_back()?;
    if entry.end.is_empty() || key < entry.end.as_slice() {
      entry.ready().then_some(entry)
    } else {
      None
    }
  }

  fn before(&self, key: &[u8]) -> Option<&L2Entry> {
    let (_, entry) = self
      .map
      .range::<[u8], _>((Bound::Unbounded, Bound::Excluded(key)))
      .next_back()?;
    let covers = entry.end.is_empty() || key <= entry.end.as_slice();
    (covers && entry.ready()).then_some(entry)
  }

  /// Resolves one PD query entirely from the node L2 table when possible.
  #[doc(hidden)]
  pub fn lookup(&self, req: &pdpb::QueryRegionRequest) -> Option<pdpb::QueryRegionResponse> {
    if req.key_li.is_empty() && req.prev_key_li.is_empty() && req.id_li.is_empty() {
      return None;
    }
    let need_bucket = req.need_bucket;
    let mut resp = pdpb::QueryRegionResponse::default();
    for raw in &req.key_li {
      let key = decode_region_bound(raw).ok()?;
      let entry = self.covering(&key)?;
      if need_bucket && entry.raw.bucket.is_none() {
        return None;
      }
      self.touch(entry.id);
      resp.key_id_map.push(entry.id);
      resp
        .regions_by_id
        .entry(entry.id)
        .or_insert_with(|| entry.raw.clone());
    }
    for raw in &req.prev_key_li {
      let key = decode_region_bound(raw).ok()?;
      let entry = self.before(&key)?;
      if need_bucket && entry.raw.bucket.is_none() {
        return None;
      }
      self.touch(entry.id);
      resp.prev_key_id_map.push(entry.id);
      resp
        .regions_by_id
        .entry(entry.id)
        .or_insert_with(|| entry.raw.clone());
    }
    for &id in &req.id_li {
      let entry = self.lookup_id(id)?;
      if need_bucket && entry.raw.bucket.is_none() {
        return None;
      }
      self.touch(entry.id);
      resp
        .regions_by_id
        .entry(entry.id)
        .or_insert_with(|| entry.raw.clone());
    }
    Some(resp)
  }
}

/// Decodes one raw PD region entry into an L2 resident.
fn decode_entry(entry: &pdpb::RegionResponse) -> Option<L2Entry> {
  let region = entry.region.as_ref()?;
  let start = decode_region_bound(&region.start_key).ok()?;
  let end = decode_region_bound(&region.end_key).ok()?;
  Some(L2Entry {
    id: region.id,
    start,
    end,
    raw: entry.clone(),
  })
}

//! Region layout, cache warming and range routing of the mock cluster.

use anydb_kv_proto::metapb;

use super::{MockCluster, MockRegion};
use crate::{
  backend::Route,
  region::{LocalRegionCache, RegionMeta},
};

impl MockCluster {
  /// Splits the region containing `at` and returns the new right-hand region.
  pub fn split_region(&self, at: &[u8]) -> Option<u64> {
    let mut state = self.state.borrow_mut();
    let key_li: Vec<Vec<u8>> = state
      .region
      .values()
      .filter(|region| region.contains(at))
      .map(|region| region.start_key.clone())
      .collect();
    let start = key_li.into_iter().next()?;
    let old = state.region.get(&start)?.clone();
    if at <= old.start_key.as_slice() || (!old.end_key.is_empty() && at >= old.end_key.as_slice()) {
      return None;
    }
    let new_id = state.next_region_id;
    state.next_region_id += 1;
    let mut left = old.clone();
    left.end_key = at.to_vec();
    let right = MockRegion {
      id: new_id,
      store_id: old.store_id,
      start_key: at.to_vec(),
      end_key: old.end_key,
    };
    state.region.insert(left.start_key.clone(), left);
    state.region.insert(right.start_key.clone(), right);
    state.region_gen = state.region_gen.wrapping_add(1);
    Some(new_id)
  }

  /// Removes every region, simulating a cold PD cache.
  pub fn clear_region(&self) {
    let mut state = self.state.borrow_mut();
    state.region.clear();
    state.region_gen = state.region_gen.wrapping_add(1);
  }

  /// Monotonic topology generation incremented on region split or clear.
  #[inline]
  pub(super) fn region_gen(&self) -> u64 {
    self.state.borrow().region_gen
  }

  /// Regions in start-key order.
  pub fn region_li(&self) -> Vec<MockRegion> {
    self.state.borrow().region.values().cloned().collect()
  }

  /// Number of regions overlapping `[start, end)`.
  pub fn region_cnt(&self, start: &[u8], end: &[u8]) -> usize {
    let state = self.state.borrow();
    state
      .region
      .values()
      .filter(|region| region.overlaps(start, end))
      .count()
  }

  /// Copies the current region layout into a fresh local cache.
  pub fn fill_cache(&self, cache: &mut LocalRegionCache) {
    let region_li = self.region_li();
    let mut meta_li = Vec::with_capacity(region_li.len());
    for region in region_li {
      let meta = metapb::Region {
        id: region.id,
        start_key: region.start_key.clone(),
        end_key: region.end_key.clone(),
        region_epoch: Some(metapb::RegionEpoch {
          conf_ver: 1,
          version: 1,
        }),
        peer_li: Vec::new(),
        encryption_meta: Vec::new(),
        is_in_flashback: false,
        flashback_start_ts: 0,
      };
      let leader = metapb::Peer {
        id: 0,
        store_id: region.store_id,
        role: 0,
        is_witness: false,
      };
      meta_li.push(RegionMeta::from_pd(&meta, Some(&leader)));
    }
    cache.insert_li(meta_li);
  }

  /// Fills the cache with at most `max_region` contiguous regions from `start`.
  ///
  /// A bounded cache cannot hold a wide range at once, so the routing path
  /// warms one contiguous chunk at a time instead of the whole range.
  pub fn fill_cache_prefix(
    &self,
    cache: &mut LocalRegionCache,
    start: &[u8],
    end: &[u8],
    max_region: usize,
  ) {
    let region_li = self.region_li();
    let mut selected = Vec::new();
    let mut cursor = start.to_vec();
    while selected.len() < max_region && (end.is_empty() || cursor.as_slice() < end) {
      let Some(region) = region_li.iter().find(|region| {
        region.start_key.as_slice() <= cursor.as_slice() && region.contains(&cursor)
      }) else {
        break;
      };
      let next = if region.end_key.is_empty() {
        None
      } else {
        Some(region.end_key.clone())
      };
      selected.push(region_meta(region));
      match next {
        Some(next) if next.as_slice() > cursor.as_slice() => cursor = next,
        _ => break,
      }
    }
    cache.insert_li(selected);
  }

  /// Fills the cache with at most `max_region` contiguous regions ending at
  /// `upper`, inserted in ascending key order.
  pub fn fill_cache_suffix(
    &self,
    cache: &mut LocalRegionCache,
    lower: &[u8],
    upper: &[u8],
    max_region: usize,
  ) {
    let region_li = self.region_li();
    let mut selected = Vec::new();
    let mut cursor = upper.to_vec();
    while selected.len() < max_region && lower < cursor.as_slice() {
      let Some(region) = region_li.iter().rev().find(|region| {
        region.start_key.as_slice() < cursor.as_slice()
          && (region.end_key.is_empty() || region.end_key.as_slice() >= cursor.as_slice())
      }) else {
        break;
      };
      let next = if region.start_key.is_empty() {
        None
      } else {
        Some(region.start_key.clone())
      };
      selected.push(region_meta(region));
      match next {
        Some(next) if next.as_slice() < cursor.as_slice() => cursor = next,
        _ => break,
      }
    }
    selected.reverse();
    cache.insert_li(selected);
  }

  /// Splits `[start, end)` across the simulated regions.
  pub fn route(&self, start: &[u8], end: &[u8]) -> Vec<Route> {
    let state = self.state.borrow();
    let mut out = Vec::new();
    for region in state.region.values() {
      if !region.overlaps(start, end) {
        continue;
      }
      let sub_start = if start > region.start_key.as_slice() {
        start.to_vec()
      } else {
        region.start_key.clone()
      };
      let sub_end = if region.end_key.is_empty() || region.end_key.as_slice() > end {
        end.to_vec()
      } else {
        region.end_key.clone()
      };
      if sub_end.is_empty() || sub_start.as_slice() < sub_end.as_slice() {
        out.push(Route {
          start: sub_start,
          end: sub_end,
          region_id: region.id,
          store_id: region.store_id,
        });
      }
    }
    out
  }
}

/// Builds routing metadata from one simulated region.
fn region_meta(region: &MockRegion) -> RegionMeta {
  let meta = metapb::Region {
    id: region.id,
    start_key: region.start_key.clone(),
    end_key: region.end_key.clone(),
    region_epoch: Some(metapb::RegionEpoch {
      conf_ver: 1,
      version: 1,
    }),
    peer_li: Vec::new(),
    encryption_meta: Vec::new(),
    is_in_flashback: false,
    flashback_start_ts: 0,
  };
  let leader = metapb::Peer {
    id: 0,
    store_id: region.store_id,
    role: 0,
    is_witness: false,
  };
  RegionMeta::from_pd(&meta, Some(&leader))
}

//! Point routing over PD 9 BatchScanRegions.

use std::rc::Rc;

use anydb_kv_proto::pdpb::{PdKeyRange, PdRegion};
use anydb_tuple::encode_memcmp;

use super::{TiKvClient, decode_region_bound};
use crate::{
  error::{KvError, KvResult},
  region::{BucketMeta, PREFETCH_REGION_CNT, RegionMeta},
};

/// Bound the combined encoded point boundaries per PD request.
const BOUNDARY_BYTES: usize = 512 * 1024;

pub(super) fn decode_route(entry: PdRegion) -> KvResult<Option<RegionMeta>> {
  // PD 9 sends an empty peer while the region is electing a leader.
  let Some(leader) = entry.leader.filter(|peer| peer.store_id != 0) else {
    return Ok(None);
  };
  let region = entry
    .region
    .ok_or(KvError::RegionError("missing PD region"))?;
  let mut meta = RegionMeta::from_pd_owned(region, Some(leader));
  meta.start_key = decode_region_bound(&meta.start_key)?;
  meta.end_key = decode_region_bound(&meta.end_key)?;
  meta.bucket = entry.bucket.as_ref().map(BucketMeta::from_pd);
  Ok(Some(meta))
}

/// PD compares encoded bytes. Appending zero gives the exclusive successor
/// of that exact byte string, even for binary keys ending in 0xff.
fn point_range(key: &[u8]) -> PdKeyRange {
  let mut start_key = Vec::with_capacity(key.len() + key.len() / 8 + 9);
  encode_memcmp(key, &mut start_key);
  let mut end_key = Vec::with_capacity(start_key.len() + 1);
  end_key.extend_from_slice(&start_key);
  end_key.push(0);
  PdKeyRange { start_key, end_key }
}

impl TiKvClient {
  /// Pin hits before any await. Only misses are sorted and sent to PD.
  /// The owning iterator preserves input order and duplicate positions.
  pub(super) async fn resolve_batch(
    &self,
    key_ref_li: &[Vec<u8>],
  ) -> KvResult<impl Iterator<Item = KvResult<Rc<RegionMeta>>> + use<>> {
    let mut route_li = Vec::with_capacity(key_ref_li.len());
    let mut miss_li = Vec::new();
    {
      let cache = self.cache().borrow();
      for (idx, key) in key_ref_li.iter().enumerate() {
        let route = cache.find(key);
        if route.is_none() {
          miss_li.push((key.as_slice(), idx));
        }
        route_li.push(route);
      }
    }
    miss_li.sort_unstable_by_key(|&(key, _)| key);
    let mut rest = miss_li.as_slice();
    while let Some(&(first, _)) = rest.first() {
      let mut range_li = Vec::new();
      let mut bytes = 0;
      let mut previous = None;
      let mut count = 0;
      for &(key, _) in rest {
        if previous != Some(key) {
          let size = (key.len() / 8 + 1) * 18 + 1;
          if range_li.len() == PREFETCH_REGION_CNT as usize || bytes + size > BOUNDARY_BYTES {
            break;
          }
          range_li.push(point_range(key));
          bytes += size;
          previous = Some(key);
        }
        count += 1;
      }
      let target = rest.len() - count.max(1);
      // Consume the full covered prefix, including points beyond this request.
      // A million cold keys in one region still need just one PD round trip.
      let mut assign = |meta: Rc<RegionMeta>| {
        while let Some((&(key, idx), tail)) = rest.split_first()
          && meta.contains(key)
        {
          route_li[idx] = Some(Rc::clone(&meta));
          rest = tail;
        }
      };
      if range_li.len() <= 1 {
        assign(self.region_for_async(first).await?);
      } else {
        let entry_li = self
          .transport
          .pd()
          .scan_region_li(range_li, PREFETCH_REGION_CNT, true)
          .await?;
        let mut cache = self.cache().borrow_mut();
        for entry in entry_li {
          if let Some(meta) = decode_route(entry)? {
            assign(cache.insert_route(meta));
          }
        }
      }
      if rest.len() > target {
        return Err(KvError::RegionError("PD did not cover all requested keys"));
      }
    }
    Ok(
      route_li
        .into_iter()
        .map(|meta| meta.ok_or(KvError::RegionError("missing point route"))),
    )
  }
}

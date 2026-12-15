//! Recovery of one TiKV region error into the routing cache.

use anydb_kv_proto::{errorpb, metapb};
use anydb_tuple::decode_memcmp;

use super::{LocalRegionCache, RegionMeta};

/// What one region error recovered from the routing cache.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RegionRecovery {
  /// `NotLeader` supplied a new leader peer.
  LeaderChanged,
  /// `EpochNotMatch` supplied the current region list.
  EpochChanged,
  /// `BucketVersionNotMatch` supplied new bucket boundaries.
  BucketChanged,
  /// The routed replica has not applied enough data.
  DataNotReady,
  /// The error carries no recovery data and the entry was evicted.
  Invalidated,
  /// The store rejected the request under load or flow control while the
  /// cached route stays valid; the entry must not be evicted or refreshed.
  Overloaded,
  /// Any other region error.
  Unrecovered,
}

/// Applies one TiKV region error to the routing cache.
///
/// `NotLeader` and `EpochNotMatch` carry everything needed to update the cache
/// inline, so recovery costs zero PD RPCs; only a topology error without
/// recovery data evicts the stale interval, while store-side overload and
/// readiness rejections keep the cached route intact.
pub fn recover_region_error(
  cache: &mut LocalRegionCache,
  meta: &RegionMeta,
  error: &errorpb::Error,
) -> RegionRecovery {
  if let Some(not_leader) = error.not_leader.as_ref() {
    match not_leader.leader.as_ref().filter(|peer| peer.store_id != 0) {
      Some(leader) => {
        cache.set_leader(meta.id, leader);
        RegionRecovery::LeaderChanged
      }
      None => {
        cache.invalidate(meta.id);
        RegionRecovery::Invalidated
      }
    }
  } else if let Some(epoch) = error.epoch_not_match.as_ref() {
    if epoch.current_region_li.is_empty() {
      cache.invalidate(meta.id);
      return RegionRecovery::Invalidated;
    }
    let mut insert_li = Vec::with_capacity(epoch.current_region_li.len());
    for region in &epoch.current_region_li {
      // Never route to a witness, learner, or zero-store replica: none serves
      // reads or writes. Preserve the peer role instead of flattening to voter.
      let leader = region
        .peer_li
        .iter()
        .filter(|peer| {
          peer.store_id != 0 && !peer.is_witness && peer.role != metapb::PeerRole::Learner as i32
        })
        .find(|peer| peer.store_id == meta.store_id)
        .or_else(|| {
          region.peer_li.iter().find(|peer| {
            peer.store_id != 0 && !peer.is_witness && peer.role != metapb::PeerRole::Learner as i32
          })
        })
        .copied();
      let start_key = decode_region_key(&region.start_key);
      let end_key = decode_region_key(&region.end_key);
      if leader.is_none() {
        cache.invalidate_range(&start_key, &end_key);
        cache.invalidate(region.id);
        continue;
      }
      let mut next = RegionMeta::from_pd(region, leader.as_ref());
      next.start_key = start_key;
      next.end_key = end_key;
      insert_li.push(next);
    }
    if insert_li.is_empty() {
      cache.invalidate(meta.id);
      return RegionRecovery::Invalidated;
    }
    cache.insert_li(insert_li);
    RegionRecovery::EpochChanged
  } else if let Some(bucket) = error.bucket_version_not_match.as_ref() {
    let key_li = bucket
      .key_li
      .iter()
      .map(|raw| decode_region_key(raw))
      .collect();
    cache.set_bucket(meta.id, bucket.version, key_li);
    RegionRecovery::BucketChanged
  } else if error.data_is_not_ready.is_some() {
    RegionRecovery::DataNotReady
  } else if error.server_is_busy.is_some()
    || error.max_timestamp_not_synced.is_some()
    || error.read_index_not_ready.is_some()
    || error.disk_full.is_some()
  {
    // Store-side backpressure and readiness signals prove nothing about the
    // region mapping. Evicting the healthy route would force a PD refresh on
    // every overloaded reply and multiply load during a busy period.
    RegionRecovery::Overloaded
  } else if error.region_not_found.is_some()
    || error.key_not_in_region.is_some()
    || error.store_not_match.is_some()
    || error.mismatch_peer_id.is_some()
    || error.is_witness.is_some()
  {
    // These errors prove the cached store/peer mapping is stale; keeping the
    // entry would route the retry to the same wrong replica forever.
    cache.invalidate(meta.id);
    RegionRecovery::Invalidated
  } else {
    RegionRecovery::Unrecovered
  }
}

/// Whether `next` is strictly older than `current`.
#[inline]
pub(super) fn epoch_older(next: &metapb::RegionEpoch, current: &metapb::RegionEpoch) -> bool {
  next.version < current.version
    || (next.version == current.version && next.conf_ver < current.conf_ver)
}

/// Decodes one keyspace response key, tolerating plain physical keys.
///
/// An empty slice stays empty, and a memcomparable frame is only trusted when
/// it consumes the whole input; otherwise the raw bytes are a plain key.
pub(super) fn decode_region_key(raw: &[u8]) -> Vec<u8> {
  if raw.is_empty() {
    return Vec::new();
  }
  match decode_memcmp(raw) {
    Ok((decoded, consumed)) if consumed == raw.len() => decoded,
    _ => raw.to_vec(),
  }
}

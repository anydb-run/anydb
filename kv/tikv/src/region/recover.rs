//! Recovery of one TiKV region error into the routing cache.

use anydb_kv_proto::{errorpb, metapb};
use anydb_tuple::decode_memcmp;

use super::{LocalRegionCache, RegionMeta};
use crate::error::{KvError, KvResult};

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
) -> KvResult<RegionRecovery> {
  if let Some(not_leader) = error.not_leader.as_ref() {
    Ok(
      match not_leader.leader.as_ref().filter(|peer| peer.store_id != 0) {
        Some(leader) => {
          cache.set_leader(meta.id, leader);
          RegionRecovery::LeaderChanged
        }
        None => {
          cache.invalidate(meta.id);
          RegionRecovery::Invalidated
        }
      },
    )
  } else if let Some(epoch) = error.epoch_not_match.as_ref() {
    if epoch.current_region_li.is_empty() {
      cache.invalidate(meta.id);
      return Ok(RegionRecovery::Invalidated);
    }
    // Decode every boundary before touching the cache so one malformed bound
    // rejects the whole response without inserting a partial route.
    let bound_li = epoch
      .current_region_li
      .iter()
      .map(|region| {
        Ok((
          decode_region_bound(&region.start_key)?,
          decode_region_bound(&region.end_key)?,
        ))
      })
      .collect::<KvResult<Vec<_>>>()?;
    let mut insert_li = Vec::with_capacity(epoch.current_region_li.len());
    for (region, (start_key, end_key)) in epoch.current_region_li.iter().zip(bound_li) {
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
      return Ok(RegionRecovery::Invalidated);
    }
    cache.insert_li(insert_li);
    Ok(RegionRecovery::EpochChanged)
  } else if let Some(bucket) = error.bucket_version_not_match.as_ref() {
    let key_li = bucket
      .key_li
      .iter()
      .map(|raw| decode_region_bound(raw))
      .collect::<KvResult<Vec<_>>>()?;
    cache.set_bucket(meta.id, bucket.version, key_li);
    Ok(RegionRecovery::BucketChanged)
  } else if error.data_is_not_ready.is_some() {
    Ok(RegionRecovery::DataNotReady)
  } else if error.server_is_busy.is_some()
    || error.max_timestamp_not_synced.is_some()
    || error.read_index_not_ready.is_some()
    || error.disk_full.is_some()
  {
    // Store-side backpressure and readiness signals prove nothing about the
    // region mapping. Evicting the healthy route would force a PD refresh on
    // every overloaded reply and multiply load during a busy period.
    Ok(RegionRecovery::Overloaded)
  } else if error.region_not_found.is_some()
    || error.key_not_in_region.is_some()
    || error.store_not_match.is_some()
    || error.mismatch_peer_id.is_some()
    || error.is_witness.is_some()
  {
    // These errors prove the cached store/peer mapping is stale; keeping the
    // entry would route the retry to the same wrong replica forever.
    cache.invalidate(meta.id);
    Ok(RegionRecovery::Invalidated)
  } else {
    Ok(RegionRecovery::Unrecovered)
  }
}

/// Whether `next` is strictly older than `current`.
#[inline]
pub(super) fn epoch_older(next: &metapb::RegionEpoch, current: &metapb::RegionEpoch) -> bool {
  next.version < current.version
    || (next.version == current.version && next.conf_ver < current.conf_ver)
}

/// Decodes one region or bucket bound, requiring a whole memcmp-encoded key.
///
/// An empty bound is the unbounded end of the last region. Anything else must
/// be one complete memcmp group: a partial or plain key would silently shift
/// the routing cache onto the wrong interval.
pub(crate) fn decode_region_bound(raw: &[u8]) -> KvResult<Vec<u8>> {
  if raw.is_empty() {
    return Ok(Vec::new());
  }
  let (decoded, consumed) =
    decode_memcmp(raw).map_err(|_| KvError::RegionError("malformed region bound key"))?;
  if consumed != raw.len() {
    return Err(KvError::RegionError("trailing bytes in region bound key"));
  }
  Ok(decoded)
}

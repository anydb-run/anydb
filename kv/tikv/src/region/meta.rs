//! Region and bucket routing metadata.

use std::cell::RefCell;

use prost::bytes::Bytes;

use super::*;

/// Key/value pairs of one bucket split.
type PairLi = Vec<(Vec<u8>, Vec<u8>)>;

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
  pub fn from_pd(bucket: &metapb::Buckets) -> KvResult<Self> {
    Ok(Self {
      version: bucket.version,
      key_li: bucket
        .key_li
        .iter()
        .map(|raw| decode_region_bound(raw))
        .collect::<KvResult<Vec<_>>>()?,
    })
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
#[derive(Debug, Clone)]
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
  /// Cached preencoded leader context wire bytes keyed by request invariants.
  #[doc(hidden)]
  pub context_cache: RefCell<Option<(u128, Bytes)>>,
}

impl PartialEq for RegionMeta {
  fn eq(&self, other: &Self) -> bool {
    self.id == other.id
      && self.start_key == other.start_key
      && self.end_key == other.end_key
      && self.epoch == other.epoch
      && self.leader == other.leader
      && self.peer_li == other.peer_li
      && self.term == other.term
      && self.store_id == other.store_id
      && self.bucket == other.bucket
  }
}

impl Eq for RegionMeta {}

impl RegionMeta {
  /// Whether one peer is a routable voter replica.
  ///
  /// Learner replicas, witnesses and peers whose store has not been assigned
  /// yet must never receive routed reads or writes.
  #[inline]
  pub(crate) const fn is_routable_voter(peer: &metapb::Peer) -> bool {
    peer.store_id != 0 && !peer.is_witness && peer.role != metapb::PeerRole::Learner as i32
  }

  /// Builds routing metadata from one PD region and its leader.
  pub fn from_pd(region: &metapb::Region, leader: Option<&metapb::Peer>) -> Self {
    Self::from_pd_owned(region.clone(), leader.cloned())
  }

  /// Moves the peer list and encoded bounds out of a PD response.
  pub(crate) fn from_pd_owned(region: metapb::Region, leader: Option<metapb::Peer>) -> Self {
    Self {
      id: region.id,
      start_key: region.start_key,
      end_key: region.end_key,
      epoch: region.region_epoch.unwrap_or(metapb::RegionEpoch {
        conf_ver: 0,
        version: 0,
      }),
      store_id: leader.as_ref().map_or(0, |peer| peer.store_id),
      leader,
      peer_li: region.peer_li,
      term: 0,
      bucket: None,
      context_cache: RefCell::default(),
    }
  }

  /// Returns cached preencoded context wire bytes matching `key`.
  pub(crate) fn cached_context(&self, key: u128) -> Option<Bytes> {
    let guard = self.context_cache.borrow();
    guard
      .as_ref()
      .filter(|(cached_key, _)| *cached_key == key)
      .map(|(_, wire)| wire.clone())
  }

  /// Stores preencoded context wire bytes for `key`.
  pub(crate) fn cache_context(&self, key: u128, wire: Bytes) {
    *self.context_cache.borrow_mut() = Some((key, wire));
  }

  /// Picks the peer serving `mode`, round-robin across non-leader replicas for follower/stale reads.
  pub fn select_peer(&self, mode: ReadMode, cursor: usize) -> Option<&metapb::Peer> {
    if mode.is_follower() || mode.is_stale() {
      let leader_id = self.leader.as_ref().map(|peer| peer.id);
      let follower_cnt = self
        .peer_li
        .iter()
        .filter(|peer| Some(peer.id) != leader_id && Self::is_routable_voter(peer))
        .count();
      if follower_cnt > 0 {
        return self
          .peer_li
          .iter()
          .filter(|peer| Some(peer.id) != leader_id && Self::is_routable_voter(peer))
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

  /// Whether this metadata carries a routable leader peer (`store_id != 0`).
  #[inline]
  pub fn has_leader(&self) -> bool {
    self.store_id != 0 && self.leader.as_ref().is_some_and(|peer| peer.store_id != 0)
  }

  /// Whether this region intersects the half-open range `[start, end)`.
  #[inline]
  pub fn overlaps(&self, start: &[u8], end: &[u8]) -> bool {
    let upper_ok = self.end_key.is_empty() || start < self.end_key.as_slice();
    let lower_ok = end.is_empty() || self.start_key.as_slice() < end;
    upper_ok && lower_ok
  }
}

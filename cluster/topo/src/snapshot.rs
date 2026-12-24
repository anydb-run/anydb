//! Lossless topology snapshot carrying slot table, replacement chain, and tombstone watermark.

use anydb_spi_cluster::{MemberInfo, NodeRoleMask};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId, TopoVer};
use icode::{Decode, Encode};
use memento_hash::NodeRingSnapshot;

use crate::{
  error::{TopoErr, TopoResult},
  types::{
    OwnerOverride, WireEndpoint, WireLocality, WireOverride, from_wire_endpoint_li,
    from_wire_locality, from_wire_override, state_from_u8, state_to_u8, to_wire_endpoint_li,
    to_wire_locality, to_wire_override,
  },
};

/// Active shard override record in [`TopoSnapshot`].
pub type SnapShardOverride = (ShardId, OwnerOverride, TopoVer);
/// Active shard tombstone record in [`TopoSnapshot`].
pub type SnapShardTombstone = (ShardId, Epoch, TopoVer);
/// Active prefix override record in [`TopoSnapshot`].
pub type SnapPrefixOverride = (Vec<u8>, ShardId, OwnerOverride, TopoVer);
/// Active prefix tombstone record in [`TopoSnapshot`].
pub type SnapPrefixTombstone = (Vec<u8>, Epoch, TopoVer);

/// Self-contained topology snapshot used for offline catch-up and restart recovery.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopoSnapshot {
  /// Contiguous topology commit version covered by this snapshot.
  pub ver: TopoVer,
  /// Monotonic tombstone watermark; deltas at or below this version are rejected.
  pub tombstone_gc_ver: TopoVer,
  /// Explicit MementoHash ring slot table and LIFO replacement chain over `Active && DATA`-ready nodes.
  pub ring: Option<NodeRingSnapshot>,
  /// All known member records sorted by `NodeId`.
  pub member_li: Vec<MemberInfo>,
  /// Active shard overrides sorted by `ShardId`, paired with the commit version that installed them.
  pub shard_override_li: Vec<SnapShardOverride>,
  /// Retained shard tombstones strictly newer than `tombstone_gc_ver`.
  pub shard_tombstone_li: Vec<SnapShardTombstone>,
  /// Active prefix overrides sorted by raw prefix bytes, paired with target shard and commit version.
  pub prefix_override_li: Vec<SnapPrefixOverride>,
  /// Retained prefix tombstones strictly newer than `tombstone_gc_ver`.
  pub prefix_tombstone_li: Vec<SnapPrefixTombstone>,
  /// Per-shard highest epoch watermark surviving prefix moves and tombstone GC.
  pub shard_max_epoch_li: Vec<(ShardId, Epoch)>,
}

#[derive(Encode, Decode)]
struct WireMember {
  id: u64,
  incarnation: u64,
  locality: WireLocality,
  endpoint_li: Vec<WireEndpoint>,
  state: u8,
  roles: u16,
  ready_roles: u16,
  ver: u64,
  last_seen_ms: u64,
}

#[derive(Encode, Decode)]
struct WirePrefixOverride {
  prefix: Vec<u8>,
  target_shard: u64,
  entry: WireOverride,
  ver: u64,
}

#[derive(Encode, Decode)]
struct WirePrefixTombstone {
  prefix: Vec<u8>,
  epoch: u64,
  ver: u64,
}

#[derive(Encode, Decode)]
struct WireTopoSnapshot {
  version: u8,
  ver: u64,
  tombstone_gc_ver: u64,
  ring: Option<NodeRingSnapshot>,
  member_li: Vec<WireMember>,
  shard_override_li: Vec<(u64, WireOverride, u64)>,
  shard_tombstone_li: Vec<(u64, u64, u64)>,
  prefix_override_li: Vec<WirePrefixOverride>,
  prefix_tombstone_li: Vec<WirePrefixTombstone>,
  shard_max_epoch_li: Vec<(u64, u64)>,
}

const SNAP_VERSION: u8 = 4;

impl TopoSnapshot {
  /// Encodes this snapshot into a deterministic `icode` binary payload.
  pub fn encode(&self) -> Vec<u8> {
    let wire = WireTopoSnapshot {
      version: SNAP_VERSION,
      ver: self.ver.0,
      tombstone_gc_ver: self.tombstone_gc_ver.0,
      ring: self.ring.clone(),
      member_li: self
        .member_li
        .iter()
        .map(|m| WireMember {
          id: m.id.0,
          incarnation: m.incarnation,
          locality: to_wire_locality(m.locality),
          endpoint_li: to_wire_endpoint_li(&m.endpoint_li),
          state: state_to_u8(m.state),
          roles: m.roles.raw(),
          ready_roles: m.ready_roles.raw(),
          ver: m.ver.0,
          last_seen_ms: m.last_seen_ms.0,
        })
        .collect(),
      shard_override_li: self
        .shard_override_li
        .iter()
        .map(|(s, o, v)| (s.0, to_wire_override(o), v.0))
        .collect(),
      shard_tombstone_li: self
        .shard_tombstone_li
        .iter()
        .map(|(s, e, v)| (s.0, e.0, v.0))
        .collect(),
      prefix_override_li: self
        .prefix_override_li
        .iter()
        .map(|(p, ts, o, v)| WirePrefixOverride {
          prefix: p.clone(),
          target_shard: ts.0,
          entry: to_wire_override(o),
          ver: v.0,
        })
        .collect(),
      prefix_tombstone_li: self
        .prefix_tombstone_li
        .iter()
        .map(|(p, e, v)| WirePrefixTombstone {
          prefix: p.clone(),
          epoch: e.0,
          ver: v.0,
        })
        .collect(),
      shard_max_epoch_li: self
        .shard_max_epoch_li
        .iter()
        .map(|(s, e)| (s.0, e.0))
        .collect(),
    };
    icode::encode(&wire)
  }

  /// Decodes a [`TopoSnapshot`] from an `icode` binary payload.
  pub fn decode(bytes: &[u8]) -> TopoResult<Self> {
    let wire: WireTopoSnapshot =
      icode::decode(bytes).map_err(|_| TopoErr::Codec("decode failed"))?;
    if wire.version != SNAP_VERSION {
      return Err(TopoErr::Codec("unsupported snapshot version"));
    }
    let mut member_li = Vec::with_capacity(wire.member_li.len());
    for m in wire.member_li {
      member_li.push(MemberInfo {
        id: NodeId(m.id),
        incarnation: m.incarnation,
        locality: from_wire_locality(m.locality)?,
        endpoint_li: from_wire_endpoint_li(m.endpoint_li)?,
        state: state_from_u8(m.state)?,
        roles: NodeRoleMask::from_raw(m.roles),
        ready_roles: NodeRoleMask::from_raw(m.ready_roles),
        ver: TopoVer(m.ver),
        last_seen_ms: DeadlineMs(m.last_seen_ms),
      });
    }
    let mut shard_override_li = Vec::with_capacity(wire.shard_override_li.len());
    for (s, o, v) in wire.shard_override_li {
      shard_override_li.push((ShardId(s), from_wire_override(o)?, TopoVer(v)));
    }
    let shard_tombstone_li = wire
      .shard_tombstone_li
      .into_iter()
      .map(|(s, e, v)| (ShardId(s), Epoch(e), TopoVer(v)))
      .collect();
    let mut prefix_override_li = Vec::with_capacity(wire.prefix_override_li.len());
    for item in wire.prefix_override_li {
      prefix_override_li.push((
        item.prefix,
        ShardId(item.target_shard),
        from_wire_override(item.entry)?,
        TopoVer(item.ver),
      ));
    }
    let prefix_tombstone_li = wire
      .prefix_tombstone_li
      .into_iter()
      .map(|item| (item.prefix, Epoch(item.epoch), TopoVer(item.ver)))
      .collect();
    let shard_max_epoch_li = wire
      .shard_max_epoch_li
      .into_iter()
      .map(|(s, e)| (ShardId(s), Epoch(e)))
      .collect();
    Ok(Self {
      ver: TopoVer(wire.ver),
      tombstone_gc_ver: TopoVer(wire.tombstone_gc_ver),
      ring: wire.ring,
      member_li,
      shard_override_li,
      shard_tombstone_li,
      prefix_override_li,
      prefix_tombstone_li,
      shard_max_epoch_li,
    })
  }
}

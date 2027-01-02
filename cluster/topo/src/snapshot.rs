//! Lossless topology snapshot carrying slot table, replacement chain, and tombstone watermark.

use anydb_spi_cluster::MemberInfo;
use anydb_spi_type::{Epoch, ShardId, TopoVer};
use icode::{Decode, Encode};
use memento_hash::NodeRingSnapshot;

use crate::{
  error::{TopoErr, TopoResult},
  types::{
    OwnerOverride, WireMember, WireOverride, from_wire_override, member_from_wire, member_to_wire,
    to_wire_override, validate_member_invariants,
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

/// Wire representation of a versioned member inside [`WireTopoSnapshot`].
#[derive(Debug, Clone, PartialEq, Eq, Default, Encode, Decode)]
#[icode(default)]
pub struct WireSnapshotMember {
  /// Encoded member record.
  pub member: WireMember,
  /// Commit version at which the member was last updated.
  pub ver: u64,
}

/// Wire representation of an active shard override inside [`WireTopoSnapshot`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Encode, Decode)]
#[icode(default)]
pub struct WireShardOverride {
  /// Target shard id.
  pub shard: u64,
  /// Override entry.
  pub entry: WireOverride,
  /// Commit version that installed this override.
  pub ver: u64,
}

/// Wire representation of a shard tombstone inside [`WireTopoSnapshot`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Encode, Decode)]
#[icode(default)]
pub struct WireShardTombstone {
  /// Target shard id.
  pub shard: u64,
  /// Deleted epoch watermark.
  pub epoch: u64,
  /// Commit version that wrote this tombstone.
  pub ver: u64,
}

/// Wire representation of an active prefix override inside [`WireTopoSnapshot`].
#[derive(Debug, Clone, PartialEq, Eq, Default, Encode, Decode)]
#[icode(default)]
pub struct WirePrefixOverride {
  /// Key prefix bytes.
  pub prefix: Vec<u8>,
  /// Isolated destination shard id.
  pub target_shard: u64,
  /// Override entry.
  pub entry: WireOverride,
  /// Commit version that installed this override.
  pub ver: u64,
}

/// Wire representation of a prefix tombstone inside [`WireTopoSnapshot`].
#[derive(Debug, Clone, PartialEq, Eq, Default, Encode, Decode)]
#[icode(default)]
pub struct WirePrefixTombstone {
  /// Key prefix bytes.
  pub prefix: Vec<u8>,
  /// Deleted epoch watermark.
  pub epoch: u64,
  /// Commit version that wrote this tombstone.
  pub ver: u64,
}

/// Wire representation of per-shard highest epoch watermark inside [`WireTopoSnapshot`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Encode, Decode)]
#[icode(default)]
pub struct WireShardMaxEpoch {
  /// Target shard id.
  pub shard: u64,
  /// Monotonic highest epoch observed for `shard`.
  pub epoch: u64,
}

/// Lossless `icode` wire format for [`TopoSnapshot`].
#[derive(Debug, Clone, PartialEq, Eq, Default, Encode, Decode)]
#[icode(default)]
pub struct WireTopoSnapshot {
  /// Contiguous topology commit version covered by this snapshot.
  pub ver: u64,
  /// Monotonic tombstone watermark.
  pub tombstone_gc_ver: u64,
  /// Optional explicit ring snapshot.
  pub ring: Option<NodeRingSnapshot>,
  /// Snapshot members.
  pub member_li: Vec<WireSnapshotMember>,
  /// Active shard overrides.
  pub shard_override_li: Vec<WireShardOverride>,
  /// Retained shard tombstones.
  pub shard_tombstone_li: Vec<WireShardTombstone>,
  /// Active prefix overrides.
  pub prefix_override_li: Vec<WirePrefixOverride>,
  /// Retained prefix tombstones.
  pub prefix_tombstone_li: Vec<WirePrefixTombstone>,
  /// Highest epoch watermarks per shard.
  pub shard_max_epoch_li: Vec<WireShardMaxEpoch>,
}

impl TopoSnapshot {
  /// Converts this snapshot into its typed `icode` wire representation.
  pub fn to_wire(&self) -> WireTopoSnapshot {
    WireTopoSnapshot {
      ver: self.ver.0,
      tombstone_gc_ver: self.tombstone_gc_ver.0,
      ring: self.ring.clone(),
      member_li: self
        .member_li
        .iter()
        .map(|m| WireSnapshotMember {
          member: member_to_wire(m),
          ver: m.ver.0,
        })
        .collect(),
      shard_override_li: self
        .shard_override_li
        .iter()
        .map(|(s, o, v)| WireShardOverride {
          shard: s.0,
          entry: to_wire_override(o),
          ver: v.0,
        })
        .collect(),
      shard_tombstone_li: self
        .shard_tombstone_li
        .iter()
        .map(|(s, e, v)| WireShardTombstone {
          shard: s.0,
          epoch: e.0,
          ver: v.0,
        })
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
        .map(|(s, e)| WireShardMaxEpoch {
          shard: s.0,
          epoch: e.0,
        })
        .collect(),
    }
  }

  /// Validates and restores a [`TopoSnapshot`] from its `icode` wire representation.
  pub fn from_wire(wire: WireTopoSnapshot) -> TopoResult<Self> {
    let mut member_li = Vec::with_capacity(wire.member_li.len());
    for item in wire.member_li {
      let member = member_from_wire(item.member, TopoVer(item.ver))?;
      validate_member_invariants(
        &member.endpoint_li,
        member.roles,
        member.ready_roles,
        member.state,
      )?;
      member_li.push(member);
    }
    let mut shard_override_li = Vec::with_capacity(wire.shard_override_li.len());
    for item in wire.shard_override_li {
      shard_override_li.push((
        ShardId(item.shard),
        from_wire_override(item.entry)?,
        TopoVer(item.ver),
      ));
    }
    let shard_tombstone_li = wire
      .shard_tombstone_li
      .into_iter()
      .map(|item| (ShardId(item.shard), Epoch(item.epoch), TopoVer(item.ver)))
      .collect();
    let mut prefix_override_li = Vec::with_capacity(wire.prefix_override_li.len());
    for item in wire.prefix_override_li {
      if item.prefix.is_empty() {
        return Err(TopoErr::EmptyPrefix);
      }
      prefix_override_li.push((
        item.prefix,
        ShardId(item.target_shard),
        from_wire_override(item.entry)?,
        TopoVer(item.ver),
      ));
    }
    let mut prefix_tombstone_li = Vec::with_capacity(wire.prefix_tombstone_li.len());
    for item in wire.prefix_tombstone_li {
      if item.prefix.is_empty() {
        return Err(TopoErr::EmptyPrefix);
      }
      prefix_tombstone_li.push((item.prefix, Epoch(item.epoch), TopoVer(item.ver)));
    }
    let shard_max_epoch_li = wire
      .shard_max_epoch_li
      .into_iter()
      .map(|item| (ShardId(item.shard), Epoch(item.epoch)))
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

  /// Encodes this snapshot into a deterministic `icode` binary payload.
  pub fn encode(&self) -> Vec<u8> {
    icode::encode(&self.to_wire())
  }

  /// Decodes a [`TopoSnapshot`] from an `icode` binary payload.
  pub fn decode(bytes: &[u8]) -> TopoResult<Self> {
    let wire: WireTopoSnapshot =
      icode::decode(bytes).map_err(|_| TopoErr::Codec("decode failed"))?;
    Self::from_wire(wire)
  }
}

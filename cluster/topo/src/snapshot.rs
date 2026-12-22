//! Lossless topology snapshot carrying slot table, replacement chain, and tombstone watermark.

use anydb_spi_obj::Epoch;
use icode::{Decode, Encode};
use memento_hash::{NodeId, NodeRingSnapshot, ShardId};

use crate::{
  error::{TopoErr, TopoResult},
  types::{MemberInfo, MemberState, OverrideReason, OwnerOverride},
};

/// Self-contained topology snapshot used for offline catch-up and restart recovery.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopoSnapshot {
  /// Contiguous topology commit epoch covered by this snapshot.
  pub epoch: Epoch,
  /// Monotonic watermark; operations at or below this epoch are permanently rejected.
  pub tombstone_gc_epoch: Epoch,
  /// Explicit MementoHash ring slot table and LIFO replacement chain.
  pub ring: Option<NodeRingSnapshot>,
  /// All known member records sorted by `NodeId`.
  pub member_li: Vec<MemberInfo>,
  /// Active shard overrides sorted by `ShardId`.
  pub shard_override_li: Vec<(ShardId, OwnerOverride)>,
  /// Retained shard tombstones strictly newer than `tombstone_gc_epoch`.
  pub shard_tombstone_li: Vec<(ShardId, Epoch)>,
  /// Active prefix overrides sorted by raw prefix bytes.
  pub prefix_override_li: Vec<(Vec<u8>, OwnerOverride)>,
  /// Retained prefix tombstones strictly newer than `tombstone_gc_epoch`.
  pub prefix_tombstone_li: Vec<(Vec<u8>, Epoch)>,
}

#[derive(Encode, Decode)]
struct WireMember {
  id: u64,
  addr: String,
  state: u8,
  epoch: u64,
  last_seen_ms: u64,
}

#[derive(Encode, Decode)]
struct WireOverride {
  owner: u64,
  epoch: u64,
  expire_ms: Option<u64>,
  reason: u8,
}

#[derive(Encode, Decode)]
struct WireTopoSnapshot {
  version: u8,
  epoch: u64,
  tombstone_gc_epoch: u64,
  ring: Option<NodeRingSnapshot>,
  member_li: Vec<WireMember>,
  shard_override_li: Vec<(u64, WireOverride)>,
  shard_tombstone_li: Vec<(u64, u64)>,
  prefix_override_li: Vec<(Vec<u8>, WireOverride)>,
  prefix_tombstone_li: Vec<(Vec<u8>, u64)>,
}

const SNAP_VERSION: u8 = 1;

fn state_to_u8(state: MemberState) -> u8 {
  match state {
    MemberState::Joining => 0,
    MemberState::Active => 1,
    MemberState::Draining => 2,
    MemberState::Down => 3,
  }
}

fn state_from_u8(raw: u8) -> TopoResult<MemberState> {
  match raw {
    0 => Ok(MemberState::Joining),
    1 => Ok(MemberState::Active),
    2 => Ok(MemberState::Draining),
    3 => Ok(MemberState::Down),
    _ => Err(TopoErr::Codec("unknown member state")),
  }
}

fn reason_to_u8(reason: OverrideReason) -> u8 {
  match reason {
    OverrideReason::Failover => 0,
    OverrideReason::HotSplit => 1,
    OverrideReason::DrainRedirect => 2,
  }
}

fn reason_from_u8(raw: u8) -> TopoResult<OverrideReason> {
  match raw {
    0 => Ok(OverrideReason::Failover),
    1 => Ok(OverrideReason::HotSplit),
    2 => Ok(OverrideReason::DrainRedirect),
    _ => Err(TopoErr::Codec("unknown override reason")),
  }
}

fn to_wire_override(entry: &OwnerOverride) -> WireOverride {
  WireOverride {
    owner: entry.owner.0,
    epoch: entry.epoch.0,
    expire_ms: entry.expire_ms,
    reason: reason_to_u8(entry.reason),
  }
}

fn from_wire_override(wire: WireOverride) -> TopoResult<OwnerOverride> {
  Ok(OwnerOverride {
    owner: NodeId(wire.owner),
    epoch: Epoch(wire.epoch),
    expire_ms: wire.expire_ms,
    reason: reason_from_u8(wire.reason)?,
  })
}

impl TopoSnapshot {
  /// Encodes this snapshot into a deterministic `icode` binary payload.
  pub fn encode(&self) -> Vec<u8> {
    let wire = WireTopoSnapshot {
      version: SNAP_VERSION,
      epoch: self.epoch.0,
      tombstone_gc_epoch: self.tombstone_gc_epoch.0,
      ring: self.ring.clone(),
      member_li: self
        .member_li
        .iter()
        .map(|m| WireMember {
          id: m.id.0,
          addr: m.addr.as_ref().to_owned(),
          state: state_to_u8(m.state),
          epoch: m.epoch.0,
          last_seen_ms: m.last_seen_ms,
        })
        .collect(),
      shard_override_li: self
        .shard_override_li
        .iter()
        .map(|(s, o)| (s.0, to_wire_override(o)))
        .collect(),
      shard_tombstone_li: self
        .shard_tombstone_li
        .iter()
        .map(|(s, e)| (s.0, e.0))
        .collect(),
      prefix_override_li: self
        .prefix_override_li
        .iter()
        .map(|(p, o)| (p.clone(), to_wire_override(o)))
        .collect(),
      prefix_tombstone_li: self
        .prefix_tombstone_li
        .iter()
        .map(|(p, e)| (p.clone(), e.0))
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
        addr: m.addr.into_boxed_str(),
        state: state_from_u8(m.state)?,
        epoch: Epoch(m.epoch),
        last_seen_ms: m.last_seen_ms,
      });
    }
    let mut shard_override_li = Vec::with_capacity(wire.shard_override_li.len());
    for (s, o) in wire.shard_override_li {
      shard_override_li.push((ShardId(s), from_wire_override(o)?));
    }
    let shard_tombstone_li = wire
      .shard_tombstone_li
      .into_iter()
      .map(|(s, e)| (ShardId(s), Epoch(e)))
      .collect();
    let mut prefix_override_li = Vec::with_capacity(wire.prefix_override_li.len());
    for (p, o) in wire.prefix_override_li {
      prefix_override_li.push((p, from_wire_override(o)?));
    }
    let prefix_tombstone_li = wire
      .prefix_tombstone_li
      .into_iter()
      .map(|(p, e)| (p, Epoch(e)))
      .collect();
    Ok(Self {
      epoch: Epoch(wire.epoch),
      tombstone_gc_epoch: Epoch(wire.tombstone_gc_epoch),
      ring: wire.ring,
      member_li,
      shard_override_li,
      shard_tombstone_li,
      prefix_override_li,
      prefix_tombstone_li,
    })
  }
}

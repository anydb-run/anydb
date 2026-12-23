//! Override entry, delta broadcast, and `icode` wire serialization types.

use anydb_spi_cluster::{MemberState, NodeRoleMask};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId, TopoVer};
use icode::{Decode, Encode};

use crate::error::{TopoErr, TopoResult};

/// Reason why an override entry redirects traffic from default MementoHash ownership.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum OverrideReason {
  /// Sub-second takeover after previous owner failure.
  Failover,
  /// Dynamic isolation of a hot tenant or table prefix.
  HotSplit,
  /// Temporary redirection during graceful drain.
  DrainRedirect,
}

/// Override record redirecting a shard or key prefix to an explicit owner.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OwnerOverride {
  /// Target owning node.
  pub owner: NodeId,
  /// Lease/fencing epoch that established this override.
  pub epoch: Epoch,
  /// Optional wall-clock expiration timestamp in milliseconds.
  pub expire_ms: Option<DeadlineMs>,
  /// Operational cause of this override.
  pub reason: OverrideReason,
}

impl OwnerOverride {
  /// Returns whether this override has expired at `now_ms`.
  #[inline]
  pub fn is_expired(&self, now_ms: DeadlineMs) -> bool {
    self.expire_ms.is_some_and(|exp| now_ms >= exp)
  }
}

/// Atomic state mutation carried inside a [`TopoDelta`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TopoOp {
  /// Creates or updates a member record when incarnation or commit version advances.
  UpsertMember {
    /// Target node id.
    id: NodeId,
    /// Monotonic process instance incarnation.
    incarnation: u64,
    /// Reachable peer address.
    addr: Box<str>,
    /// Member lifecycle state.
    state: MemberState,
    /// Operational roles enabled at startup.
    roles: NodeRoleMask,
    /// Roles caught up and ready to serve traffic.
    ready_roles: NodeRoleMask,
    /// Last seen timestamp.
    last_seen_ms: DeadlineMs,
  },
  /// Installs or replaces a shard-level owner override.
  SetShardOverride {
    /// Target shard id.
    shard: ShardId,
    /// Override metadata.
    entry: OwnerOverride,
  },
  /// Removes a shard-level owner override only when current epoch matches `expected_epoch`.
  ClearShardOverride {
    /// Target shard id.
    shard: ShardId,
    /// Expected override epoch for versioned removal.
    expected_epoch: Epoch,
  },
  /// Installs or replaces a hot key-prefix owner override routed to `target_shard`.
  SetPrefixOverride {
    /// Raw key prefix bytes.
    prefix: Vec<u8>,
    /// Dedicated target shard serving the isolated prefix.
    target_shard: ShardId,
    /// Override metadata.
    entry: OwnerOverride,
  },
  /// Removes a hot key-prefix owner override only when current epoch matches `expected_epoch`.
  ClearPrefixOverride {
    /// Raw key prefix bytes.
    prefix: Vec<u8>,
    /// Expected override epoch for versioned removal.
    expected_epoch: Epoch,
  },
}

/// Incremental topology broadcast packet carrying one or more [`TopoOp`] mutations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopoDelta {
  /// Monotonic contiguous cluster topology commit version for this batch.
  pub ver: TopoVer,
  /// Ordered mutations applied in this commit version.
  pub op_li: Vec<TopoOp>,
}

const DELTA_WIRE_VERSION: u8 = 1;

#[derive(Encode, Decode)]
pub(crate) struct WireOverride {
  pub(crate) owner: u64,
  pub(crate) epoch: u64,
  pub(crate) expire_ms: Option<u64>,
  pub(crate) reason: u8,
}

#[derive(Encode, Decode)]
enum WireTopoOp {
  UpsertMember {
    id: u64,
    incarnation: u64,
    addr: String,
    state: u8,
    roles: u16,
    ready_roles: u16,
    last_seen_ms: u64,
  },
  SetShardOverride {
    shard: u64,
    entry: WireOverride,
  },
  ClearShardOverride {
    shard: u64,
    expected_epoch: u64,
  },
  SetPrefixOverride {
    prefix: Vec<u8>,
    target_shard: u64,
    entry: WireOverride,
  },
  ClearPrefixOverride {
    prefix: Vec<u8>,
    expected_epoch: u64,
  },
}

#[derive(Encode, Decode)]
struct WireTopoDelta {
  version: u8,
  ver: u64,
  op_li: Vec<WireTopoOp>,
}

#[inline]
pub(crate) fn state_to_u8(state: MemberState) -> u8 {
  match state {
    MemberState::Joining => 0,
    MemberState::Active => 1,
    MemberState::Draining => 2,
    MemberState::Down => 3,
  }
}

#[inline]
pub(crate) fn state_from_u8(raw: u8) -> TopoResult<MemberState> {
  match raw {
    0 => Ok(MemberState::Joining),
    1 => Ok(MemberState::Active),
    2 => Ok(MemberState::Draining),
    3 => Ok(MemberState::Down),
    _ => Err(TopoErr::Codec("unknown member state")),
  }
}

#[inline]
fn reason_to_u8(reason: OverrideReason) -> u8 {
  match reason {
    OverrideReason::Failover => 0,
    OverrideReason::HotSplit => 1,
    OverrideReason::DrainRedirect => 2,
  }
}

#[inline]
fn reason_from_u8(raw: u8) -> TopoResult<OverrideReason> {
  match raw {
    0 => Ok(OverrideReason::Failover),
    1 => Ok(OverrideReason::HotSplit),
    2 => Ok(OverrideReason::DrainRedirect),
    _ => Err(TopoErr::Codec("unknown override reason")),
  }
}

#[inline]
pub(crate) fn to_wire_override(entry: &OwnerOverride) -> WireOverride {
  WireOverride {
    owner: entry.owner.0,
    epoch: entry.epoch.0,
    expire_ms: entry.expire_ms.map(|d| d.0),
    reason: reason_to_u8(entry.reason),
  }
}

#[inline]
pub(crate) fn from_wire_override(wire: WireOverride) -> TopoResult<OwnerOverride> {
  Ok(OwnerOverride {
    owner: NodeId(wire.owner),
    epoch: Epoch(wire.epoch),
    expire_ms: wire.expire_ms.map(DeadlineMs),
    reason: reason_from_u8(wire.reason)?,
  })
}

impl TopoDelta {
  /// Encodes this topology delta into a deterministic `icode` binary payload.
  pub fn encode(&self) -> Vec<u8> {
    let op_li = self
      .op_li
      .iter()
      .map(|op| match op {
        TopoOp::UpsertMember {
          id,
          incarnation,
          addr,
          state,
          roles,
          ready_roles,
          last_seen_ms,
        } => WireTopoOp::UpsertMember {
          id: id.0,
          incarnation: *incarnation,
          addr: addr.as_ref().to_owned(),
          state: state_to_u8(*state),
          roles: roles.raw(),
          ready_roles: ready_roles.raw(),
          last_seen_ms: last_seen_ms.0,
        },
        TopoOp::SetShardOverride { shard, entry } => WireTopoOp::SetShardOverride {
          shard: shard.0,
          entry: to_wire_override(entry),
        },
        TopoOp::ClearShardOverride {
          shard,
          expected_epoch,
        } => WireTopoOp::ClearShardOverride {
          shard: shard.0,
          expected_epoch: expected_epoch.0,
        },
        TopoOp::SetPrefixOverride {
          prefix,
          target_shard,
          entry,
        } => WireTopoOp::SetPrefixOverride {
          prefix: prefix.clone(),
          target_shard: target_shard.0,
          entry: to_wire_override(entry),
        },
        TopoOp::ClearPrefixOverride {
          prefix,
          expected_epoch,
        } => WireTopoOp::ClearPrefixOverride {
          prefix: prefix.clone(),
          expected_epoch: expected_epoch.0,
        },
      })
      .collect();
    icode::encode(&WireTopoDelta {
      version: DELTA_WIRE_VERSION,
      ver: self.ver.0,
      op_li,
    })
  }

  /// Decodes a [`TopoDelta`] from an `icode` binary payload.
  pub fn decode(bytes: &[u8]) -> TopoResult<Self> {
    let wire: WireTopoDelta = icode::decode(bytes).map_err(|_| TopoErr::Codec("decode failed"))?;
    if wire.version != DELTA_WIRE_VERSION {
      return Err(TopoErr::Codec("unsupported delta version"));
    }
    let mut op_li = Vec::with_capacity(wire.op_li.len());
    for op in wire.op_li {
      op_li.push(match op {
        WireTopoOp::UpsertMember {
          id,
          incarnation,
          addr,
          state,
          roles,
          ready_roles,
          last_seen_ms,
        } => TopoOp::UpsertMember {
          id: NodeId(id),
          incarnation,
          addr: addr.into_boxed_str(),
          state: state_from_u8(state)?,
          roles: NodeRoleMask::from_raw(roles),
          ready_roles: NodeRoleMask::from_raw(ready_roles),
          last_seen_ms: DeadlineMs(last_seen_ms),
        },
        WireTopoOp::SetShardOverride { shard, entry } => TopoOp::SetShardOverride {
          shard: ShardId(shard),
          entry: from_wire_override(entry)?,
        },
        WireTopoOp::ClearShardOverride {
          shard,
          expected_epoch,
        } => TopoOp::ClearShardOverride {
          shard: ShardId(shard),
          expected_epoch: Epoch(expected_epoch),
        },
        WireTopoOp::SetPrefixOverride {
          prefix,
          target_shard,
          entry,
        } => TopoOp::SetPrefixOverride {
          prefix,
          target_shard: ShardId(target_shard),
          entry: from_wire_override(entry)?,
        },
        WireTopoOp::ClearPrefixOverride {
          prefix,
          expected_epoch,
        } => TopoOp::ClearPrefixOverride {
          prefix,
          expected_epoch: Epoch(expected_epoch),
        },
      });
    }
    Ok(Self {
      ver: TopoVer(wire.ver),
      op_li,
    })
  }
}

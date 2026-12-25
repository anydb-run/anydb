//! Override entry, delta broadcast, and `icode` wire serialization types.

use core::net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};

use anydb_spi_cluster::{MemberInfo, MemberState, NodeRoleMask};
use anydb_spi_type::{
  DeadlineMs, Epoch, Locality, NetClass, NodeEndpoint, NodeEndpointSet, NodeId, PlaneMask, ShardId,
  TopoVer,
};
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
    /// Fault-domain and compliance locality.
    locality: Locality,
    /// Canonical bounded set of reachable network endpoints.
    endpoint_li: NodeEndpointSet,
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
  /// Removes a shard-level owner override.
  ClearShardOverride {
    /// Target shard id.
    shard: ShardId,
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
  /// Removes a hot key-prefix owner override.
  ClearPrefixOverride {
    /// Raw key prefix bytes.
    prefix: Vec<u8>,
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

const DELTA_WIRE_VERSION: u8 = 2;

#[derive(Encode, Decode)]
pub(crate) struct WireOverride {
  pub(crate) owner: u64,
  pub(crate) epoch: u64,
  pub(crate) expire_ms: Option<u64>,
  pub(crate) reason: u8,
}

#[derive(Encode, Decode)]
pub(crate) enum WireIp {
  V4 {
    ip: [u8; 4],
    port: u16,
  },
  V6 {
    ip: [u8; 16],
    port: u16,
    flowinfo: u32,
    scope_id: u32,
  },
}

#[derive(Encode, Decode)]
pub(crate) struct WireEndpoint {
  addr: WireIp,
  net_class: u8,
  plane: u8,
  nic_group: u8,
  weight: u16,
}

#[derive(Encode, Decode)]
pub(crate) struct WireLocality {
  region: u16,
  dc: u16,
  rack: u16,
  jurisdiction_tag: u8,
  jurisdiction_custom: u8,
}

#[derive(Encode, Decode)]
struct WireEndpointVec {
  ep_li: Vec<WireEndpoint>,
}

#[derive(Encode, Decode)]
pub(crate) struct WireMember {
  pub(crate) id: u64,
  pub(crate) incarnation: u64,
  pub(crate) locality: WireLocality,
  pub(crate) endpoint_li: Vec<WireEndpoint>,
  pub(crate) state: u8,
  pub(crate) roles: u16,
  pub(crate) ready_roles: u16,
  pub(crate) last_seen_ms: u64,
}

#[derive(Encode, Decode)]
enum WireTopoOp {
  UpsertMember(WireMember),
  SetShardOverride {
    shard: u64,
    entry: WireOverride,
  },
  ClearShardOverride {
    shard: u64,
  },
  SetPrefixOverride {
    prefix: Vec<u8>,
    target_shard: u64,
    entry: WireOverride,
  },
  ClearPrefixOverride {
    prefix: Vec<u8>,
  },
}

#[derive(Encode, Decode)]
struct WireTopoDelta {
  version: u8,
  ver: u64,
  op_li: Vec<WireTopoOp>,
}

#[inline]
pub(crate) fn to_wire_locality(loc: Locality) -> WireLocality {
  let (region, dc, rack, jurisdiction_tag, jurisdiction_custom) = loc.to_raw_parts();
  WireLocality {
    region,
    dc,
    rack,
    jurisdiction_tag,
    jurisdiction_custom,
  }
}

#[inline]
pub(crate) fn from_wire_locality(wire: WireLocality) -> TopoResult<Locality> {
  Locality::from_raw_parts(
    wire.region,
    wire.dc,
    wire.rack,
    wire.jurisdiction_tag,
    wire.jurisdiction_custom,
  )
  .map_err(|_| TopoErr::Codec("invalid locality"))
}

#[inline]
pub(crate) fn to_wire_endpoint_li(set: &NodeEndpointSet) -> Vec<WireEndpoint> {
  set
    .as_slice()
    .iter()
    .map(|ep| WireEndpoint {
      addr: match ep.addr {
        SocketAddr::V4(v4) => WireIp::V4 {
          ip: v4.ip().octets(),
          port: v4.port(),
        },
        SocketAddr::V6(v6) => WireIp::V6 {
          ip: v6.ip().octets(),
          port: v6.port(),
          flowinfo: v6.flowinfo(),
          scope_id: v6.scope_id(),
        },
      },
      net_class: ep.net_class.raw(),
      plane: ep.plane.raw(),
      nic_group: ep.nic_group,
      weight: ep.weight,
    })
    .collect()
}

#[inline]
pub(crate) fn from_wire_endpoint_li(raw_li: Vec<WireEndpoint>) -> TopoResult<NodeEndpointSet> {
  let mut ep_li = Vec::with_capacity(raw_li.len());
  for item in raw_li {
    let addr = match item.addr {
      WireIp::V4 { ip, port } => SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::from(ip), port)),
      WireIp::V6 {
        ip,
        port,
        flowinfo,
        scope_id,
      } => SocketAddr::V6(SocketAddrV6::new(
        Ipv6Addr::from(ip),
        port,
        flowinfo,
        scope_id,
      )),
    };
    let net_class =
      NetClass::from_raw(item.net_class).map_err(|_| TopoErr::Codec("invalid net_class"))?;
    let plane =
      PlaneMask::try_from_raw(item.plane).map_err(|_| TopoErr::Codec("invalid plane mask"))?;
    let ep = NodeEndpoint::new(addr, net_class, plane, item.nic_group, item.weight)
      .map_err(|_| TopoErr::Codec("invalid endpoint"))?;
    ep_li.push(ep);
  }
  NodeEndpointSet::new(ep_li).map_err(|_| TopoErr::Codec("invalid endpoint set"))
}

/// Encodes a validated [`NodeEndpointSet`] deterministically with `icode`.
pub fn encode_endpoint_set(set: &NodeEndpointSet) -> Vec<u8> {
  icode::encode(&WireEndpointVec {
    ep_li: to_wire_endpoint_li(set),
  })
}

/// Decodes and validates a [`NodeEndpointSet`] from `icode` bytes.
pub fn decode_endpoint_set(bytes: &[u8]) -> TopoResult<NodeEndpointSet> {
  let wire: WireEndpointVec =
    icode::decode(bytes).map_err(|_| TopoErr::Codec("endpoint decode failed"))?;
  from_wire_endpoint_li(wire.ep_li)
}

/// Convenience helper for wrapping a single `SocketAddr` into a `NodeEndpointSet` on `PlaneMask::ALL`.
pub fn single_endpoint_set(
  addr: SocketAddr,
  net_class: NetClass,
  plane: PlaneMask,
) -> TopoResult<NodeEndpointSet> {
  NodeEndpointSet::from_addr(addr, net_class, plane)
    .map_err(|_| TopoErr::InvalidEndpoint("invalid endpoint"))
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

#[inline]
pub(crate) fn member_to_wire(member: &MemberInfo) -> WireMember {
  WireMember {
    id: member.id.0,
    incarnation: member.incarnation,
    locality: to_wire_locality(member.locality),
    endpoint_li: to_wire_endpoint_li(&member.endpoint_li),
    state: state_to_u8(member.state),
    roles: member.roles.raw(),
    ready_roles: member.ready_roles.raw(),
    last_seen_ms: member.last_seen_ms.0,
  }
}

#[inline]
pub(crate) fn member_from_wire(wire: WireMember, ver: TopoVer) -> TopoResult<MemberInfo> {
  Ok(MemberInfo {
    id: NodeId(wire.id),
    incarnation: wire.incarnation,
    locality: from_wire_locality(wire.locality)?,
    endpoint_li: from_wire_endpoint_li(wire.endpoint_li)?,
    state: state_from_u8(wire.state)?,
    roles: NodeRoleMask::from_raw(wire.roles),
    ready_roles: NodeRoleMask::from_raw(wire.ready_roles),
    ver,
    last_seen_ms: DeadlineMs(wire.last_seen_ms),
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
          locality,
          endpoint_li,
          state,
          roles,
          ready_roles,
          last_seen_ms,
        } => WireTopoOp::UpsertMember(WireMember {
          id: id.0,
          incarnation: *incarnation,
          locality: to_wire_locality(*locality),
          endpoint_li: to_wire_endpoint_li(endpoint_li),
          state: state_to_u8(*state),
          roles: roles.raw(),
          ready_roles: ready_roles.raw(),
          last_seen_ms: last_seen_ms.0,
        }),
        TopoOp::SetShardOverride { shard, entry } => WireTopoOp::SetShardOverride {
          shard: shard.0,
          entry: to_wire_override(entry),
        },
        TopoOp::ClearShardOverride { shard } => WireTopoOp::ClearShardOverride { shard: shard.0 },
        TopoOp::SetPrefixOverride {
          prefix,
          target_shard,
          entry,
        } => WireTopoOp::SetPrefixOverride {
          prefix: prefix.clone(),
          target_shard: target_shard.0,
          entry: to_wire_override(entry),
        },
        TopoOp::ClearPrefixOverride { prefix } => WireTopoOp::ClearPrefixOverride {
          prefix: prefix.clone(),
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
        WireTopoOp::UpsertMember(m) => TopoOp::UpsertMember {
          id: NodeId(m.id),
          incarnation: m.incarnation,
          locality: from_wire_locality(m.locality)?,
          endpoint_li: from_wire_endpoint_li(m.endpoint_li)?,
          state: state_from_u8(m.state)?,
          roles: NodeRoleMask::from_raw(m.roles),
          ready_roles: NodeRoleMask::from_raw(m.ready_roles),
          last_seen_ms: DeadlineMs(m.last_seen_ms),
        },
        WireTopoOp::SetShardOverride { shard, entry } => TopoOp::SetShardOverride {
          shard: ShardId(shard),
          entry: from_wire_override(entry)?,
        },
        WireTopoOp::ClearShardOverride { shard } => TopoOp::ClearShardOverride {
          shard: ShardId(shard),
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
        WireTopoOp::ClearPrefixOverride { prefix } => TopoOp::ClearPrefixOverride { prefix },
      });
    }
    Ok(Self {
      ver: TopoVer(wire.ver),
      op_li,
    })
  }
}

//! Cluster topology inspection, member lifecycle, and three-tier key routing contracts.

use core::ops::{BitAnd, BitAndAssign, BitOr, BitOrAssign, BitXor, BitXorAssign, Not};
use std::rc::Rc;

use anydb_spi_type::{DeadlineMs, Epoch, Locality, NodeEndpointSet, NodeId, ShardId, TopoVer};

use crate::error::DriverResult;

/// Lifecycle state of one cluster member node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MemberState {
  /// Bootstrapping and catching up before serving routed traffic.
  Joining,
  /// Healthy member eligible for routing when its target role is ready.
  Active,
  /// Gracefully shedding ownership before maintenance or restart.
  Draining,
  /// Unreachable or evicted member excluded from routing.
  Down,
}

impl MemberState {
  /// Returns whether moving from `self` to `next` is permitted by the lifecycle protocol.
  ///
  /// New joins and `Down` rejoins must enter `Joining`, and `Draining` cannot jump back to `Active`.
  #[inline]
  pub const fn can_transition_to(self, next: Self) -> bool {
    matches!(
      (self, next),
      (Self::Joining, Self::Active | Self::Down)
        | (Self::Active, Self::Draining | Self::Down)
        | (Self::Draining, Self::Down)
        | (Self::Down, Self::Joining)
    )
  }
}

/// Compact bitmask of operational roles enabled or ready on a cluster member.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[repr(transparent)]
pub struct NodeRoleMask(u16);

impl NodeRoleMask {
  /// Empty role set.
  pub const EMPTY: Self = Self(0);
  /// Authoritative shard storage and KV serving role.
  pub const DATA: Self = Self(1 << 0);
  /// Stateless SQL/protocol query gateway role.
  pub const QUERY: Self = Self(1 << 1);
  /// Consensus witness voting role.
  pub const WITNESS: Self = Self(1 << 2);
  /// Background SST compaction worker role.
  pub const COMPACT: Self = Self(1 << 3);

  /// Wraps raw role bits.
  #[inline]
  pub const fn from_raw(raw: u16) -> Self {
    Self(raw)
  }

  /// Returns raw role bits.
  #[inline]
  pub const fn raw(self) -> u16 {
    self.0
  }

  /// Returns `true` when all bits in `other` are set in `self`.
  #[inline]
  pub const fn contains(self, other: Self) -> bool {
    (self.0 & other.0) == other.0
  }

  /// Returns `true` when no role bit is set.
  #[inline]
  pub const fn is_empty(self) -> bool {
    self.0 == 0
  }

  /// Union of two role masks.
  #[inline]
  pub const fn union(self, other: Self) -> Self {
    Self(self.0 | other.0)
  }

  /// Intersection of two role masks.
  #[inline]
  pub const fn intersect(self, other: Self) -> Self {
    Self(self.0 & other.0)
  }

  /// Difference `self & !other`.
  #[inline]
  pub const fn difference(self, other: Self) -> Self {
    Self(self.0 & !other.0)
  }
}

impl BitAnd for NodeRoleMask {
  type Output = Self;

  #[inline]
  fn bitand(self, rhs: Self) -> Self::Output {
    Self(self.0 & rhs.0)
  }
}

impl BitAndAssign for NodeRoleMask {
  #[inline]
  fn bitand_assign(&mut self, rhs: Self) {
    self.0 &= rhs.0;
  }
}

impl BitOr for NodeRoleMask {
  type Output = Self;

  #[inline]
  fn bitor(self, rhs: Self) -> Self::Output {
    Self(self.0 | rhs.0)
  }
}

impl BitOrAssign for NodeRoleMask {
  #[inline]
  fn bitor_assign(&mut self, rhs: Self) {
    self.0 |= rhs.0;
  }
}

impl BitXor for NodeRoleMask {
  type Output = Self;

  #[inline]
  fn bitxor(self, rhs: Self) -> Self::Output {
    Self(self.0 ^ rhs.0)
  }
}

impl BitXorAssign for NodeRoleMask {
  #[inline]
  fn bitxor_assign(&mut self, rhs: Self) {
    self.0 ^= rhs.0;
  }
}

impl Not for NodeRoleMask {
  type Output = Self;

  #[inline]
  fn not(self) -> Self::Output {
    Self(!self.0)
  }
}

/// Membership record describing one cluster node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemberInfo {
  /// Unique cluster node identifier.
  pub id: NodeId,
  /// Monotonic process instance incarnation; strictly increases on rejoin.
  pub incarnation: u64,
  /// Fault-domain and compliance locality.
  pub locality: Locality,
  /// Validated non-empty canonical endpoint set for this member.
  pub endpoint_li: NodeEndpointSet,
  /// Current lifecycle state.
  pub state: MemberState,
  /// Operational roles configured at startup.
  pub roles: NodeRoleMask,
  /// Roles currently caught up and ready to serve traffic.
  pub ready_roles: NodeRoleMask,
  /// Topology commit version of the latest mutation applied to this member.
  pub ver: TopoVer,
  /// Timestamp of the last observed heartbeat or local update.
  pub last_seen_ms: DeadlineMs,
}

impl MemberInfo {
  /// Returns `true` when this member is `Active` and ready for `role`.
  #[inline]
  pub const fn is_role_routable(&self, role: NodeRoleMask) -> bool {
    matches!(self.state, MemberState::Active) && self.ready_roles.contains(role)
  }
}

/// Immutable topology view returned by [`TopoSpi::snapshot`].
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ClusterTopo {
  /// Monotonic contiguous topology commit version.
  pub ver: TopoVer,
  /// Known member descriptors ordered deterministically by `NodeId`.
  pub member_li: Vec<MemberInfo>,
}

/// Per-core `!Send` read-only cluster topology inspection contract.
pub trait TopoSpi {
  /// Returns a shared immutable snapshot of the current cluster topology without cloning members.
  fn snapshot(&self) -> Rc<ClusterTopo>;

  /// Looks up a single member by node identifier.
  fn member(&self, id: NodeId) -> Option<MemberInfo>;

  /// Returns the current monotonic topology commit version.
  fn topo_ver(&self) -> TopoVer;
}

/// Validated lifecycle command submitted through [`TopoMutationSpi`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MemberCmd {
  /// Registers a new member or re-admits a `Down` member with strictly higher `incarnation` as `Joining`.
  Join {
    /// Target cluster node identifier.
    node_id: NodeId,
    /// Process instance incarnation.
    incarnation: u64,
    /// Fault-domain and compliance locality.
    locality: Locality,
    /// Validated non-empty canonical endpoint set.
    endpoint_li: NodeEndpointSet,
    /// Operational roles configured at startup.
    roles: NodeRoleMask,
    /// Command timestamp.
    now_ms: DeadlineMs,
  },
  /// Updates endpoints on a non-`Down` member at the same `incarnation` without altering
  /// `incarnation`, `state`, `ready_roles`, shard grants, or consensus voter sets.
  UpdateEndpoints {
    /// Target cluster node identifier.
    node_id: NodeId,
    /// Must match the active instance incarnation.
    incarnation: u64,
    /// New validated non-empty canonical endpoint set.
    endpoint_li: NodeEndpointSet,
    /// Optimistic concurrency precondition matching the current topology version.
    expected_ver: TopoVer,
    /// Command timestamp.
    now_ms: DeadlineMs,
  },
  /// Promotes a `Joining` member to `Active` or updates `ready_roles` on an `Active` member.
  Activate {
    /// Target cluster node identifier.
    node_id: NodeId,
    /// Must match the active instance incarnation.
    incarnation: u64,
    /// Roles currently caught up and ready to serve traffic.
    ready_roles: NodeRoleMask,
    /// Command timestamp.
    now_ms: DeadlineMs,
  },
  /// Transitions an `Active` member to `Draining`, clearing readiness for new routing.
  BeginDrain {
    /// Target cluster node identifier.
    node_id: NodeId,
    /// Must match the active instance incarnation.
    incarnation: u64,
    /// Command timestamp.
    now_ms: DeadlineMs,
  },
  /// Marks a member `Down` when the instance incarnation matches.
  MarkDown {
    /// Target cluster node identifier.
    node_id: NodeId,
    /// Must match the active instance incarnation.
    incarnation: u64,
    /// Command timestamp.
    now_ms: DeadlineMs,
  },
}

/// Per-core `!Send` member lifecycle mutation contract.
pub trait TopoMutationSpi {
  /// Applies one member lifecycle command and returns the resulting topology version.
  fn apply_member_cmd(&mut self, cmd: MemberCmd) -> DriverResult<TopoVer>;

  /// Records a liveness heartbeat for `node_id` at `incarnation`, rejecting stale incarnations.
  fn heartbeat(
    &mut self,
    node_id: NodeId,
    incarnation: u64,
    now_ms: DeadlineMs,
  ) -> DriverResult<()>;
}

/// Resolution precedence tier for three-tier key routing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RoutePriority {
  /// Highest priority: hot key-prefix override.
  PrefixOverride,
  /// Middle priority: shard-level owner override.
  ShardOverride,
  /// Fallback priority: default consistent hash ownership.
  DefaultHash,
}

/// Resolved destination and authorization metadata for a single routed key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RouteDecision {
  /// Virtual shard containing the routed key (or isolated target shard for a prefix split).
  pub shard: ShardId,
  /// Authoritative owning node for the routed key.
  pub owner: NodeId,
  /// Topology commit version from which this route was resolved.
  pub route_ver: TopoVer,
  /// Shard lease fencing epoch when carried by an authoritative override; `None` on default hash.
  pub shard_epoch: Option<Epoch>,
  /// `true` when `owner` is the local node (eligible for zero-network short-circuit).
  pub is_local: bool,
}

/// Per-core `!Send` read-only three-tier key routing contract.
pub trait RouteSpi {
  /// Routes `key` at `now_ms` using precedence `PrefixOverride -> ShardOverride -> DefaultHash`.
  fn route_key(
    &self,
    key: &[u8],
    now_ms: DeadlineMs,
  ) -> DriverResult<(RouteDecision, RoutePriority)>;
}

/// Single target selector for routing override mutations and versioned clears.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OverrideTarget<'a> {
  /// Key-prefix override target.
  Prefix(&'a [u8]),
  /// Virtual-shard override target.
  Shard(ShardId),
}

/// Ownership lease target and expiry attached to a routing override.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OverrideLease {
  /// Target owner node identifier.
  pub owner: NodeId,
  /// Target shard lease fencing epoch.
  pub epoch: Epoch,
  /// Optional lease expiry deadline (`None` = no expiry).
  pub expire_ms: Option<DeadlineMs>,
}

impl OverrideLease {
  /// Builds an [`OverrideLease`] from owner, shard lease epoch, and optional expiry.
  #[inline]
  #[must_use]
  pub const fn new(owner: NodeId, epoch: Epoch, expire_ms: Option<DeadlineMs>) -> Self {
    Self {
      owner,
      epoch,
      expire_ms,
    }
  }
}

/// Per-core `!Send` control-plane contract for mutating routing overrides.
pub trait RouteOverrideSpi {
  /// Installs or replaces a prefix-level owner override routed to `target_shard`.
  ///
  /// Fails with `DriverErr::StaleVer` when `topo_ver != expected_ver` and with
  /// `DriverErr::StaleEpoch` when `lease.epoch` does not advance `target_shard`'s lease epoch.
  fn set_prefix_override(
    &mut self,
    prefix: &[u8],
    target_shard: ShardId,
    lease: OverrideLease,
    expected_ver: TopoVer,
  ) -> DriverResult<TopoVer>;

  /// Installs or replaces a shard-level owner override.
  ///
  /// Fails with `DriverErr::StaleVer` when `topo_ver != expected_ver` and with
  /// `DriverErr::StaleEpoch` when `lease.epoch` does not advance `shard`'s lease epoch.
  fn set_shard_override(
    &mut self,
    shard: ShardId,
    lease: OverrideLease,
    expected_ver: TopoVer,
  ) -> DriverResult<TopoVer>;

  /// Clears one override target when the current topology version matches `expected_ver`.
  fn clear_override(
    &mut self,
    target: OverrideTarget<'_>,
    expected_ver: TopoVer,
  ) -> DriverResult<TopoVer>;
}

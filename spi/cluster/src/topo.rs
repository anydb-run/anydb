//! Cluster topology inspection and three-tier key routing contracts.

use core::future::Future;

use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId};

use crate::error::DriverResult;

/// Lifecycle state of one cluster member node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MemberState {
  /// Bootstrapping and catching up before serving routed traffic.
  Joining,
  /// Healthy member eligible for default hash routing and overrides.
  Active,
  /// Gracefully shedding ownership before maintenance or restart.
  Draining,
  /// Unreachable or evicted member excluded from routing.
  Down,
}

/// Membership record describing one cluster node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemberInfo {
  /// Unique cluster node identifier.
  pub id: NodeId,
  /// Reachable peer address.
  pub addr: Box<str>,
  /// Current lifecycle state.
  pub state: MemberState,
  /// Epoch of the latest state mutation applied to this member.
  pub epoch: Epoch,
  /// Timestamp of the last observed heartbeat or local update.
  pub last_seen_ms: DeadlineMs,
}

/// Immutable topology view returned by [`TopoSpi::get_topo`].
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ClusterTopo {
  /// Monotonic topology version counter.
  pub ver: u64,
  /// Current cluster fencing epoch.
  pub epoch: Epoch,
  /// Known member descriptors ordered deterministically.
  pub member_li: Vec<MemberInfo>,
}

/// Per-core `!Send` cluster topology inspection contract.
pub trait TopoSpi {
  /// Returns a snapshot of the current cluster topology.
  fn get_topo(&self) -> impl Future<Output = DriverResult<ClusterTopo>>;

  /// Looks up a single member by node identifier.
  fn member(&self, id: NodeId) -> impl Future<Output = DriverResult<Option<MemberInfo>>>;

  /// Returns the current monotonic topology version.
  fn topo_ver(&self) -> u64;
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

/// Resolved destination for a single routed key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RouteDecision {
  /// Target shard is owned by the local node.
  Local(ShardId),
  /// Target shard is owned by a remote leader under `epoch`.
  Remote {
    /// Virtual shard containing the routed key.
    shard: ShardId,
    /// Authoritative leader node for the shard.
    leader: NodeId,
    /// Fencing epoch associated with the route.
    epoch: Epoch,
  },
}

/// Per-core `!Send` three-tier key routing contract.
pub trait RouteSpi {
  /// Routes `key` using precedence `PrefixOverride -> ShardOverride -> DefaultHash`.
  fn route_key(&self, key: &[u8]) -> impl Future<Output = DriverResult<(RouteDecision, RoutePriority)>>;

  /// Installs or replaces a prefix-level owner override.
  fn set_prefix_override(
    &mut self,
    prefix: &[u8],
    leader: NodeId,
    epoch: Epoch,
  ) -> impl Future<Output = DriverResult<()>>;

  /// Installs or replaces a shard-level owner override.
  fn set_shard_override(
    &mut self,
    shard: ShardId,
    leader: NodeId,
    epoch: Epoch,
  ) -> impl Future<Output = DriverResult<()>>;

  /// Clears a prefix override, a shard override, or both.
  fn clear_override(
    &mut self,
    prefix: Option<&[u8]>,
    shard: Option<ShardId>,
  ) -> impl Future<Output = DriverResult<()>>;
}

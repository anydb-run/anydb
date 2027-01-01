//! Dynamic cluster topology RPC (`SVC_TOPO`), consensus-backed `TopoView`, and shard control (`IF143` + `IF189` + `IF144`).

use anydb_cluster_topo::{
  WireEndpoint, WireLocality, WireTopoDelta, WireTopoSnapshot, from_wire_endpoint_li,
  from_wire_locality,
};
#[cfg(feature = "role-consensus")]
use anydb_net::Shutdown;
use anydb_spi_cluster::NodeRoleMask;
use anydb_spi_type::{Locality, NodeEndpointSet, NodeId};
use hio_chan::{MAsyncTx, mpmc};

#[cfg(feature = "role-consensus")]
use super::bootstrap::ListenerHandle;
#[cfg(any(
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-compact",
  feature = "role-cron",
  feature = "role-worker",
  feature = "dns",
  feature = "mail_send"
))]
pub use super::node_topo_sync::{
  ClusterDrainBarrierReq, ClusterDrainCtx, begin_cluster_drain_to_seeds, consensus_seed_li,
  report_cluster_drain_to_seeds, resolve_cluster_drain_ctx, wait_cluster_drain_barrier,
};
#[cfg(any(
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-compact",
  feature = "role-cron",
  feature = "role-worker",
  feature = "dns",
  feature = "mail_send"
))]
pub use super::node_topo_sync::{
  NodePeerRpcHandler, TopoSyncArgs, TrackedPeers, bind_client_ep_for, build_remote_kv_client,
  fetch_snapshot_from_seeds, fetch_snapshot_from_seeds_with_mtls, spawn_topo_sync_loops,
  sync_peer_pool, sync_peer_pool_on_refresh, target_for_kv_client,
};
#[cfg(feature = "role-kv")]
pub(super) use super::node_topo_sync::{
  SeedConnCache, sync_shard_grant_to_seeds_cached, sync_shard_redirect_to_seeds_cached,
};
#[cfg(feature = "role-kv")]
pub use super::node_topo_sync::{StartupGrants, publish_startup_grants, split_startup_grants};
#[cfg(feature = "role-consensus")]
use super::node_witness::WitnessRelayMesh;
use crate::error::{Error, Result};
#[cfg(feature = "role-consensus")]
use crate::{config::DaemonCfg, role::ResolvedRoles};

mod coord;
pub mod drain_batch;
#[cfg(any(
  feature = "role-kv",
  feature = "role-consensus",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-compact",
  feature = "role-cron",
  feature = "role-worker",
  feature = "dns",
  feature = "mail_send"
))]
pub(in crate::server) mod format;
#[cfg(feature = "role-kv")]
pub(super) use format::validate_shard_format;
#[cfg(feature = "role-kv")]
pub(in crate::server) use state::select_drain_successor_from_members;
mod state;
#[cfg(feature = "role-consensus")]
mod witness;
#[cfg(feature = "role-consensus")]
pub(super) use witness::WitnessTopoHooks;
#[cfg(feature = "role-consensus")]
pub use witness::{WireIncarnationHwm, WireTopoSnapshotBlob};
#[cfg(feature = "role-consensus")]
mod witness_rpc;

pub use coord::NodeTopoCoord;
#[cfg(any(
  all(feature = "role-obj", feature = "role-consensus"),
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-compact",
  feature = "role-cron",
  feature = "role-worker",
  feature = "dns",
  feature = "mail_send"
))]
pub(super) use coord::TopoWaitErr;

/// Default virtual shard count when the cluster format has no explicit override.
#[cfg(any(feature = "role-kv", feature = "role-consensus", feature = "role-sql"))]
pub(in crate::server) const DEFAULT_VIRTUAL_SHARD_CNT: u32 = 64;

/// Routing algorithm version for the memento hash bucket mapping.
pub const ROUTE_ALG_MEMENTO_V1: u16 = 1;

/// Internal topology & shard-control service ID multiplexed on `peer_listen + 0` / `peer_listen + 2`.
pub const SVC_TOPO: u32 = 0x21;
pub const M_TOPO_SNAPSHOT: u32 = 1;
pub const M_TOPO_WAIT_UPDATE: u32 = 2;
pub const M_TOPO_ANNOUNCE: u32 = 3;
pub const M_SHARD_DRAIN: u32 = 4;
pub const M_SHARD_ACQUIRE: u32 = 5;
pub const M_TOPO_HEARTBEAT: u32 = 6;
pub const M_TOPO_ALLOC_INC: u32 = 7;
pub const M_TOPO_LIFECYCLE: u32 = 8;
pub const M_TOPO_SHARD_OP: u32 = 9;
pub const M_TOPO_UPDATE_ENDPOINTS: u32 = 10;
/// Older servers must reject this method instead of clearing by owner alone.
pub const M_TOPO_REMOVE_GRANT_AT_EPOCH: u32 = 11;
/// Publishes the authoritative virtual shard count and routing algorithm version once.
pub const M_TOPO_INIT_FORMAT: u32 = 12;
/// Starts or repeats a coordinated cross-node cluster usage drain batch (`UL1_35`).
pub const M_TOPO_DRAIN_BATCH_BEGIN: u32 = 13;
/// Reports local usage persistence completion and queries/waits on batch release (`UL1_35`).
pub const M_TOPO_DRAIN_BATCH_REPORT: u32 = 14;
/// Atomically redirects a drained shard override to a live successor without clearing to default hash.
pub const M_TOPO_REDIRECT_GRANT: u32 = 15;

pub(super) const ERR_TOPO_BAD_REQ: u16 = 400;
pub(super) const ERR_TOPO_UNAVAILABLE: u16 = 503;
pub(super) const MAX_TOPO_WAITERS: usize = 256;
pub(super) const MAX_WIRE_DELTA_BYTES: usize = 512 * 1024;

/// Request payload for `M_TOPO_SNAPSHOT` and `M_TOPO_WAIT_UPDATE`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
#[icode(default)]
pub struct WireSnapReq {
  /// Minimum already-observed topology version (`0` for unconditional snapshot).
  pub min_ver: u64,
  /// Long-poll wait timeout in milliseconds (`0` for immediate reply).
  pub wait_ms: u64,
}

/// Typed `SVC_TOPO` state-sync response carrying deltas or snapshot without secondary byte streams.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub enum WireSyncResp {
  /// Operation rejected or failed.
  Err {
    /// Human-readable error message.
    message: String,
  },
  /// No topology change beyond `ver`.
  Unchanged {
    /// Current topology commit version.
    ver: u64,
    /// Current virtual shard count.
    shard_count: u32,
  },
  /// Contiguous ordered deltas advancing the caller to `ver`.
  Deltas {
    /// Latest topology commit version included.
    ver: u64,
    /// Current virtual shard count.
    shard_count: u32,
    /// Ordered topology deltas.
    delta_li: Vec<WireTopoDelta>,
  },
  /// Full topology snapshot at `ver`.
  Snapshot {
    /// Snapshot topology commit version.
    ver: u64,
    /// Current virtual shard count.
    shard_count: u32,
    /// Typed wire topology snapshot.
    snap: WireTopoSnapshot,
  },
}

/// Request payload for `M_TOPO_ANNOUNCE`.
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
#[icode(default)]
pub struct WireAnnounceReq {
  /// Target node id.
  pub id: u64,
  /// Monotonic member incarnation.
  pub incarnation: u64,
  /// Fault-domain locality.
  pub locality: WireLocality,
  /// Reachable network endpoints.
  pub endpoint_li: Vec<WireEndpoint>,
  /// Enabled startup roles mask.
  pub roles: u16,
  /// Ready roles mask.
  pub ready_roles: u16,
  /// Whether the member is transitioning to active serving state.
  pub active: bool,
  /// Initial shard lease grants held by the announcing node.
  pub grant_li: Vec<WireShardGrant>,
}

/// Request payload for `M_TOPO_ALLOC_INC`.
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
#[icode(default)]
pub struct WireAllocIncReq {
  /// Target node id.
  pub id: u64,
  /// Fault-domain locality.
  pub locality: WireLocality,
  /// Reachable network endpoints.
  pub endpoint_li: Vec<WireEndpoint>,
  /// Enabled startup roles mask.
  pub roles: u16,
  /// Ready roles mask.
  pub ready_roles: u16,
  /// Initial active flag.
  pub active: bool,
  /// Caller wall-clock timestamp in milliseconds.
  pub now_ms: u64,
}

/// Response payload for `M_TOPO_ALLOC_INC`.
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
#[icode(default)]
pub struct WireAllocIncResp {
  /// Whether incarnation allocation succeeded.
  pub ok: bool,
  /// Newly allocated monotonic incarnation when `ok == true`.
  pub incarnation: u64,
  /// Resulting topology version.
  pub ver: u64,
  /// Current virtual shard count.
  pub shard_count: u32,
  /// Latest topology snapshot when `ok == true`.
  pub snap: Option<WireTopoSnapshot>,
  /// Error description when `ok == false`.
  pub err: String,
}

/// Request payload for `M_TOPO_INIT_FORMAT`.
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
#[icode(default)]
pub struct WireInitFormatReq {
  /// Requested virtual shard count; `0` accepts the cluster default.
  pub requested_shard_count: u32,
  /// Routing algorithm version bound to the shard count.
  pub route_alg_ver: u16,
}

/// Response payload for `M_TOPO_INIT_FORMAT`.
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
#[icode(default)]
pub struct WireInitFormatResp {
  /// Whether the cluster format is available with the requested values.
  pub ok: bool,
  /// Whether the request conflicts with the durable cluster format.
  pub conflict: bool,
  /// Authoritative virtual shard count when `ok == true`.
  pub shard_count: u32,
  /// Authoritative routing algorithm version when `ok == true`.
  pub route_alg_ver: u16,
  /// Error description when `ok == false`.
  pub err: String,
}

/// Request payload for `M_TOPO_HEARTBEAT`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
#[icode(default)]
pub struct WireHeartbeatReq {
  /// Sender node id.
  pub node_id: u64,
  /// Sender process incarnation.
  pub incarnation: u64,
}

/// Fixed-size rejection reason returned by witness heartbeat checks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
pub enum WireHeartbeatReject {
  /// Heartbeat accepted.
  #[default]
  None,
  /// Member is missing, marked `Down`, or has a newer incarnation.
  StaleOrDownMember,
  /// Target witness is fenced and no longer authoritative.
  WitnessFenced,
}

/// Response payload for `M_TOPO_HEARTBEAT`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
#[icode(default)]
pub struct WireHeartbeatResp {
  /// Whether the witness accepted this heartbeat.
  pub ok: bool,
  /// Structured rejection reason when `ok == false`.
  pub reason: WireHeartbeatReject,
}

/// Typed lifecycle mutation request for `M_TOPO_LIFECYCLE`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, icode::Encode, icode::Decode)]
pub enum WireLifecycleReq {
  /// Transitions a member to draining state.
  BeginDrain {
    /// Target node id.
    node_id: u64,
    /// Target member incarnation.
    incarnation: u64,
    /// Caller timestamp in milliseconds.
    now_ms: u64,
  },
  /// Marks a member down.
  MarkDown {
    /// Target node id.
    node_id: u64,
    /// Target member incarnation.
    incarnation: u64,
    /// Caller timestamp in milliseconds.
    now_ms: u64,
  },
  /// Upserts an authoritative shard owner grant.
  UpsertGrant {
    /// Target shard id.
    shard_id: u64,
    /// Target owner node id.
    owner: u64,
    /// Fencing epoch.
    epoch: u64,
  },
  /// Reserved tag. Servers reject removal without an epoch.
  RemoveGrant {
    /// Target shard id.
    shard_id: u64,
    /// Expected owner node id.
    owner: u64,
  },
  /// Updates cluster virtual shard count.
  SetShardCount {
    /// New virtual shard count.
    shard_count: u32,
  },
}

/// Request payload for `M_TOPO_SHARD_OP` and `M_TOPO_REMOVE_GRANT_AT_EPOCH`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
#[icode(default)]
pub struct WireShardOpReq {
  /// Target shard id.
  pub shard_id: u64,
  /// Owner node id.
  pub owner: u64,
  /// Fencing epoch, also required for conditional removal.
  pub epoch: u64,
  /// `true` clears the shard grant; `false` upserts it.
  pub remove: bool,
}

impl WireShardOpReq {
  pub(super) fn valid_for(&self, method: u32) -> bool {
    self.epoch != 0 && (method == M_TOPO_SHARD_OP || self.remove)
  }
}

/// Request payload for `M_TOPO_REDIRECT_GRANT`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
#[icode(default)]
pub struct WireRedirectGrantReq {
  /// Target shard id.
  pub shard_id: u64,
  /// Expected draining owner node id.
  pub owner: u64,
  /// Expected fencing epoch of the drained lease.
  pub epoch: u64,
  /// Optional explicit successor owner (`0` auto-selects a healthy live DATA peer).
  pub target_owner: u64,
}

/// Request payload for `M_TOPO_UPDATE_ENDPOINTS`.
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
#[icode(default)]
pub struct WireUpdateEndpointsReq {
  /// Target node id.
  pub id: u64,
  /// Member incarnation.
  pub incarnation: u64,
  /// Updated network endpoints.
  pub endpoint_li: Vec<WireEndpoint>,
  /// Expected prior topology version for optimistic compare-and-set.
  pub expected_ver: u64,
  /// Caller timestamp in milliseconds.
  pub now_ms: u64,
}

pub(super) fn wire_net_to_domain(
  locality: WireLocality,
  endpoint_li: Vec<WireEndpoint>,
) -> Result<(Locality, NodeEndpointSet)> {
  let l = from_wire_locality(locality).map_err(|e| Error::Invalid(e.to_string()))?;
  let ep = from_wire_endpoint_li(endpoint_li).map_err(|e| Error::Invalid(e.to_string()))?;
  Ok((l, ep))
}

/// Wire lease grant record carried in `M_TOPO_ANNOUNCE`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
#[icode(default)]
pub struct WireShardGrant {
  pub shard_id: u64,
  pub owner: u64,
  pub epoch: u64,
}

#[cfg(feature = "role-kv")]
#[derive(Debug, Clone)]
pub(super) struct TopoAnnounceReq {
  pub node_id: u64,
  pub incarnation: u64,
  pub locality: Locality,
  pub endpoint_li: NodeEndpointSet,
  pub role_bits: u16,
  pub ready_role_bits: u16,
  pub active: bool,
  pub shard_li: Vec<WireShardGrant>,
}

/// Wire request for `M_SHARD_DRAIN` / `M_SHARD_ACQUIRE`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
#[icode(default)]
pub struct ShardCtrlReq {
  pub shard_id: u64,
}

/// Fenced drain wire request carrying expected owner and epoch (`IF158`).
/// Both expected owner and expected epoch are required and must be non-zero.
#[derive(Debug, Clone, Copy, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct ShardDrainReq {
  pub shard_id: u64,
  pub expected_owner: u64,
  pub expected_epoch: u64,
}

/// Extended fenced drain wire request carrying an optional successor `target_owner`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct ShardDrainTargetReq {
  pub shard_id: u64,
  pub expected_owner: u64,
  pub expected_epoch: u64,
  #[icode(default)]
  pub target_owner: Option<u64>,
}

/// Wire response for `M_SHARD_DRAIN` / `M_SHARD_ACQUIRE`.
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
#[icode(default)]
pub struct ShardCtrlResp {
  pub ok: bool,
  pub epoch: u64,
  pub err: String,
}

/// Cross-core shard drain/acquire command sent to the node's KV coordinator.
pub enum NodeShardCtrlCmd {
  /// Fenced drain: `expected_owner` and `expected_epoch` stay frozen from the issuer's initiation.
  Drain {
    shard_id: u64,
    expected_owner: u64,
    expected_epoch: u64,
    reply: MAsyncTx<mpmc::One<Result<u64>>>,
  },
  /// Fenced drain with successor redirect (`Some(id)` for explicit target, `None` for auto-select).
  DrainTo {
    shard_id: u64,
    expected_owner: u64,
    expected_epoch: u64,
    target_owner: Option<u64>,
    reply: MAsyncTx<mpmc::One<Result<u64>>>,
  },
  Acquire {
    shard_id: u64,
    reply: MAsyncTx<mpmc::One<Result<u64>>>,
  },
  /// A local routing miss may recover an unheld shard, but must respect a completed drain.
  AcquireOnDemand {
    shard_id: u64,
    reply: MAsyncTx<mpmc::One<Result<u64>>>,
  },
}

/// Member status update pushed into [`NodeTopoCoord`].
#[derive(Debug, Clone)]
pub struct MemberUpdate {
  pub id: NodeId,
  pub incarnation: u64,
  pub locality: Locality,
  pub endpoint_li: NodeEndpointSet,
  pub roles: NodeRoleMask,
  pub ready_roles: NodeRoleMask,
  pub active: bool,
}

#[derive(Debug, Clone)]
pub(super) enum TopoSyncPayload {
  Unchanged {
    ver: u64,
    shard_count: u32,
  },
  Deltas {
    ver: u64,
    shard_count: u32,
    delta_li: Vec<anydb_cluster_topo::TopoDelta>,
  },
  Snapshot {
    ver: u64,
    shard_count: u32,
    snap: anydb_cluster_topo::TopoSnapshot,
  },
}

/// Boots consensus-ordered topology hosting on `WitnessNode` (`peer_listen + 2`) on Core 0.
#[cfg(feature = "role-consensus")]
pub(super) fn boot_witness_topo(
  cfg: &DaemonCfg,
  roles: ResolvedRoles,
  node_id: u32,
  relay: &WitnessRelayMesh,
  stop: &Shutdown,
) -> Result<(WitnessTopoHooks, ListenerHandle)> {
  witness::boot_witness_topo_impl(cfg, roles, node_id, relay, stop)
}

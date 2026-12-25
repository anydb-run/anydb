//! Dynamic cluster topology RPC (`SVC_TOPO`), consensus-backed `TopoView`, and shard control (`IF143` + `IF189` + `IF144`).

use anydb_cluster_topo::decode_endpoint_set;
#[cfg(feature = "role-consensus")]
use anydb_net::Shutdown;
use anydb_spi_cluster::NodeRoleMask;
use anydb_spi_type::{Locality, NodeEndpointSet, NodeId};
use hio_chan::{MAsyncTx, mpmc};
use serde::{Deserialize, Serialize};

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
  NodePeerRpcHandler, TopoSyncArgs, TrackedPeers, bind_client_ep_for, build_remote_kv_client,
  fetch_snapshot_from_seeds, spawn_topo_sync_loops, sync_peer_pool, target_for_kv_client,
};
#[cfg(feature = "role-kv")]
pub(super) use super::node_topo_sync::{
  SeedConnCache, allocate_incarnation_from_seeds, announce_to_seeds,
  sync_shard_grant_to_seeds_cached,
};
#[cfg(feature = "role-consensus")]
use super::node_witness::WitnessRelayMesh;
use crate::error::{Error, Result};
#[cfg(feature = "role-consensus")]
use crate::{config::DaemonCfg, role::ResolvedRoles};

mod coord;
mod state;
#[cfg(feature = "role-consensus")]
mod witness;
#[cfg(feature = "role-consensus")]
pub(super) use witness::WitnessTopoHooks;
#[cfg(feature = "role-consensus")]
mod witness_rpc;

pub use coord::NodeTopoCoord;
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
pub(super) use coord::TopoWaitErr;

#[cfg(any(feature = "role-kv", feature = "role-consensus"))]
pub(super) const DEFAULT_VIRTUAL_SHARD_CNT: u32 = 64;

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

pub(super) const ERR_TOPO_BAD_REQ: u16 = 400;
pub(super) const ERR_TOPO_UNAVAILABLE: u16 = 503;
pub(super) const MAX_TOPO_WAITERS: usize = 256;
pub(super) const MAX_WIRE_DELTA_BYTES: usize = 512 * 1024;
pub(super) const SYNC_STATUS_ERR: u8 = 0;
pub(super) const SYNC_STATUS_UNCHANGED: u8 = 1;
pub(super) const SYNC_STATUS_DELTAS: u8 = 2;
pub(super) const SYNC_STATUS_SNAPSHOT: u8 = 3;
pub(super) const LIFECYCLE_BEGIN_DRAIN: u8 = 1;
pub(super) const LIFECYCLE_MARK_DOWN: u8 = 2;
pub(super) const LIFECYCLE_UPSERT_GRANT: u8 = 3;
pub(super) const LIFECYCLE_REMOVE_GRANT: u8 = 4;
pub(super) const LIFECYCLE_SET_SHARD_COUNT: u8 = 5;

pub(super) type WireLoc = (u16, u16, u16, u8, u8);
pub(super) type WireSnapReq = (u64, u64);
pub(super) type WireSyncResp = (u8, u64, u32, Vec<Vec<u8>>, Vec<u8>, String);
pub(super) type WireAnnounceReq = (
  u64,
  u64,
  WireLoc,
  Vec<u8>,
  u16,
  u16,
  bool,
  Vec<(u64, u64, u64)>,
);
pub(super) type WireAllocIncReq = (u64, WireLoc, Vec<u8>, u16, u16, bool, u64);
pub(super) type WireAllocIncResp = (bool, u64, u64, u32, Vec<u8>, String);
pub(super) type WireHeartbeatReq = (u64, u64);
pub(super) type WireHeartbeatResp = (bool, String);
pub(super) type WireLifecycleReq = (u8, u64, u64, u64, u64, u32);
pub(super) type WireShardOpReq = (u64, u64, u64, bool);
pub(super) type WireUpdateEndpointsReq = (u64, u64, Vec<u8>, u64, u64);

pub(super) fn decode_wire_net(
  loc: WireLoc,
  ep_bytes: &[u8],
) -> Result<(Locality, NodeEndpointSet)> {
  let l = Locality::from_raw_parts(loc.0, loc.1, loc.2, loc.3, loc.4)
    .map_err(|e| Error::Invalid(e.to_string()))?;
  let ep = decode_endpoint_set(ep_bytes).map_err(|e| Error::Invalid(e.to_string()))?;
  Ok((l, ep))
}

/// Wire lease grant record carried in `M_TOPO_ANNOUNCE`.
#[derive(Debug, Clone, Serialize, Deserialize)]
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
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShardCtrlReq {
  pub shard_id: u64,
}

/// Fenced drain wire request carrying expected owner and epoch (`IF158`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShardDrainReq {
  pub shard_id: u64,
  #[serde(default)]
  pub expected_owner: Option<u64>,
  #[serde(default)]
  pub expected_epoch: Option<u64>,
}

/// Wire response for `M_SHARD_DRAIN` / `M_SHARD_ACQUIRE`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShardCtrlResp {
  pub ok: bool,
  pub epoch: u64,
  pub err: String,
}

/// Cross-core shard drain/acquire command sent to the node's KV coordinator.
pub enum NodeShardCtrlCmd {
  Drain {
    shard_id: u64,
    expected_owner: Option<u64>,
    expected_epoch: Option<u64>,
    reply: MAsyncTx<mpmc::One<Result<u64>>>,
  },
  Acquire {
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

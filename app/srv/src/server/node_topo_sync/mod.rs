//! Seed discovery, persistent connection reuse, peer-pool sync, and composite peer RPC (`IF89` + `IF186`).

#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-compact",
  feature = "role-cron",
  feature = "role-worker",
  feature = "dns",
  feature = "mail_send"
))]
use core::result::Result as CoreResult;

use anydb_cluster_topo::TopoDelta;
#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-compact",
  feature = "role-cron",
  feature = "role-worker",
  feature = "dns",
  feature = "mail_send"
))]
use anydb_cluster_topo::TopoSnapshot;
#[cfg(any(
  feature = "role-consensus",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-compact",
  feature = "role-cron",
  feature = "role-worker",
  feature = "dns",
  feature = "mail_send"
))]
use hio_rpc::{MsgKind, RpcFrame, RpcResult, RpcStream, write_rpc_frame};

#[cfg(any(
  feature = "role-consensus",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-compact",
  feature = "role-cron",
  feature = "role-worker",
  feature = "dns",
  feature = "mail_send"
))]
use super::node_topo::SVC_TOPO;
use super::node_topo::{TopoSyncPayload, WireSyncResp};
#[cfg(any(
  feature = "role-consensus",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-compact",
  feature = "role-cron",
  feature = "role-worker",
  feature = "dns",
  feature = "mail_send"
))]
use crate::error::Result;

#[cfg(feature = "role-kv")]
mod announce_grants;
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
mod drain;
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
mod heartbeat;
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
mod rpc_handler;
#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-compact",
  feature = "role-cron",
  feature = "role-worker",
  feature = "dns",
  feature = "mail_send"
))]
mod seed_poll;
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
mod seeds;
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
mod sync_loop;

#[cfg(feature = "role-kv")]
pub use announce_grants::{StartupGrants, publish_startup_grants, split_startup_grants};
#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-compact",
  feature = "role-cron",
  feature = "role-worker",
  feature = "dns",
  feature = "mail_send"
))]
pub(in crate::server) use seed_poll::{
  SeedRpcCallErr, SeedTargetCall, TopoSeedPollOutcome, TopoSeedPollReq, TopoSeedPollSource,
  poll_topo_seed_once,
};
#[cfg(feature = "role-kv")]
pub(super) use seeds::{
  SeedConnCache, announce_drain_to_seeds, sync_shard_grant_to_seeds_cached,
  sync_shard_redirect_to_seeds_cached,
};
#[cfg(feature = "role-kv")]
pub(super) use seeds::{allocate_incarnation_from_seeds_with_mtls, announce_to_seeds_with_mtls};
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
pub(in crate::server) use sync_loop::spawn_topo_sync_loops_with_wake;
#[cfg(all(feature = "quic-mtls", feature = "role-kv"))]
pub(super) use sync_loop::sync_peer_pool_with_mtls;
#[cfg(all(
  feature = "quic-mtls",
  any(
    feature = "role-kv",
    feature = "role-sql",
    feature = "role-s3",
    feature = "role-compact",
    feature = "role-cron",
    feature = "role-worker",
    feature = "dns",
    feature = "mail_send"
  )
))]
pub(super) use sync_loop::{
  PeerTopoSyncArgs, build_remote_kv_client_with_mtls, spawn_topo_sync_loops_with_mtls,
  spawn_topo_sync_loops_with_mtls_and_wake,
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
pub use {
  drain::{
    ClusterDrainBarrierReq, ClusterDrainCtx, begin_cluster_drain_to_seeds, consensus_seed_li,
    report_cluster_drain_to_seeds, resolve_cluster_drain_ctx, wait_cluster_drain_barrier,
  },
  rpc_handler::NodePeerRpcHandler,
  seeds::{bind_client_ep_for, fetch_snapshot_from_seeds, fetch_snapshot_from_seeds_with_mtls},
  sync_loop::{
    TopoSyncArgs, TrackedPeers, build_remote_kv_client, spawn_topo_sync_loops, sync_peer_pool,
    sync_peer_pool_on_refresh, target_for_kv_client,
  },
};

#[cfg(any(
  feature = "role-consensus",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-compact",
  feature = "role-cron",
  feature = "role-worker",
  feature = "dns",
  feature = "mail_send"
))]
pub(super) fn sync_payload_to_wire(payload: Result<TopoSyncPayload>) -> WireSyncResp {
  match payload {
    Ok(TopoSyncPayload::Unchanged { ver, shard_count }) => {
      WireSyncResp::Unchanged { ver, shard_count }
    }
    Ok(TopoSyncPayload::Deltas {
      ver,
      shard_count,
      delta_li,
    }) => WireSyncResp::Deltas {
      ver,
      shard_count,
      delta_li: delta_li.iter().map(TopoDelta::to_wire).collect(),
    },
    Ok(TopoSyncPayload::Snapshot {
      ver,
      shard_count,
      snap,
    }) => WireSyncResp::Snapshot {
      ver,
      shard_count,
      snap: snap.to_wire(),
    },
    Err(err) => WireSyncResp::Err {
      message: err.to_string(),
    },
  }
}

#[cfg(any(
  feature = "role-consensus",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-compact",
  feature = "role-cron",
  feature = "role-worker",
  feature = "dns",
  feature = "mail_send"
))]
pub(super) async fn write_topo_frame<St: RpcStream>(
  stream: &mut St,
  method_id: u32,
  payload: Vec<u8>,
) -> RpcResult<()> {
  write_rpc_frame(
    stream,
    &RpcFrame::new(MsgKind::RespOk, SVC_TOPO, method_id, payload),
    true,
  )
  .await
}

#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-compact",
  feature = "role-cron",
  feature = "role-worker",
  feature = "dns",
  feature = "mail_send"
))]
fn wire_to_sync_payload(resp: WireSyncResp) -> CoreResult<TopoSyncPayload, String> {
  match resp {
    WireSyncResp::Unchanged { ver, shard_count } => {
      Ok(TopoSyncPayload::Unchanged { ver, shard_count })
    }
    WireSyncResp::Deltas {
      ver,
      shard_count,
      delta_li: wire_li,
    } => {
      let mut delta_li = Vec::with_capacity(wire_li.len());
      for w in wire_li {
        delta_li.push(TopoDelta::from_wire(w).map_err(|e| e.to_string())?);
      }
      Ok(TopoSyncPayload::Deltas {
        ver,
        shard_count,
        delta_li,
      })
    }
    WireSyncResp::Snapshot {
      ver,
      shard_count,
      snap,
    } => Ok(TopoSyncPayload::Snapshot {
      ver,
      shard_count,
      snap: TopoSnapshot::from_wire(snap).map_err(|e| e.to_string())?,
    }),
    WireSyncResp::Err { message } => Err(if message.is_empty() {
      String::from("topology error")
    } else {
      message
    }),
  }
}

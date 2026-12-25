//! Seed discovery, persistent connection reuse, peer-pool sync, and composite peer RPC (`IF89` + `IF186`).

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
use core::result::Result as CoreResult;

use anydb_cluster_topo::TopoDelta;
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
use anydb_cluster_topo::TopoSnapshot;
use hio::PlatDriver;
use hio_quic_plain::PlainStream;
use hio_rpc::{MsgKind, RpcFrame, RpcResult, write_frame};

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
use super::node_topo::WireSyncResp;
use super::node_topo::{
  SVC_TOPO, SYNC_STATUS_DELTAS, SYNC_STATUS_ERR, SYNC_STATUS_SNAPSHOT, SYNC_STATUS_UNCHANGED,
  TopoSyncPayload,
};
use crate::error::Result;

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
pub(super) use seeds::{SeedConnCache, announce_drain_to_seeds, sync_shard_grant_to_seeds_cached};
#[cfg(feature = "role-kv")]
pub use seeds::{allocate_incarnation_from_seeds, announce_to_seeds};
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
  rpc_handler::NodePeerRpcHandler,
  seeds::{bind_client_ep_for, fetch_snapshot_from_seeds},
  sync_loop::{
    TopoSyncArgs, TrackedPeers, build_remote_kv_client, spawn_topo_sync_loops, sync_peer_pool,
    target_for_kv_client,
  },
};

pub(super) fn sync_payload_to_wire(
  payload: Result<TopoSyncPayload>,
) -> super::node_topo::WireSyncResp {
  match payload {
    Ok(TopoSyncPayload::Unchanged { ver, shard_count }) => (
      SYNC_STATUS_UNCHANGED,
      ver,
      shard_count,
      Vec::new(),
      Vec::new(),
      String::new(),
    ),
    Ok(TopoSyncPayload::Deltas {
      ver,
      shard_count,
      delta_li,
    }) => (
      SYNC_STATUS_DELTAS,
      ver,
      shard_count,
      delta_li.iter().map(TopoDelta::encode).collect(),
      Vec::new(),
      String::new(),
    ),
    Ok(TopoSyncPayload::Snapshot {
      ver,
      shard_count,
      snap,
    }) => (
      SYNC_STATUS_SNAPSHOT,
      ver,
      shard_count,
      Vec::new(),
      snap.encode(),
      String::new(),
    ),
    Err(err) => (
      SYNC_STATUS_ERR,
      0,
      0,
      Vec::new(),
      Vec::new(),
      err.to_string(),
    ),
  }
}

pub(super) async fn write_topo_frame(
  stream: &mut PlainStream<PlatDriver>,
  method_id: u32,
  payload: Vec<u8>,
) -> RpcResult<()> {
  write_frame(
    stream,
    &RpcFrame::new(MsgKind::RespOk, SVC_TOPO, method_id, payload),
    true,
  )
  .await
}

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
fn wire_to_sync_payload(resp: WireSyncResp) -> CoreResult<TopoSyncPayload, String> {
  let (status, ver, shard_count, delta_byte_li, snap_bytes, err) = resp;
  match status {
    SYNC_STATUS_UNCHANGED => Ok(TopoSyncPayload::Unchanged { ver, shard_count }),
    SYNC_STATUS_DELTAS => {
      let mut delta_li = Vec::with_capacity(delta_byte_li.len());
      for raw in delta_byte_li {
        delta_li.push(TopoDelta::decode(&raw).map_err(|e| e.to_string())?);
      }
      Ok(TopoSyncPayload::Deltas {
        ver,
        shard_count,
        delta_li,
      })
    }
    SYNC_STATUS_SNAPSHOT => Ok(TopoSyncPayload::Snapshot {
      ver,
      shard_count,
      snap: TopoSnapshot::decode(&snap_bytes).map_err(|e| e.to_string())?,
    }),
    _ => Err(if err.is_empty() {
      String::from("topology error")
    } else {
      err
    }),
  }
}

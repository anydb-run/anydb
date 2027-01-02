//! Composite peer RPC handler multiplexing `SVC_KV` and `SVC_TOPO` (`IF89` + `RV39_05`).

use core::time::Duration;

use anydb_kv_rpc::{KvLocalStore, KvRpcHandler};
use anydb_spi_cluster::NodeRoleMask;
use anydb_spi_type::{Epoch, NodeId, ShardId, TopoVer};
use hio_chan::{MAsyncTx, mpmc};
use hio_quic_plain::PlainStream;
use hio_rpc::{
  CallCtx, RpcFrame, RpcHandler, RpcResult, RpcStream, StreamRpcHandler, decode_msg, encode_msg,
  send_rpc_err,
};
use hio_trait::UdpDriver;

use super::{sync_payload_to_wire, write_topo_frame};
use crate::{
  error::Result,
  server::node_topo::{
    DecodedTopoWrite, ERR_TOPO_BAD_REQ, ERR_TOPO_UNAVAILABLE, M_SHARD_ACQUIRE, M_SHARD_DRAIN,
    M_TOPO_ALLOC_INC, M_TOPO_ANNOUNCE, M_TOPO_HEARTBEAT, M_TOPO_LIFECYCLE, M_TOPO_REDIRECT_GRANT,
    M_TOPO_REMOVE_GRANT_AT_EPOCH, M_TOPO_SHARD_OP, M_TOPO_SNAPSHOT, M_TOPO_UPDATE_ENDPOINTS,
    M_TOPO_WAIT_UPDATE, MemberUpdate, NodeShardCtrlCmd, NodeTopoCoord, SVC_TOPO, ShardCtrlReq,
    ShardCtrlResp, ShardDrainTargetReq, TopoSyncPayload, TopoWaitErr, WireAllocIncResp,
    WireHeartbeatReq, WireSnapReq, decode_topo_write_req,
  },
};

/// Composite RPC handler serving `SVC_KV` and `SVC_TOPO` on `peer_listen + 0` (`IF89`).
#[derive(Clone)]
pub struct NodePeerRpcHandler<S> {
  kv: KvRpcHandler<S>,
  topo: NodeTopoCoord,
  read_only: bool,
  shard_ctrl: Option<MAsyncTx<mpmc::Ring<NodeShardCtrlCmd>>>,
}

impl<S: KvLocalStore + Clone + 'static> NodePeerRpcHandler<S> {
  /// Creates a multiplexed handler wrapping `kv` and `topo`.
  #[must_use]
  pub fn new(
    kv: KvRpcHandler<S>,
    topo: NodeTopoCoord,
    shard_ctrl: Option<MAsyncTx<mpmc::Ring<NodeShardCtrlCmd>>>,
  ) -> Self {
    Self {
      kv,
      topo,
      read_only: false,
      shard_ctrl,
    }
  }

  /// Only serve committed topology reads and local shard control on a data replica.
  #[must_use]
  pub fn read_only_topology(mut self) -> Self {
    self.read_only = true;
    self
  }
}

impl<St: RpcStream + 'static, S: KvLocalStore + Clone + 'static> StreamRpcHandler<St>
  for NodePeerRpcHandler<S>
{
  async fn handle(&self, ctx: CallCtx, first: RpcFrame, stream: St) -> RpcResult<()> {
    self.handle_stream(ctx, first, stream).await
  }
}

impl<D: UdpDriver + 'static, S: KvLocalStore + Clone + 'static> RpcHandler<D>
  for NodePeerRpcHandler<S>
{
  async fn handle(&self, ctx: CallCtx, first: RpcFrame, stream: PlainStream<D>) -> RpcResult<()> {
    <Self as StreamRpcHandler<PlainStream<D>>>::handle(self, ctx, first, stream).await
  }
}

impl<S: KvLocalStore + Clone + 'static> NodePeerRpcHandler<S> {
  async fn handle_stream<St: RpcStream + 'static>(
    &self,
    ctx: CallCtx,
    first: RpcFrame,
    mut stream: St,
  ) -> RpcResult<()> {
    if first.service_id != SVC_TOPO {
      return <KvRpcHandler<S> as StreamRpcHandler<St>>::handle(&self.kv, ctx, first, stream).await;
    }
    if self.read_only
      && !matches!(
        first.method_id,
        M_TOPO_SNAPSHOT | M_TOPO_WAIT_UPDATE | M_SHARD_DRAIN | M_SHARD_ACQUIRE
      )
    {
      return send_rpc_err(
        &mut stream,
        SVC_TOPO,
        first.method_id,
        ERR_TOPO_UNAVAILABLE,
        "topology mutation requires a witness",
      )
      .await;
    }
    match first.method_id {
      M_TOPO_SNAPSHOT => {
        let Ok(req) = decode_msg::<WireSnapReq>(&first.payload) else {
          return send_rpc_err(
            &mut stream,
            SVC_TOPO,
            M_TOPO_SNAPSHOT,
            ERR_TOPO_BAD_REQ,
            "bad snap req",
          )
          .await;
        };
        let res = self.topo.build_snapshot().await.map(|(ver, sc, snap)| {
          if req.min_ver > 0 && ver <= req.min_ver {
            TopoSyncPayload::Unchanged {
              ver,
              shard_count: sc,
            }
          } else {
            TopoSyncPayload::Snapshot {
              ver,
              shard_count: sc,
              snap,
            }
          }
        });
        write_topo_frame(
          &mut stream,
          M_TOPO_SNAPSHOT,
          encode_msg(&sync_payload_to_wire(res))?,
        )
        .await
      }
      M_TOPO_WAIT_UPDATE => {
        let Ok(req) = decode_msg::<WireSnapReq>(&first.payload) else {
          return send_rpc_err(
            &mut stream,
            SVC_TOPO,
            M_TOPO_WAIT_UPDATE,
            ERR_TOPO_BAD_REQ,
            "bad wait req",
          )
          .await;
        };
        let res = match self
          .topo
          .wait_for_sync(
            req.min_ver,
            Duration::from_millis(req.wait_ms.clamp(10, 10_000)),
          )
          .await
        {
          Ok(payload) => Ok(payload),
          Err(TopoWaitErr::TooManyWaiters) => {
            return send_rpc_err(
              &mut stream,
              SVC_TOPO,
              M_TOPO_WAIT_UPDATE,
              ERR_TOPO_UNAVAILABLE,
              "too many topology waiters",
            )
            .await;
          }
          Err(TopoWaitErr::Other(err)) => Err(err),
        };
        write_topo_frame(
          &mut stream,
          M_TOPO_WAIT_UPDATE,
          encode_msg(&sync_payload_to_wire(res))?,
        )
        .await
      }
      M_TOPO_HEARTBEAT => {
        let Ok(_) = decode_msg::<WireHeartbeatReq>(&first.payload) else {
          return send_rpc_err(
            &mut stream,
            SVC_TOPO,
            M_TOPO_HEARTBEAT,
            ERR_TOPO_BAD_REQ,
            "bad heartbeat req",
          )
          .await;
        };
        send_rpc_err(
          &mut stream,
          SVC_TOPO,
          M_TOPO_HEARTBEAT,
          ERR_TOPO_UNAVAILABLE,
          "heartbeat is only accepted on consensus witness ports",
        )
        .await
      }
      M_TOPO_ANNOUNCE
      | M_TOPO_ALLOC_INC
      | M_TOPO_UPDATE_ENDPOINTS
      | M_TOPO_LIFECYCLE
      | M_TOPO_SHARD_OP
      | M_TOPO_REMOVE_GRANT_AT_EPOCH
      | M_TOPO_REDIRECT_GRANT => {
        let decoded = match decode_topo_write_req(first.method_id, &first.payload) {
          Ok(Some(cmd)) => cmd,
          Ok(None) => {
            return send_rpc_err(
              &mut stream,
              SVC_TOPO,
              first.method_id,
              404,
              "unknown topo method",
            )
            .await;
          }
          Err((code, msg)) => {
            return send_rpc_err(&mut stream, SVC_TOPO, first.method_id, code, &msg).await;
          }
        };
        handle_peer_topo_write(&self.topo, first.method_id, decoded, &mut stream).await
      }
      M_SHARD_DRAIN | M_SHARD_ACQUIRE => {
        handle_shard_ctrl(
          self.shard_ctrl.as_ref(),
          first.method_id,
          &first.payload,
          &mut stream,
        )
        .await
      }
      _ => {
        send_rpc_err(
          &mut stream,
          SVC_TOPO,
          first.method_id,
          404,
          "unknown topo method",
        )
        .await
      }
    }
  }
}

async fn build_sync_reply(topo: &NodeTopoCoord, res: Result<()>) -> Result<TopoSyncPayload> {
  res?;
  let (ver, sc, snap) = topo.build_snapshot().await?;
  Ok(TopoSyncPayload::Snapshot {
    ver,
    shard_count: sc,
    snap,
  })
}

async fn handle_peer_topo_write<St: RpcStream>(
  topo: &NodeTopoCoord,
  method_id: u32,
  decoded: DecodedTopoWrite,
  stream: &mut St,
) -> RpcResult<()> {
  match decoded {
    DecodedTopoWrite::Announce {
      id,
      incarnation,
      locality,
      endpoint_li,
      roles,
      ready_roles,
      active,
      grant_li,
    } => {
      let update = MemberUpdate {
        id: NodeId::new(id),
        incarnation,
        locality,
        endpoint_li,
        roles: NodeRoleMask::from_raw(roles),
        ready_roles: NodeRoleMask::from_raw(ready_roles),
        active,
      };
      let res = topo
        .authoritative_announce(update, grant_li, 0)
        .await
        .map(|(sc, snap)| TopoSyncPayload::Snapshot {
          ver: snap.ver.0,
          shard_count: sc,
          snap,
        });
      write_topo_frame(
        stream,
        M_TOPO_ANNOUNCE,
        encode_msg(&sync_payload_to_wire(res))?,
      )
      .await
    }
    DecodedTopoWrite::AllocInc {
      id,
      locality,
      endpoint_li,
      roles,
      ready_roles,
      active,
    } => {
      let resp: WireAllocIncResp = match topo
        .allocate_incarnation_with_snapshot(
          NodeId::new(id),
          (locality, endpoint_li),
          NodeRoleMask::from_raw(roles),
          NodeRoleMask::from_raw(ready_roles),
          active,
        )
        .await
      {
        Ok((inc, ver, sc, snap)) => WireAllocIncResp {
          ok: true,
          incarnation: inc,
          ver,
          shard_count: sc,
          snap: Some(snap.to_wire()),
          err: String::new(),
        },
        Err(e) => WireAllocIncResp {
          ok: false,
          incarnation: 0,
          ver: 0,
          shard_count: 0,
          snap: None,
          err: e.to_string(),
        },
      };
      write_topo_frame(stream, M_TOPO_ALLOC_INC, encode_msg(&resp)?).await
    }
    DecodedTopoWrite::UpdateEndpoints {
      id,
      incarnation,
      endpoint_li,
      expected_ver,
    } => {
      let res = topo
        .update_member_endpoints(
          NodeId::new(id),
          incarnation,
          endpoint_li,
          TopoVer(expected_ver),
        )
        .await
        .map(|_| ());
      let sync = build_sync_reply(topo, res).await;
      write_topo_frame(
        stream,
        M_TOPO_UPDATE_ENDPOINTS,
        encode_msg(&sync_payload_to_wire(sync))?,
      )
      .await
    }
    DecodedTopoWrite::BeginDrain {
      node_id,
      incarnation,
    } => {
      let res = topo
        .begin_drain_member(NodeId::new(node_id), incarnation)
        .await;
      let sync = build_sync_reply(topo, res).await;
      write_topo_frame(stream, method_id, encode_msg(&sync_payload_to_wire(sync))?).await
    }
    DecodedTopoWrite::MarkDown {
      node_id,
      incarnation,
    } => {
      let res = topo
        .mark_down_member(NodeId::new(node_id), incarnation)
        .await;
      let sync = build_sync_reply(topo, res).await;
      write_topo_frame(stream, method_id, encode_msg(&sync_payload_to_wire(sync))?).await
    }
    DecodedTopoWrite::UpsertGrant {
      shard_id,
      owner,
      epoch,
    } => {
      topo
        .upsert_shard_grant(
          ShardId::new(shard_id),
          NodeId::new(owner),
          Epoch::new(epoch),
        )
        .await;
      let sync = build_sync_reply(topo, Ok(())).await;
      write_topo_frame(stream, method_id, encode_msg(&sync_payload_to_wire(sync))?).await
    }
    DecodedTopoWrite::SetShardCount { shard_count } => {
      let res = topo.try_set_shard_count(shard_count).await;
      let sync = build_sync_reply(topo, res).await;
      write_topo_frame(stream, method_id, encode_msg(&sync_payload_to_wire(sync))?).await
    }
    DecodedTopoWrite::ShardOp(req) => {
      if req.remove {
        topo
          .remove_shard_grant_at_epoch(
            ShardId::new(req.shard_id),
            NodeId::new(req.owner),
            Epoch::new(req.epoch),
          )
          .await;
      } else {
        topo
          .upsert_shard_grant(
            ShardId::new(req.shard_id),
            NodeId::new(req.owner),
            Epoch::new(req.epoch),
          )
          .await;
      }
      let sync = build_sync_reply(topo, Ok(())).await;
      write_topo_frame(stream, method_id, encode_msg(&sync_payload_to_wire(sync))?).await
    }
    DecodedTopoWrite::RedirectGrant(req) => {
      let target = (req.target_owner != 0).then_some(NodeId::new(req.target_owner));
      let res = topo
        .redirect_shard_grant(
          ShardId::new(req.shard_id),
          NodeId::new(req.owner),
          Epoch::new(req.epoch),
          target,
        )
        .await
        .map(|_| ());
      let sync = build_sync_reply(topo, res).await;
      write_topo_frame(stream, method_id, encode_msg(&sync_payload_to_wire(sync))?).await
    }
  }
}

async fn handle_shard_ctrl<St: RpcStream>(
  ctrl: Option<&MAsyncTx<mpmc::Ring<NodeShardCtrlCmd>>>,
  method_id: u32,
  payload: &[u8],
  stream: &mut St,
) -> RpcResult<()> {
  let Some(tx) = ctrl else {
    return send_rpc_err(
      stream,
      SVC_TOPO,
      method_id,
      ERR_TOPO_UNAVAILABLE,
      "node does not host local KV shards",
    )
    .await;
  };
  let (reply_tx, reply_rx) = mpmc::one_async();
  let cmd = if method_id == M_SHARD_DRAIN {
    let Ok(req) = decode_msg::<ShardDrainTargetReq>(payload) else {
      return send_rpc_err(
        stream,
        SVC_TOPO,
        method_id,
        ERR_TOPO_BAD_REQ,
        "bad shard drain req",
      )
      .await;
    };
    if req.expected_owner == 0 || req.expected_epoch == 0 || req.target_owner == Some(0) {
      return send_rpc_err(
        stream,
        SVC_TOPO,
        method_id,
        ERR_TOPO_BAD_REQ,
        "bad shard drain req",
      )
      .await;
    }
    NodeShardCtrlCmd::DrainTo {
      shard_id: req.shard_id,
      expected_owner: req.expected_owner,
      expected_epoch: req.expected_epoch,
      target_owner: req.target_owner,
      reply: reply_tx,
    }
  } else {
    let Ok(req) = decode_msg::<ShardCtrlReq>(payload) else {
      return send_rpc_err(
        stream,
        SVC_TOPO,
        method_id,
        ERR_TOPO_BAD_REQ,
        "bad shard acquire req",
      )
      .await;
    };
    NodeShardCtrlCmd::Acquire {
      shard_id: req.shard_id,
      reply: reply_tx,
    }
  };
  if tx.send(cmd).await.is_err() {
    return send_rpc_err(
      stream,
      SVC_TOPO,
      method_id,
      ERR_TOPO_UNAVAILABLE,
      "shard control loop closed",
    )
    .await;
  }
  let resp = match reply_rx.recv().await {
    Ok(Ok(epoch)) => ShardCtrlResp {
      ok: true,
      epoch,
      err: String::new(),
    },
    Ok(Err(err)) => ShardCtrlResp {
      ok: false,
      epoch: 0,
      err: err.to_string(),
    },
    Err(_) => ShardCtrlResp {
      ok: false,
      epoch: 0,
      err: String::from("shard control reply dropped"),
    },
  };
  write_topo_frame(stream, method_id, encode_msg(&resp)?).await
}

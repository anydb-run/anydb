//! Composite peer RPC handler multiplexing `SVC_KV` and `SVC_TOPO` (`IF89` + `RV39_05`).

use core::time::Duration;

use anydb_cluster_topo::from_wire_endpoint_li;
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
    ERR_TOPO_BAD_REQ, ERR_TOPO_UNAVAILABLE, M_SHARD_ACQUIRE, M_SHARD_DRAIN, M_TOPO_ALLOC_INC,
    M_TOPO_ANNOUNCE, M_TOPO_HEARTBEAT, M_TOPO_LIFECYCLE, M_TOPO_REDIRECT_GRANT,
    M_TOPO_REMOVE_GRANT_AT_EPOCH, M_TOPO_SHARD_OP, M_TOPO_SNAPSHOT, M_TOPO_UPDATE_ENDPOINTS,
    M_TOPO_WAIT_UPDATE, MemberUpdate, NodeShardCtrlCmd, NodeTopoCoord, SVC_TOPO, ShardCtrlReq,
    ShardCtrlResp, ShardDrainTargetReq, TopoSyncPayload, TopoWaitErr, WireAllocIncReq,
    WireAllocIncResp, WireAnnounceReq, WireHeartbeatReq, WireLifecycleReq, WireRedirectGrantReq,
    WireShardOpReq, WireSnapReq, WireUpdateEndpointsReq, wire_net_to_domain,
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
      M_TOPO_ANNOUNCE => {
        let Ok(req) = decode_msg::<WireAnnounceReq>(&first.payload) else {
          return send_rpc_err(
            &mut stream,
            SVC_TOPO,
            M_TOPO_ANNOUNCE,
            ERR_TOPO_BAD_REQ,
            "bad announce req",
          )
          .await;
        };
        let Ok((locality, endpoint_li)) = wire_net_to_domain(req.locality, req.endpoint_li) else {
          return send_rpc_err(
            &mut stream,
            SVC_TOPO,
            M_TOPO_ANNOUNCE,
            ERR_TOPO_BAD_REQ,
            "invalid announce locality/endpoints",
          )
          .await;
        };
        let update = MemberUpdate {
          id: NodeId::new(req.id),
          incarnation: req.incarnation,
          locality,
          endpoint_li,
          roles: NodeRoleMask::from_raw(req.roles),
          ready_roles: NodeRoleMask::from_raw(req.ready_roles),
          active: req.active,
        };
        let res = self
          .topo
          .authoritative_announce(update, req.grant_li, 0)
          .await
          .map(|(sc, snap)| TopoSyncPayload::Snapshot {
            ver: snap.ver.0,
            shard_count: sc,
            snap,
          });
        write_topo_frame(
          &mut stream,
          M_TOPO_ANNOUNCE,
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
      M_TOPO_ALLOC_INC => {
        let Ok(req) = decode_msg::<WireAllocIncReq>(&first.payload) else {
          return send_rpc_err(
            &mut stream,
            SVC_TOPO,
            M_TOPO_ALLOC_INC,
            ERR_TOPO_BAD_REQ,
            "bad alloc_inc req",
          )
          .await;
        };
        let Ok((locality, endpoint_li)) = wire_net_to_domain(req.locality, req.endpoint_li) else {
          return send_rpc_err(
            &mut stream,
            SVC_TOPO,
            M_TOPO_ALLOC_INC,
            ERR_TOPO_BAD_REQ,
            "invalid alloc_inc locality/endpoints",
          )
          .await;
        };
        let resp: WireAllocIncResp = match self
          .topo
          .allocate_incarnation_with_snapshot(
            NodeId::new(req.id),
            (locality, endpoint_li),
            NodeRoleMask::from_raw(req.roles),
            NodeRoleMask::from_raw(req.ready_roles),
            req.active,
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
        write_topo_frame(&mut stream, M_TOPO_ALLOC_INC, encode_msg(&resp)?).await
      }
      M_TOPO_UPDATE_ENDPOINTS => {
        let Ok(req) = decode_msg::<WireUpdateEndpointsReq>(&first.payload) else {
          return send_rpc_err(
            &mut stream,
            SVC_TOPO,
            M_TOPO_UPDATE_ENDPOINTS,
            ERR_TOPO_BAD_REQ,
            "bad update_endpoints req",
          )
          .await;
        };
        let Ok(ep_li) = from_wire_endpoint_li(req.endpoint_li) else {
          return send_rpc_err(
            &mut stream,
            SVC_TOPO,
            M_TOPO_UPDATE_ENDPOINTS,
            ERR_TOPO_BAD_REQ,
            "invalid endpoint set",
          )
          .await;
        };
        let sync = match self
          .topo
          .update_member_endpoints(
            NodeId::new(req.id),
            req.incarnation,
            ep_li,
            TopoVer(req.expected_ver),
          )
          .await
        {
          Ok(_) => {
            self
              .topo
              .build_snapshot()
              .await
              .map(|(ver, sc, snap)| TopoSyncPayload::Snapshot {
                ver,
                shard_count: sc,
                snap,
              })
          }
          Err(e) => Err(e),
        };
        write_topo_frame(
          &mut stream,
          M_TOPO_UPDATE_ENDPOINTS,
          encode_msg(&sync_payload_to_wire(sync))?,
        )
        .await
      }
      M_TOPO_LIFECYCLE => {
        let Ok(req) = decode_msg::<WireLifecycleReq>(&first.payload) else {
          return send_rpc_err(
            &mut stream,
            SVC_TOPO,
            M_TOPO_LIFECYCLE,
            ERR_TOPO_BAD_REQ,
            "bad lifecycle req",
          )
          .await;
        };
        let res: Result<()> = match req {
          WireLifecycleReq::BeginDrain {
            node_id,
            incarnation,
            ..
          } => {
            self
              .topo
              .begin_drain_member(NodeId::new(node_id), incarnation)
              .await
          }
          WireLifecycleReq::MarkDown {
            node_id,
            incarnation,
            ..
          } => {
            self
              .topo
              .mark_down_member(NodeId::new(node_id), incarnation)
              .await
          }
          WireLifecycleReq::UpsertGrant {
            shard_id,
            owner,
            epoch,
          } => {
            self
              .topo
              .upsert_shard_grant(
                ShardId::new(shard_id),
                NodeId::new(owner),
                Epoch::new(epoch),
              )
              .await;
            Ok(())
          }
          WireLifecycleReq::RemoveGrant { .. } => {
            return send_rpc_err(
              &mut stream,
              SVC_TOPO,
              first.method_id,
              ERR_TOPO_BAD_REQ,
              "grant removal requires a fencing epoch",
            )
            .await;
          }
          WireLifecycleReq::SetShardCount { shard_count } => {
            self.topo.set_shard_count(shard_count).await;
            Ok(())
          }
        };
        let sync = match res {
          Ok(()) => {
            self
              .topo
              .build_snapshot()
              .await
              .map(|(ver, sc, snap)| TopoSyncPayload::Snapshot {
                ver,
                shard_count: sc,
                snap,
              })
          }
          Err(e) => Err(e),
        };
        write_topo_frame(
          &mut stream,
          M_TOPO_LIFECYCLE,
          encode_msg(&sync_payload_to_wire(sync))?,
        )
        .await
      }
      M_TOPO_SHARD_OP | M_TOPO_REMOVE_GRANT_AT_EPOCH => {
        let Some(req) = decode_msg::<WireShardOpReq>(&first.payload)
          .ok()
          .filter(|req| req.valid_for(first.method_id))
        else {
          return send_rpc_err(
            &mut stream,
            SVC_TOPO,
            first.method_id,
            ERR_TOPO_BAD_REQ,
            "bad shard op req",
          )
          .await;
        };
        if req.remove {
          self
            .topo
            .remove_shard_grant_at_epoch(
              ShardId::new(req.shard_id),
              NodeId::new(req.owner),
              Epoch::new(req.epoch),
            )
            .await;
        } else {
          self
            .topo
            .upsert_shard_grant(
              ShardId::new(req.shard_id),
              NodeId::new(req.owner),
              Epoch::new(req.epoch),
            )
            .await;
        }
        let sync =
          self
            .topo
            .build_snapshot()
            .await
            .map(|(ver, sc, snap)| TopoSyncPayload::Snapshot {
              ver,
              shard_count: sc,
              snap,
            });
        write_topo_frame(
          &mut stream,
          first.method_id,
          encode_msg(&sync_payload_to_wire(sync))?,
        )
        .await
      }
      M_TOPO_REDIRECT_GRANT => {
        let Ok(req) = decode_msg::<WireRedirectGrantReq>(&first.payload) else {
          return send_rpc_err(
            &mut stream,
            SVC_TOPO,
            M_TOPO_REDIRECT_GRANT,
            ERR_TOPO_BAD_REQ,
            "bad redirect grant req",
          )
          .await;
        };
        if req.owner == 0 || req.epoch == 0 {
          return send_rpc_err(
            &mut stream,
            SVC_TOPO,
            M_TOPO_REDIRECT_GRANT,
            ERR_TOPO_BAD_REQ,
            "bad redirect grant req",
          )
          .await;
        }
        let target = (req.target_owner != 0).then_some(NodeId::new(req.target_owner));
        let sync = match self
          .topo
          .redirect_shard_grant(
            ShardId::new(req.shard_id),
            NodeId::new(req.owner),
            Epoch::new(req.epoch),
            target,
          )
          .await
        {
          Ok(_) => {
            self
              .topo
              .build_snapshot()
              .await
              .map(|(ver, sc, snap)| TopoSyncPayload::Snapshot {
                ver,
                shard_count: sc,
                snap,
              })
          }
          Err(e) => Err(e),
        };
        write_topo_frame(
          &mut stream,
          M_TOPO_REDIRECT_GRANT,
          encode_msg(&sync_payload_to_wire(sync))?,
        )
        .await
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

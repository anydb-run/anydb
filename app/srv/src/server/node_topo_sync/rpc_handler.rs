//! Composite peer RPC handler multiplexing `SVC_KV` and `SVC_TOPO` (`IF89` + `RV39_05`).

use core::time::Duration;

use anydb_kv_rpc::{KvLocalStore, KvRpcHandler};
use anydb_spi_cluster::NodeRoleMask;
use anydb_spi_type::{Epoch, NodeId, ShardId, TopoVer};
use hio::PlatDriver;
use hio_chan::{MAsyncTx, mpmc};
use hio_quic_plain::PlainStream;
use hio_rpc::{CallCtx, RpcErr, RpcFrame, RpcHandler, RpcResult, decode_msg, encode_msg, send_err};

use super::{sync_payload_to_wire, write_topo_frame};
use crate::{
  error::Result,
  server::node_topo::{
    ERR_TOPO_BAD_REQ, ERR_TOPO_UNAVAILABLE, LIFECYCLE_BEGIN_DRAIN, LIFECYCLE_MARK_DOWN,
    LIFECYCLE_REMOVE_GRANT, LIFECYCLE_SET_SHARD_COUNT, LIFECYCLE_UPSERT_GRANT, M_SHARD_ACQUIRE,
    M_SHARD_DRAIN, M_TOPO_ALLOC_INC, M_TOPO_ANNOUNCE, M_TOPO_HEARTBEAT, M_TOPO_LIFECYCLE,
    M_TOPO_SHARD_OP, M_TOPO_SNAPSHOT, M_TOPO_UPDATE_ENDPOINTS, M_TOPO_WAIT_UPDATE, MemberUpdate,
    NodeShardCtrlCmd, NodeTopoCoord, SVC_TOPO, ShardCtrlReq, ShardCtrlResp, ShardDrainReq,
    TopoSyncPayload, TopoWaitErr, WireAllocIncReq, WireAllocIncResp, WireAnnounceReq,
    WireHeartbeatReq, WireLifecycleReq, WireShardGrant, WireShardOpReq, WireSnapReq,
    WireUpdateEndpointsReq, decode_wire_net,
  },
};

/// Composite RPC handler serving `SVC_KV` and `SVC_TOPO` on `peer_listen + 0` (`IF89`).
#[derive(Clone)]
pub struct NodePeerRpcHandler<S> {
  kv: KvRpcHandler<S>,
  topo: NodeTopoCoord,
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
      shard_ctrl,
    }
  }
}

impl<S: KvLocalStore + Clone + 'static> RpcHandler<PlatDriver> for NodePeerRpcHandler<S> {
  async fn handle(
    &self,
    ctx: CallCtx,
    first: RpcFrame,
    mut stream: PlainStream<PlatDriver>,
  ) -> RpcResult<()> {
    if first.service_id != SVC_TOPO {
      return self.kv.handle(ctx, first, stream).await;
    }
    match first.method_id {
      M_TOPO_SNAPSHOT => {
        let req: WireSnapReq = decode_msg(&first.payload).unwrap_or((0, 0));
        let res = self.topo.build_snapshot().await.map(|(ver, sc, snap)| {
          if req.0 > 0 && ver <= req.0 {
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
          return send_err(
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
          .wait_for_sync(req.0, Duration::from_millis(req.1.clamp(10, 10_000)))
          .await
        {
          Ok(payload) => Ok(payload),
          Err(TopoWaitErr::TooManyWaiters) => {
            return send_err(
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
        let Ok((nid, inc, loc, ep_bytes, rb, rrb, active, raw_grant_li)) =
          decode_msg::<WireAnnounceReq>(&first.payload)
        else {
          return send_err(
            &mut stream,
            SVC_TOPO,
            M_TOPO_ANNOUNCE,
            ERR_TOPO_BAD_REQ,
            "bad announce req",
          )
          .await;
        };
        let Ok((locality, endpoint_li)) = decode_wire_net(loc, &ep_bytes) else {
          return send_err(
            &mut stream,
            SVC_TOPO,
            M_TOPO_ANNOUNCE,
            ERR_TOPO_BAD_REQ,
            "invalid announce locality/endpoints",
          )
          .await;
        };
        let grant_li = raw_grant_li
          .into_iter()
          .map(|(shard_id, owner, epoch)| WireShardGrant {
            shard_id,
            owner,
            epoch,
          })
          .collect();
        let update = MemberUpdate {
          id: NodeId::new(nid),
          incarnation: inc,
          locality,
          endpoint_li,
          roles: NodeRoleMask::from_raw(rb),
          ready_roles: NodeRoleMask::from_raw(rrb),
          active,
        };
        let res = self
          .topo
          .authoritative_announce(update, grant_li, 0)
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
        let Ok((..)) = decode_msg::<WireHeartbeatReq>(&first.payload) else {
          return send_err(
            &mut stream,
            SVC_TOPO,
            M_TOPO_HEARTBEAT,
            ERR_TOPO_BAD_REQ,
            "bad heartbeat req",
          )
          .await;
        };
        send_err(
          &mut stream,
          SVC_TOPO,
          M_TOPO_HEARTBEAT,
          ERR_TOPO_UNAVAILABLE,
          "heartbeat is only accepted on consensus witness ports",
        )
        .await
      }
      M_TOPO_ALLOC_INC => {
        let Ok((nid, loc, ep_bytes, r, rr, active, _)) =
          decode_msg::<WireAllocIncReq>(&first.payload)
        else {
          return send_err(
            &mut stream,
            SVC_TOPO,
            M_TOPO_ALLOC_INC,
            ERR_TOPO_BAD_REQ,
            "bad alloc_inc req",
          )
          .await;
        };
        let Ok((locality, endpoint_li)) = decode_wire_net(loc, &ep_bytes) else {
          return send_err(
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
          .allocate_incarnation(
            NodeId::new(nid),
            (locality, endpoint_li),
            NodeRoleMask::from_raw(r),
            NodeRoleMask::from_raw(rr),
            active,
          )
          .await
        {
          Ok(inc) => match self.topo.build_snapshot().await {
            Ok((ver, sc, snap)) => (true, inc, ver, sc, snap.encode(), String::new()),
            Err(e) => (false, 0, 0, 0, Vec::new(), e.to_string()),
          },
          Err(e) => (false, 0, 0, 0, Vec::new(), e.to_string()),
        };
        write_topo_frame(&mut stream, M_TOPO_ALLOC_INC, encode_msg(&resp)?).await
      }
      M_TOPO_UPDATE_ENDPOINTS => {
        let Ok((nid, inc, ep_bytes, expected_ver, _)) =
          decode_msg::<WireUpdateEndpointsReq>(&first.payload)
        else {
          return send_err(
            &mut stream,
            SVC_TOPO,
            M_TOPO_UPDATE_ENDPOINTS,
            ERR_TOPO_BAD_REQ,
            "bad update_endpoints req",
          )
          .await;
        };
        let Ok(ep_li) = anydb_cluster_topo::decode_endpoint_set(&ep_bytes) else {
          return send_err(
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
          .update_member_endpoints(NodeId::new(nid), inc, ep_li, TopoVer(expected_ver))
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
        let Ok((op_kind, arg0, arg1, arg2, _, sc)) =
          decode_msg::<WireLifecycleReq>(&first.payload)
        else {
          return send_err(
            &mut stream,
            SVC_TOPO,
            M_TOPO_LIFECYCLE,
            ERR_TOPO_BAD_REQ,
            "bad lifecycle req",
          )
          .await;
        };
        let res: Result<()> = match op_kind {
          LIFECYCLE_BEGIN_DRAIN => self.topo.begin_drain_member(NodeId::new(arg0), arg1).await,
          LIFECYCLE_MARK_DOWN => self.topo.mark_down_member(NodeId::new(arg0), arg1).await,
          LIFECYCLE_UPSERT_GRANT => {
            self
              .topo
              .upsert_shard_grant(ShardId::new(arg0), NodeId::new(arg1), Epoch::new(arg2))
              .await;
            Ok(())
          }
          LIFECYCLE_REMOVE_GRANT => {
            self
              .topo
              .remove_shard_grant(ShardId::new(arg0), NodeId::new(arg1))
              .await;
            Ok(())
          }
          LIFECYCLE_SET_SHARD_COUNT => {
            self.topo.set_shard_count(sc).await;
            Ok(())
          }
          _ => {
            return send_err(
              &mut stream,
              SVC_TOPO,
              M_TOPO_LIFECYCLE,
              ERR_TOPO_BAD_REQ,
              "unknown lifecycle op",
            )
            .await;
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
      M_TOPO_SHARD_OP => {
        let Ok((shard, owner, epoch, remove)) = decode_msg::<WireShardOpReq>(&first.payload) else {
          return send_err(
            &mut stream,
            SVC_TOPO,
            M_TOPO_SHARD_OP,
            ERR_TOPO_BAD_REQ,
            "bad shard op req",
          )
          .await;
        };
        if remove {
          self
            .topo
            .remove_shard_grant(ShardId::new(shard), NodeId::new(owner))
            .await;
        } else {
          self
            .topo
            .upsert_shard_grant(ShardId::new(shard), NodeId::new(owner), Epoch::new(epoch))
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
          M_TOPO_SHARD_OP,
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
        send_err(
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

async fn handle_shard_ctrl(
  ctrl: Option<&MAsyncTx<mpmc::Ring<NodeShardCtrlCmd>>>,
  method_id: u32,
  payload: &[u8],
  stream: &mut PlainStream<PlatDriver>,
) -> RpcResult<()> {
  let raw: Vec<u8> = match decode_msg(payload) {
    Ok(r) => r,
    Err(e) => {
      return send_err(
        stream,
        SVC_TOPO,
        method_id,
        ERR_TOPO_BAD_REQ,
        &e.to_string(),
      )
      .await;
    }
  };
  let Some(tx) = ctrl else {
    return send_err(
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
    let req: ShardDrainReq = match sonic_rs::from_slice(&raw) {
      Ok(r) => r,
      Err(e) => {
        return send_err(
          stream,
          SVC_TOPO,
          method_id,
          ERR_TOPO_BAD_REQ,
          &e.to_string(),
        )
        .await;
      }
    };
    NodeShardCtrlCmd::Drain {
      shard_id: req.shard_id,
      expected_owner: req.expected_owner,
      expected_epoch: req.expected_epoch,
      reply: reply_tx,
    }
  } else {
    let req: ShardCtrlReq = match sonic_rs::from_slice(&raw) {
      Ok(r) => r,
      Err(e) => {
        return send_err(
          stream,
          SVC_TOPO,
          method_id,
          ERR_TOPO_BAD_REQ,
          &e.to_string(),
        )
        .await;
      }
    };
    NodeShardCtrlCmd::Acquire {
      shard_id: req.shard_id,
      reply: reply_tx,
    }
  };
  if tx.send(cmd).await.is_err() {
    return send_err(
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
  let json = sonic_rs::to_vec(&resp).map_err(|e| RpcErr::Codec(e.to_string().into()))?;
  write_topo_frame(stream, method_id, encode_msg(&json)?).await
}

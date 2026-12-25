//! `SVC_TOPO` RPC request handler on consensus witness nodes (`peer_listen + 2`).

use core::{cell::RefCell, future::Future, pin::Pin, time::Duration};
use std::rc::Rc;

use anydb_cluster_consensus::WitnessExtHandler;
use anydb_net::Shutdown;
use hio::{Either, PlatDriver, select, time::sleep};
use hio_chan::mpmc;
use hio_quic_plain::PlainStream;
use hio_rpc::{CallCtx, RpcFrame, RpcResult, decode_msg, encode_msg, send_err};

use super::{
  ERR_TOPO_BAD_REQ, ERR_TOPO_UNAVAILABLE, LIFECYCLE_BEGIN_DRAIN, LIFECYCLE_MARK_DOWN,
  LIFECYCLE_REMOVE_GRANT, LIFECYCLE_SET_SHARD_COUNT, LIFECYCLE_UPSERT_GRANT, M_TOPO_ALLOC_INC,
  M_TOPO_ANNOUNCE, M_TOPO_HEARTBEAT, M_TOPO_LIFECYCLE, M_TOPO_SHARD_OP, M_TOPO_SNAPSHOT,
  M_TOPO_UPDATE_ENDPOINTS, M_TOPO_WAIT_UPDATE, SVC_TOPO, TopoSyncPayload, WireAllocIncReq,
  WireAllocIncResp, WireAnnounceReq, WireHeartbeatReq, WireLifecycleReq, WireShardOpReq,
  WireSnapReq, WireUpdateEndpointsReq, decode_wire_net,
  state::TopoMutOut,
  witness::{DropGuard, WireTopoCmd, WitnessTopoHost, propose_topo_cmd},
};
use crate::{
  error::Error,
  server::{
    node::now_ms,
    node_topo_sync::{sync_payload_to_wire, write_topo_frame},
  },
};

type RpcFuture<'a> = Pin<Box<dyn Future<Output = RpcResult<()>> + 'a>>;

pub(super) struct WitnessTopoRpcHandler {
  pub(super) host: Rc<RefCell<WitnessTopoHost>>,
  pub(super) stop: Shutdown,
}

impl WitnessExtHandler<PlatDriver> for WitnessTopoRpcHandler {
  fn handles(&self, service_id: u32) -> bool {
    service_id == SVC_TOPO
  }

  fn handle<'a>(
    &'a self,
    ctx: CallCtx,
    first: RpcFrame,
    mut stream: PlainStream<PlatDriver>,
  ) -> RpcFuture<'a> {
    Box::pin(async move {
      match first.method_id {
        M_TOPO_SNAPSHOT => {
          let Ok(req) = decode_msg::<WireSnapReq>(&first.payload) else {
            return send_err(
              &mut stream,
              SVC_TOPO,
              M_TOPO_SNAPSHOT,
              ERR_TOPO_BAD_REQ,
              "bad snap req",
            )
            .await;
          };
          let payload = self.host.borrow().state.sync_since(req.0);
          write_topo_frame(
            &mut stream,
            M_TOPO_SNAPSHOT,
            encode_msg(&sync_payload_to_wire(Ok(payload)))?,
          )
          .await
        }
        M_TOPO_WAIT_UPDATE => {
          let Ok((min_ver, wait_ms)) = decode_msg::<WireSnapReq>(&first.payload) else {
            return send_err(
              &mut stream,
              SVC_TOPO,
              M_TOPO_WAIT_UPDATE,
              ERR_TOPO_BAD_REQ,
              "bad wait req",
            )
            .await;
          };
          if self.host.borrow().fenced {
            return write_topo_frame(
              &mut stream,
              M_TOPO_WAIT_UPDATE,
              encode_msg(&sync_payload_to_wire(Err(Error::Server(String::from(
                "witness fenced",
              )))))?,
            )
            .await;
          }
          let wait_dur = Duration::from_millis(wait_ms.clamp(10, 10_000));
          let (reply_tx, reply_rx) = mpmc::one_async();
          let reg = self
            .host
            .borrow_mut()
            .state
            .register_waiter(min_ver, reply_tx);
          let wid = match reg {
            Ok(Some(wid)) => wid,
            Ok(None) => {
              let res = reply_rx
                .try_recv()
                .ok()
                .unwrap_or_else(|| Ok(self.host.borrow().state.sync_since(min_ver)));
              return write_topo_frame(
                &mut stream,
                M_TOPO_WAIT_UPDATE,
                encode_msg(&sync_payload_to_wire(res))?,
              )
              .await;
            }
            Err(_) => {
              return send_err(
                &mut stream,
                SVC_TOPO,
                M_TOPO_WAIT_UPDATE,
                ERR_TOPO_UNAVAILABLE,
                "too many topology waiters",
              )
              .await;
            }
          };
          let h_drop = Rc::clone(&self.host);
          let mut guard = DropGuard {
            on_drop: Some(move || h_drop.borrow_mut().state.cancel_waiter(wid)),
          };
          let res = match select(
            select(self.stop.wait(), ctx.cancelled()),
            select(reply_rx.recv(), sleep(wait_dur)),
          )
          .await
          {
            Either::Left(Either::Right(())) => return Ok(()),
            Either::Left(Either::Left(())) => {
              Err(Error::Server(String::from("witness topology stopped")))
            }
            Either::Right(Either::Left(Ok(r))) => {
              guard.on_drop = None;
              r
            }
            Either::Right(Either::Left(Err(_))) => {
              guard.on_drop = None;
              Err(Error::Server(String::from("waiter dropped")))
            }
            Either::Right(Either::Right(())) => {
              guard.on_drop = None;
              let mut h = self.host.borrow_mut();
              h.state.cancel_waiter(wid);
              Ok(h.state.sync_since(min_ver))
            }
          };
          write_topo_frame(
            &mut stream,
            M_TOPO_WAIT_UPDATE,
            encode_msg(&sync_payload_to_wire(res))?,
          )
          .await
        }
        M_TOPO_ANNOUNCE => {
          let Ok((id, incarnation, loc, ep_bytes, roles, ready_roles, active, grant_li)) =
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
          if decode_wire_net(loc, &ep_bytes).is_err() {
            return send_err(
              &mut stream,
              SVC_TOPO,
              M_TOPO_ANNOUNCE,
              ERR_TOPO_BAD_REQ,
              "invalid announce net",
            )
            .await;
          }
          let cmd = WireTopoCmd::Announce {
            id,
            incarnation,
            loc,
            ep_bytes,
            roles,
            ready_roles,
            active,
            now_ms: now_ms(),
            grant_li,
          };
          let sync = match propose_topo_cmd(&self.host, cmd, &self.stop).await {
            Ok(TopoMutOut::Snap(sc, snap)) => {
              if active {
                self.host.borrow_mut().record_heartbeat(id, incarnation);
              }
              Ok(TopoSyncPayload::Snapshot {
                ver: snap.ver.0,
                shard_count: sc,
                snap,
              })
            }
            Ok(_) => Err(Error::Server(String::from(
              "unexpected announce commit out",
            ))),
            Err(e) => Err(e),
          };
          write_topo_frame(
            &mut stream,
            M_TOPO_ANNOUNCE,
            encode_msg(&sync_payload_to_wire(sync))?,
          )
          .await
        }
        M_TOPO_HEARTBEAT => {
          let Ok((nid, inc)) = decode_msg::<WireHeartbeatReq>(&first.payload) else {
            return send_err(
              &mut stream,
              SVC_TOPO,
              M_TOPO_HEARTBEAT,
              ERR_TOPO_BAD_REQ,
              "bad heartbeat req",
            )
            .await;
          };
          let resp = self.host.borrow_mut().record_heartbeat(nid, inc);
          write_topo_frame(&mut stream, M_TOPO_HEARTBEAT, encode_msg(&resp)?).await
        }
        M_TOPO_ALLOC_INC => {
          let Ok((id, loc, ep_bytes, roles, ready_roles, active, req_ms)) =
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
          if decode_wire_net(loc, &ep_bytes).is_err() {
            return send_err(
              &mut stream,
              SVC_TOPO,
              M_TOPO_ALLOC_INC,
              ERR_TOPO_BAD_REQ,
              "invalid alloc_inc net",
            )
            .await;
          }
          let cmd = WireTopoCmd::AllocInc {
            id,
            loc,
            ep_bytes,
            roles,
            ready_roles,
            active,
            now_ms: req_ms.max(1),
          };
          let resp: WireAllocIncResp = match propose_topo_cmd(&self.host, cmd, &self.stop).await {
            Ok(TopoMutOut::Inc(inc, ver, sc, snap)) => {
              (true, inc, ver, sc, snap.encode(), String::new())
            }
            Ok(_) => (
              false,
              0,
              0,
              0,
              Vec::new(),
              String::from("unexpected alloc_inc commit out"),
            ),
            Err(e) => (false, 0, 0, 0, Vec::new(), e.to_string()),
          };
          write_topo_frame(&mut stream, M_TOPO_ALLOC_INC, encode_msg(&resp)?).await
        }
        M_TOPO_UPDATE_ENDPOINTS => {
          let Ok((id, incarnation, ep_bytes, expected_ver, req_ms)) =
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
          let cmd = WireTopoCmd::UpdateEndpoints {
            id,
            incarnation,
            ep_bytes,
            expected_ver,
            now_ms: req_ms.max(1),
          };
          let sync = match propose_topo_cmd(&self.host, cmd, &self.stop).await {
            Ok(_) => {
              let (ver, sc, snap) = self.host.borrow().state.snapshot();
              Ok(TopoSyncPayload::Snapshot {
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
        M_TOPO_LIFECYCLE | M_TOPO_SHARD_OP => {
          let cmd = if first.method_id == M_TOPO_SHARD_OP {
            let Ok((shard, owner, epoch, remove)) = decode_msg::<WireShardOpReq>(&first.payload)
            else {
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
              WireTopoCmd::RemoveGrant { shard, owner }
            } else {
              WireTopoCmd::UpsertGrant {
                shard,
                owner,
                epoch,
              }
            }
          } else {
            let Ok((op_kind, arg0, arg1, arg2, req_ms, shard_count)) =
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
            match op_kind {
              LIFECYCLE_BEGIN_DRAIN => WireTopoCmd::BeginDrain {
                id: arg0,
                incarnation: arg1,
                now_ms: req_ms.max(1),
              },
              LIFECYCLE_MARK_DOWN => WireTopoCmd::MarkDown {
                id: arg0,
                incarnation: arg1,
                now_ms: req_ms.max(1),
              },
              LIFECYCLE_UPSERT_GRANT => WireTopoCmd::UpsertGrant {
                shard: arg0,
                owner: arg1,
                epoch: arg2,
              },
              LIFECYCLE_REMOVE_GRANT => WireTopoCmd::RemoveGrant {
                shard: arg0,
                owner: arg1,
              },
              LIFECYCLE_SET_SHARD_COUNT => WireTopoCmd::SetShardCount { shard_count },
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
            }
          };
          let sync = match propose_topo_cmd(&self.host, cmd, &self.stop).await {
            Ok(_) => {
              let (ver, sc, snap) = self.host.borrow().state.snapshot();
              Ok(TopoSyncPayload::Snapshot {
                ver,
                shard_count: sc,
                snap,
              })
            }
            Err(e) => Err(e),
          };
          write_topo_frame(
            &mut stream,
            first.method_id,
            encode_msg(&sync_payload_to_wire(sync))?,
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
    })
  }
}

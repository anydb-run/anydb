//! `SVC_TOPO` RPC request handler on consensus witness nodes (`peer_listen + 2`).

use core::{cell::RefCell, future::Future, pin::Pin, time::Duration};
use std::{rc::Rc, time::Instant};

use anydb_cluster_consensus::WitnessStreamExtHandler;
use anydb_cluster_topo::from_wire_endpoint_li;
use anydb_net::Shutdown;
use hio_chan::mpmc;
use hio_exec::{Either, select, sleep};
use hio_rpc::{CallCtx, RpcFrame, RpcResult, RpcStream, decode_msg, encode_msg, send_rpc_err};

use super::{
  ERR_TOPO_BAD_REQ, ERR_TOPO_UNAVAILABLE, M_TOPO_ALLOC_INC, M_TOPO_ANNOUNCE,
  M_TOPO_DRAIN_BATCH_BEGIN, M_TOPO_DRAIN_BATCH_REPORT, M_TOPO_HEARTBEAT, M_TOPO_INIT_FORMAT,
  M_TOPO_LIFECYCLE, M_TOPO_REDIRECT_GRANT, M_TOPO_REMOVE_GRANT_AT_EPOCH, M_TOPO_SHARD_OP,
  M_TOPO_SNAPSHOT, M_TOPO_UPDATE_ENDPOINTS, M_TOPO_WAIT_UPDATE, SVC_TOPO, TopoSyncPayload,
  WireAllocIncReq, WireAllocIncResp, WireAnnounceReq, WireHeartbeatReq, WireInitFormatReq,
  WireLifecycleReq, WireRedirectGrantReq, WireShardOpReq, WireSnapReq, WireUpdateEndpointsReq,
  drain_batch::{
    QueryDrainDecision, WireDrainBatchBeginReq, WireDrainBatchPhase, WireDrainBatchReportReq,
    WireDrainBatchResp, WireDrainCmd,
  },
  format::serve_init_format,
  state::TopoMutOut,
  wire_net_to_domain,
  witness::{DropGuard, WireTopoCmd, WitnessTopoHost, propose_topo_cmd_with_cancel},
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

impl<St: RpcStream + 'static> WitnessStreamExtHandler<St> for WitnessTopoRpcHandler {
  fn handles(&self, service_id: u32) -> bool {
    service_id == SVC_TOPO
  }

  fn handle<'a>(&'a self, ctx: CallCtx, first: RpcFrame, mut stream: St) -> RpcFuture<'a> {
    Box::pin(async move {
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
          let payload = self.host.borrow().state.sync_since(req.min_ver);
          write_topo_frame(
            &mut stream,
            M_TOPO_SNAPSHOT,
            encode_msg(&sync_payload_to_wire(Ok(payload)))?,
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
          let wait_dur = Duration::from_millis(req.wait_ms.clamp(10, 10_000));
          let (reply_tx, reply_rx) = mpmc::one_async();
          let reg = self
            .host
            .borrow_mut()
            .state
            .register_waiter(req.min_ver, reply_tx);
          let wid = match reg {
            Ok(Some(wid)) => wid,
            Ok(None) => {
              let res = reply_rx
                .try_recv()
                .ok()
                .unwrap_or_else(|| Ok(self.host.borrow().state.sync_since(req.min_ver)));
              return write_topo_frame(
                &mut stream,
                M_TOPO_WAIT_UPDATE,
                encode_msg(&sync_payload_to_wire(res))?,
              )
              .await;
            }
            Err(_) => {
              return send_rpc_err(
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
            Either::Left(Either::Left(())) => Err(Error::Stopped),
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
              Ok(h.state.sync_since(req.min_ver))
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
          if wire_net_to_domain(req.locality, req.endpoint_li.clone()).is_err() {
            return send_rpc_err(
              &mut stream,
              SVC_TOPO,
              M_TOPO_ANNOUNCE,
              ERR_TOPO_BAD_REQ,
              "invalid announce net",
            )
            .await;
          }
          let (id, incarnation, active) = (req.id, req.incarnation, req.active);
          let cmd = WireTopoCmd::Announce {
            id,
            incarnation,
            locality: req.locality,
            endpoint_li: req.endpoint_li,
            roles: req.roles,
            ready_roles: req.ready_roles,
            active,
            now_ms: now_ms(),
            grant_li: req.grant_li,
          };
          if ctx.is_canceled() {
            return Ok(());
          }
          let sync = match propose_topo_cmd_with_cancel(
            &self.host,
            cmd,
            &self.stop,
            ctx.cancelled(),
          )
          .await
          {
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
            Err(Error::Stopped) if ctx.is_canceled() => return Ok(()),
            Err(e) => Err(e),
          };
          write_topo_frame(
            &mut stream,
            M_TOPO_ANNOUNCE,
            encode_msg(&sync_payload_to_wire(sync))?,
          )
          .await
        }
        M_TOPO_INIT_FORMAT => {
          let Ok(req) = decode_msg::<WireInitFormatReq>(&first.payload) else {
            return send_rpc_err(
              &mut stream,
              SVC_TOPO,
              M_TOPO_INIT_FORMAT,
              ERR_TOPO_BAD_REQ,
              "bad init_format req",
            )
            .await;
          };
          let resp = serve_init_format(&self.host, &self.stop, req).await;
          write_topo_frame(&mut stream, M_TOPO_INIT_FORMAT, encode_msg(&resp)?).await
        }
        M_TOPO_HEARTBEAT => {
          let Ok(req) = decode_msg::<WireHeartbeatReq>(&first.payload) else {
            return send_rpc_err(
              &mut stream,
              SVC_TOPO,
              M_TOPO_HEARTBEAT,
              ERR_TOPO_BAD_REQ,
              "bad heartbeat req",
            )
            .await;
          };
          let resp = self
            .host
            .borrow_mut()
            .record_heartbeat(req.node_id, req.incarnation);
          write_topo_frame(&mut stream, M_TOPO_HEARTBEAT, encode_msg(&resp)?).await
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
          if wire_net_to_domain(req.locality, req.endpoint_li.clone()).is_err() {
            return send_rpc_err(
              &mut stream,
              SVC_TOPO,
              M_TOPO_ALLOC_INC,
              ERR_TOPO_BAD_REQ,
              "invalid alloc_inc net",
            )
            .await;
          }
          let cmd = WireTopoCmd::AllocInc {
            id: req.id,
            locality: req.locality,
            endpoint_li: req.endpoint_li,
            roles: req.roles,
            ready_roles: req.ready_roles,
            active: req.active,
            now_ms: req.now_ms.max(1),
          };
          if ctx.is_canceled() {
            return Ok(());
          }
          let resp: WireAllocIncResp = match propose_topo_cmd_with_cancel(
            &self.host,
            cmd,
            &self.stop,
            ctx.cancelled(),
          )
          .await
          {
            Ok(TopoMutOut::Inc(inc, ver, sc, snap)) => WireAllocIncResp {
              ok: true,
              incarnation: inc,
              ver,
              shard_count: sc,
              snap: Some(snap.to_wire()),
              err: String::new(),
            },
            Ok(_) => WireAllocIncResp {
              ok: false,
              incarnation: 0,
              ver: 0,
              shard_count: 0,
              snap: None,
              err: String::from("unexpected alloc_inc commit out"),
            },
            Err(Error::Stopped) if ctx.is_canceled() => return Ok(()),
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
          if from_wire_endpoint_li(req.endpoint_li.clone()).is_err() {
            return send_rpc_err(
              &mut stream,
              SVC_TOPO,
              M_TOPO_UPDATE_ENDPOINTS,
              ERR_TOPO_BAD_REQ,
              "invalid update_endpoints net",
            )
            .await;
          }
          let cmd = WireTopoCmd::UpdateEndpoints {
            id: req.id,
            incarnation: req.incarnation,
            endpoint_li: req.endpoint_li,
            expected_ver: req.expected_ver,
            now_ms: req.now_ms.max(1),
          };
          propose_snapshot_cmd(
            &self.host,
            &self.stop,
            &ctx,
            M_TOPO_UPDATE_ENDPOINTS,
            cmd,
            &mut stream,
          )
          .await
        }
        M_TOPO_LIFECYCLE | M_TOPO_SHARD_OP | M_TOPO_REMOVE_GRANT_AT_EPOCH => {
          let cmd = if first.method_id != M_TOPO_LIFECYCLE {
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
              WireTopoCmd::RemoveGrantAtEpoch {
                shard: req.shard_id,
                owner: req.owner,
                epoch: req.epoch,
              }
            } else {
              WireTopoCmd::UpsertGrant {
                shard: req.shard_id,
                owner: req.owner,
                epoch: req.epoch,
              }
            }
          } else {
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
            match req {
              WireLifecycleReq::BeginDrain {
                node_id,
                incarnation,
                now_ms,
              } => WireTopoCmd::BeginDrain {
                id: node_id,
                incarnation,
                now_ms: now_ms.max(1),
              },
              WireLifecycleReq::MarkDown {
                node_id,
                incarnation,
                now_ms,
              } => WireTopoCmd::MarkDown {
                id: node_id,
                incarnation,
                now_ms: now_ms.max(1),
              },
              WireLifecycleReq::UpsertGrant {
                shard_id,
                owner,
                epoch,
              } => WireTopoCmd::UpsertGrant {
                shard: shard_id,
                owner,
                epoch,
              },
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
                WireTopoCmd::SetShardCount { shard_count }
              }
            }
          };
          propose_snapshot_cmd(
            &self.host,
            &self.stop,
            &ctx,
            first.method_id,
            cmd,
            &mut stream,
          )
          .await
        }
        M_TOPO_DRAIN_BATCH_BEGIN => {
          serve_drain_batch_begin(&self.host, &self.stop, &ctx, &first, &mut stream).await
        }
        M_TOPO_DRAIN_BATCH_REPORT => {
          serve_drain_batch_report(&self.host, &self.stop, &ctx, &first, &mut stream).await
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
          let cmd = WireTopoCmd::RedirectGrant {
            shard: req.shard_id,
            owner: req.owner,
            epoch: req.epoch,
            target_owner: req.target_owner,
          };
          propose_snapshot_cmd(
            &self.host,
            &self.stop,
            &ctx,
            M_TOPO_REDIRECT_GRANT,
            cmd,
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
    })
  }
}

async fn propose_snapshot_cmd<St: RpcStream>(
  host: &Rc<RefCell<WitnessTopoHost>>,
  stop: &Shutdown,
  ctx: &CallCtx,
  method_id: u32,
  cmd: WireTopoCmd,
  stream: &mut St,
) -> RpcResult<()> {
  if ctx.is_canceled() {
    return Ok(());
  }
  let sync = match propose_topo_cmd_with_cancel(host, cmd, stop, ctx.cancelled()).await {
    Ok(_) => {
      let (ver, sc, snap) = host.borrow().state.snapshot();
      Ok(TopoSyncPayload::Snapshot {
        ver,
        shard_count: sc,
        snap,
      })
    }
    Err(Error::Stopped) if ctx.is_canceled() => return Ok(()),
    Err(e) => Err(e),
  };
  write_topo_frame(stream, method_id, encode_msg(&sync_payload_to_wire(sync))?).await
}

fn drain_err_resp(reason: impl Into<String>) -> WireDrainBatchResp {
  WireDrainBatchResp {
    ok: false,
    found: false,
    batch_id: 0,
    phase: WireDrainBatchPhase::None,
    acked_cnt: 0,
    total_cnt: 0,
    deadline_ms: 0,
    reason: reason.into(),
    member_li: Vec::new(),
  }
}

async fn propose_drain_cmd(
  host: &Rc<RefCell<WitnessTopoHost>>,
  stop: &Shutdown,
  ctx: &CallCtx,
  cmd: WireDrainCmd,
) -> Option<WireDrainBatchResp> {
  if ctx.is_canceled() {
    return None;
  }
  match propose_topo_cmd_with_cancel(host, WireTopoCmd::DrainBatch(cmd), stop, ctx.cancelled())
    .await
  {
    Ok(TopoMutOut::DrainBatch(resp)) => Some(resp),
    Ok(_) => Some(drain_err_resp("unexpected drain_batch commit out")),
    Err(Error::Stopped) if ctx.is_canceled() => None,
    Err(err) => Some(drain_err_resp(err.to_string())),
  }
}

async fn serve_drain_batch_begin<St: RpcStream>(
  host: &Rc<RefCell<WitnessTopoHost>>,
  stop: &Shutdown,
  ctx: &CallCtx,
  first: &RpcFrame,
  stream: &mut St,
) -> RpcResult<()> {
  let Ok(mut req) = decode_msg::<WireDrainBatchBeginReq>(&first.payload) else {
    return send_rpc_err(
      stream,
      SVC_TOPO,
      M_TOPO_DRAIN_BATCH_BEGIN,
      ERR_TOPO_BAD_REQ,
      "bad drain_batch begin req",
    )
    .await;
  };
  if host.borrow().fenced {
    return write_topo_frame(
      stream,
      M_TOPO_DRAIN_BATCH_BEGIN,
      encode_msg(&drain_err_resp("witness fenced"))?,
    )
    .await;
  }
  if req.now_ms == 0 {
    req.now_ms = now_ms().max(1);
  }
  let Some(resp) = propose_drain_cmd(host, stop, ctx, WireDrainCmd::Begin(req)).await else {
    return Ok(());
  };
  write_topo_frame(stream, M_TOPO_DRAIN_BATCH_BEGIN, encode_msg(&resp)?).await
}

async fn serve_drain_batch_report<St: RpcStream>(
  host: &Rc<RefCell<WitnessTopoHost>>,
  stop: &Shutdown,
  ctx: &CallCtx,
  first: &RpcFrame,
  stream: &mut St,
) -> RpcResult<()> {
  let Ok(mut req) = decode_msg::<WireDrainBatchReportReq>(&first.payload) else {
    return send_rpc_err(
      stream,
      SVC_TOPO,
      M_TOPO_DRAIN_BATCH_REPORT,
      ERR_TOPO_BAD_REQ,
      "bad drain_batch report req",
    )
    .await;
  };
  if host.borrow().fenced {
    return write_topo_frame(
      stream,
      M_TOPO_DRAIN_BATCH_REPORT,
      encode_msg(&drain_err_resp("witness fenced"))?,
    )
    .await;
  }
  if req.now_ms == 0 {
    req.now_ms = now_ms().max(1);
  }
  let decision = host.borrow().drain_batch.query_for_report(&req, req.now_ms);
  let mut resp = match decision {
    QueryDrainDecision::BadReq(msg) => {
      return send_rpc_err(
        stream,
        SVC_TOPO,
        M_TOPO_DRAIN_BATCH_REPORT,
        ERR_TOPO_BAD_REQ,
        &msg,
      )
      .await;
    }
    QueryDrainDecision::ReplyImmediate(resp) => resp,
    QueryDrainDecision::NeedExpire(batch_id) => {
      let Some(resp) = propose_drain_cmd(
        host,
        stop,
        ctx,
        WireDrainCmd::Expire {
          batch_id,
          now_ms: req.now_ms,
        },
      )
      .await
      else {
        return Ok(());
      };
      resp
    }
    QueryDrainDecision::NeedPropose => {
      let Some(resp) = propose_drain_cmd(host, stop, ctx, WireDrainCmd::Report(req.clone())).await
      else {
        return Ok(());
      };
      resp
    }
  };
  if resp.ok && resp.found && resp.phase == WireDrainBatchPhase::Pending && req.wait_ms > 0 {
    let base_now_ms = req.now_ms;
    let wait_dur = Duration::from_millis(req.wait_ms.clamp(10, 10_000));
    let start = Instant::now();
    loop {
      let rem = wait_dur.saturating_sub(start.elapsed());
      if rem.is_zero() {
        break;
      }
      let elapsed_ms = u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX);
      let cur_ms = base_now_ms.saturating_add(elapsed_ms);
      if cur_ms >= resp.deadline_ms {
        let Some(expired_resp) = propose_drain_cmd(
          host,
          stop,
          ctx,
          WireDrainCmd::Expire {
            batch_id: resp.batch_id,
            now_ms: cur_ms,
          },
        )
        .await
        else {
          return Ok(());
        };
        resp = expired_resp;
        break;
      }
      let until_dl =
        Duration::from_millis(resp.deadline_ms.saturating_sub(cur_ms).clamp(10, 10_000));
      let slice = rem.min(until_dl);
      let wake = Rc::clone(&host.borrow().drain_wake);
      let notified = wake.notified();
      match select(
        select(stop.wait(), ctx.cancelled()),
        select(notified, sleep(slice)),
      )
      .await
      {
        Either::Left(Either::Right(())) => return Ok(()),
        Either::Left(Either::Left(())) => {
          resp = drain_err_resp("witness topology stopped");
          break;
        }
        Either::Right(_) => {
          match host
            .borrow()
            .drain_batch
            .current_resp(resp.batch_id, req.node_id, req.incarnation)
          {
            Ok(cur) => {
              resp = cur;
              if !resp.found || resp.phase != WireDrainBatchPhase::Pending {
                break;
              }
            }
            Err(err) => {
              resp = drain_err_resp(err.to_string());
              break;
            }
          }
        }
      }
    }
  }
  write_topo_frame(stream, M_TOPO_DRAIN_BATCH_REPORT, encode_msg(&resp)?).await
}

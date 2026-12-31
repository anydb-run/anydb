//! Mock `SVC_TOPO` + `SVC_LEASE` server fixture for `G11` control-plane tests.

use core::{cell::RefCell, time::Duration};
use std::{error::Error, net::SocketAddr, rc::Rc};

use anydb_cluster_topo::{from_wire_endpoint_li, from_wire_locality};
use anydb_kv_shard::lease_rpc::{
  LeaseBeginHandoffReq, LeasePublishReq, LeaseRenewReq, LeaseRevokeReq, LeaseRpcResp, LeaseViewReq,
  M_LEASE_BEGIN_HANDOFF, M_LEASE_PUBLISH, M_LEASE_RENEW, M_LEASE_REVOKE, M_LEASE_VIEW, SVC_LEASE,
  WireLeaseErr, WireLeaseView,
};
use anydb_net::Shutdown;
use anydb_spi_cluster::{MemberState, NodeRoleMask};
use anydb_spi_type::{Epoch, NodeId, ShardId};
use anydb_srv::server::{
  ListenerHandle,
  node_topo::{
    M_TOPO_ALLOC_INC, M_TOPO_ANNOUNCE, M_TOPO_HEARTBEAT, M_TOPO_INIT_FORMAT, M_TOPO_REDIRECT_GRANT,
    M_TOPO_REMOVE_GRANT_AT_EPOCH, M_TOPO_SHARD_OP, M_TOPO_SNAPSHOT, M_TOPO_WAIT_UPDATE,
    MemberUpdate, NodeTopoCoord, SVC_TOPO, WireAllocIncReq, WireAllocIncResp, WireAnnounceReq,
    WireHeartbeatReject, WireHeartbeatReq, WireHeartbeatResp, WireInitFormatReq,
    WireInitFormatResp, WireRedirectGrantReq, WireShardGrant, WireShardOpReq, WireSnapReq,
    WireSyncResp,
  },
};
use hio::{PlatDriver, spawn_local, time::sleep};
use hio_quic_plain::PlainStream;
use hio_rpc::{
  CallCtx, MsgKind, RpcFrame, RpcHandler, RpcResult, RpcServer, decode_msg, encode_msg, send_err,
  write_frame,
};
use ihash::HashMap;

use super::server_ep;

#[derive(Default)]
pub(crate) struct WitnessServerStats {
  pub(crate) topo_hits: u64,
  pub(crate) poll_hits: u64,
  pub(crate) hb_hits: u64,
  pub(crate) shard_op_hits: u64,
  pub(crate) alloc_delay_ms: u64,
  pub(crate) redirect_reqs: Vec<WireRedirectGrantReq>,
  pub(crate) reject_all_topo: bool,
  pub(crate) drop_redirect: bool,
}

#[derive(Default)]
pub(crate) struct LeaseState {
  epoch_hwm: HashMap<u64, u64>,
  leases: HashMap<u64, WireLeaseView>,
}

#[derive(Clone)]
struct MockWitnessHandler {
  coord: NodeTopoCoord,
  shard_count: u32,
  leases: Rc<RefCell<LeaseState>>,
  stats: Rc<RefCell<WitnessServerStats>>,
}

impl MockWitnessHandler {
  fn new(coord: NodeTopoCoord, shard_count: u32, leases: Rc<RefCell<LeaseState>>) -> Self {
    Self {
      coord,
      shard_count,
      leases,
      stats: Rc::new(RefCell::new(WitnessServerStats::default())),
    }
  }

  fn handle_lease(&self, method_id: u32, payload: &[u8]) -> LeaseRpcResp {
    let mut st = self.leases.borrow_mut();
    match method_id {
      M_LEASE_BEGIN_HANDOFF => {
        let Ok(req) = decode_msg::<LeaseBeginHandoffReq>(payload) else {
          return LeaseRpcResp::Err(WireLeaseErr::InvalidInput(String::from("bad handoff")));
        };
        let next = st.epoch_hwm.get(&req.shard).copied().unwrap_or(0) + 1;
        st.epoch_hwm.insert(req.shard, next);
        LeaseRpcResp::Grant {
          owner: req.owner,
          epoch: next,
          seq: 0,
          ttl_ms: 0,
        }
      }
      M_LEASE_PUBLISH => {
        let Ok(req) = decode_msg::<LeasePublishReq>(payload) else {
          return LeaseRpcResp::Err(WireLeaseErr::InvalidInput(String::from("bad publish")));
        };
        let view = WireLeaseView {
          fenced_epoch: req.epoch,
          owner: Some(req.owner),
          epoch: req.epoch,
          seq: 1,
          ttl_ms: req.ttl_ms,
        };
        st.leases.insert(req.shard, view);
        LeaseRpcResp::Grant {
          owner: req.owner,
          epoch: req.epoch,
          seq: 1,
          ttl_ms: req.ttl_ms,
        }
      }
      M_LEASE_RENEW => {
        let Ok(req) = decode_msg::<LeaseRenewReq>(payload) else {
          return LeaseRpcResp::Err(WireLeaseErr::InvalidInput(String::from("bad renew")));
        };
        let Some(view) = st.leases.get_mut(&req.shard) else {
          return LeaseRpcResp::Err(WireLeaseErr::LeaseExpired);
        };
        view.seq += 1;
        view.ttl_ms = req.ttl_ms;
        LeaseRpcResp::Grant {
          owner: req.owner,
          epoch: req.epoch,
          seq: view.seq,
          ttl_ms: req.ttl_ms,
        }
      }
      M_LEASE_REVOKE => {
        let Ok(req) = decode_msg::<LeaseRevokeReq>(payload) else {
          return LeaseRpcResp::Err(WireLeaseErr::InvalidInput(String::from("bad revoke")));
        };
        if let Some(view) = st.leases.get_mut(&req.shard) {
          view.owner = None;
          view.seq = req.seq + 1;
        }
        LeaseRpcResp::Unit
      }
      M_LEASE_VIEW => {
        let Ok(req) = decode_msg::<LeaseViewReq>(payload) else {
          return LeaseRpcResp::Err(WireLeaseErr::InvalidInput(String::from("bad view")));
        };
        LeaseRpcResp::View(st.leases.get(&req.shard).copied())
      }
      _ => LeaseRpcResp::Err(WireLeaseErr::InvalidInput(String::from("unknown lease op"))),
    }
  }
}

impl RpcHandler<PlatDriver> for MockWitnessHandler {
  async fn handle(
    &self,
    _ctx: CallCtx,
    first: RpcFrame,
    mut stream: PlainStream<PlatDriver>,
  ) -> RpcResult<()> {
    if first.service_id == SVC_LEASE {
      let resp = self.handle_lease(first.method_id, &first.payload);
      return write_frame(
        &mut stream,
        &RpcFrame::new(
          MsgKind::RespOk,
          SVC_LEASE,
          first.method_id,
          encode_msg(&resp)?,
        ),
        true,
      )
      .await;
    }
    if first.service_id != SVC_TOPO {
      return send_err(
        &mut stream,
        first.service_id,
        first.method_id,
        404,
        "unknown service",
      )
      .await;
    }
    let reject = {
      let mut st = self.stats.borrow_mut();
      st.topo_hits += 1;
      st.reject_all_topo
    };
    if reject {
      return send_err(
        &mut stream,
        SVC_TOPO,
        first.method_id,
        503,
        "non-control endpoint rejects control plane",
      )
      .await;
    }
    match first.method_id {
      M_TOPO_INIT_FORMAT => {
        let Ok(req) = decode_msg::<WireInitFormatReq>(&first.payload) else {
          return send_err(&mut stream, SVC_TOPO, M_TOPO_INIT_FORMAT, 400, "bad req").await;
        };
        let sc = if req.requested_shard_count == 0 {
          self.shard_count
        } else {
          req.requested_shard_count
        };
        let _ = self.coord.set_shard_format(sc, req.route_alg_ver).await;
        let resp = WireInitFormatResp {
          ok: true,
          conflict: false,
          shard_count: sc,
          route_alg_ver: req.route_alg_ver,
          err: String::new(),
        };
        write_frame(
          &mut stream,
          &RpcFrame::new(
            MsgKind::RespOk,
            SVC_TOPO,
            M_TOPO_INIT_FORMAT,
            encode_msg(&resp)?,
          ),
          true,
        )
        .await
      }
      M_TOPO_SNAPSHOT => {
        self.stats.borrow_mut().poll_hits += 1;
        let Ok(req) = decode_msg::<WireSnapReq>(&first.payload) else {
          return send_err(&mut stream, SVC_TOPO, M_TOPO_SNAPSHOT, 400, "bad req").await;
        };
        let resp = match self.coord.build_snapshot().await {
          Ok((ver, shard_count, snap)) => {
            if req.min_ver > 0 && ver <= req.min_ver {
              WireSyncResp::Unchanged { ver, shard_count }
            } else {
              WireSyncResp::Snapshot {
                ver,
                shard_count,
                snap: snap.to_wire(),
              }
            }
          }
          Err(err) => WireSyncResp::Err {
            message: err.to_string(),
          },
        };
        write_frame(
          &mut stream,
          &RpcFrame::new(
            MsgKind::RespOk,
            SVC_TOPO,
            M_TOPO_SNAPSHOT,
            encode_msg(&resp)?,
          ),
          true,
        )
        .await
      }
      M_TOPO_WAIT_UPDATE => {
        self.stats.borrow_mut().poll_hits += 1;
        let Ok(req) = decode_msg::<WireSnapReq>(&first.payload) else {
          return send_err(&mut stream, SVC_TOPO, M_TOPO_WAIT_UPDATE, 400, "bad req").await;
        };
        let wait_dur = Duration::from_millis(req.wait_ms.clamp(10, 10_000));
        self.coord.wait_for_update(req.min_ver, wait_dur).await;
        let resp = match self.coord.build_snapshot().await {
          Ok((ver, shard_count, snap)) => {
            if ver <= req.min_ver {
              WireSyncResp::Unchanged { ver, shard_count }
            } else {
              WireSyncResp::Snapshot {
                ver,
                shard_count,
                snap: snap.to_wire(),
              }
            }
          }
          Err(err) => WireSyncResp::Err {
            message: err.to_string(),
          },
        };
        write_frame(
          &mut stream,
          &RpcFrame::new(
            MsgKind::RespOk,
            SVC_TOPO,
            M_TOPO_WAIT_UPDATE,
            encode_msg(&resp)?,
          ),
          true,
        )
        .await
      }
      M_TOPO_ALLOC_INC => {
        let Ok(req) = decode_msg::<WireAllocIncReq>(&first.payload) else {
          return send_err(&mut stream, SVC_TOPO, M_TOPO_ALLOC_INC, 400, "bad req").await;
        };
        let delay_ms = self.stats.borrow().alloc_delay_ms;
        if delay_ms > 0 {
          // Emulates a witness occupied by shard handoff and lease retry work.
          sleep(Duration::from_millis(delay_ms)).await;
        }
        let Ok(loc) = from_wire_locality(req.locality) else {
          return send_err(&mut stream, SVC_TOPO, M_TOPO_ALLOC_INC, 400, "bad loc").await;
        };
        let Ok(ep_li) = from_wire_endpoint_li(req.endpoint_li) else {
          return send_err(&mut stream, SVC_TOPO, M_TOPO_ALLOC_INC, 400, "bad ep").await;
        };
        let resp = match self
          .coord
          .allocate_incarnation_with_snapshot(
            NodeId::new(req.id),
            (loc, ep_li),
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
          Err(err) => WireAllocIncResp {
            ok: false,
            incarnation: 0,
            ver: 0,
            shard_count: 0,
            snap: None,
            err: err.to_string(),
          },
        };
        write_frame(
          &mut stream,
          &RpcFrame::new(
            MsgKind::RespOk,
            SVC_TOPO,
            M_TOPO_ALLOC_INC,
            encode_msg(&resp)?,
          ),
          true,
        )
        .await
      }
      M_TOPO_ANNOUNCE => {
        let Ok(req) = decode_msg::<WireAnnounceReq>(&first.payload) else {
          return send_err(&mut stream, SVC_TOPO, M_TOPO_ANNOUNCE, 400, "bad req").await;
        };
        let Ok(loc) = from_wire_locality(req.locality) else {
          return send_err(&mut stream, SVC_TOPO, M_TOPO_ANNOUNCE, 400, "bad loc").await;
        };
        let Ok(ep_li) = from_wire_endpoint_li(req.endpoint_li) else {
          return send_err(&mut stream, SVC_TOPO, M_TOPO_ANNOUNCE, 400, "bad ep").await;
        };
        let grants: Vec<WireShardGrant> = req.grant_li;
        let resp = match self
          .coord
          .authoritative_announce(
            MemberUpdate {
              id: NodeId::new(req.id),
              incarnation: req.incarnation,
              locality: loc,
              endpoint_li: ep_li,
              roles: NodeRoleMask::from_raw(req.roles),
              ready_roles: NodeRoleMask::from_raw(req.ready_roles),
              active: req.active,
            },
            grants,
            self.shard_count,
          )
          .await
        {
          Ok((sc, snap)) => WireSyncResp::Snapshot {
            ver: snap.ver.0,
            shard_count: sc,
            snap: snap.to_wire(),
          },
          Err(err) => WireSyncResp::Err {
            message: err.to_string(),
          },
        };
        write_frame(
          &mut stream,
          &RpcFrame::new(
            MsgKind::RespOk,
            SVC_TOPO,
            M_TOPO_ANNOUNCE,
            encode_msg(&resp)?,
          ),
          true,
        )
        .await
      }
      M_TOPO_HEARTBEAT => {
        let Ok(req) = decode_msg::<WireHeartbeatReq>(&first.payload) else {
          return send_err(&mut stream, SVC_TOPO, M_TOPO_HEARTBEAT, 400, "bad req").await;
        };
        self.stats.borrow_mut().hb_hits += 1;
        let ok = match self.coord.snapshot().await {
          Ok((_, snap)) => snap.member_li.iter().any(|m| {
            m.id.0 == req.node_id
              && m.incarnation == req.incarnation
              && m.state != MemberState::Down
          }),
          Err(_) => false,
        };
        let resp = WireHeartbeatResp {
          ok,
          reason: if ok {
            WireHeartbeatReject::None
          } else {
            WireHeartbeatReject::StaleOrDownMember
          },
        };
        write_frame(
          &mut stream,
          &RpcFrame::new(
            MsgKind::RespOk,
            SVC_TOPO,
            M_TOPO_HEARTBEAT,
            encode_msg(&resp)?,
          ),
          true,
        )
        .await
      }
      M_TOPO_SHARD_OP | M_TOPO_REMOVE_GRANT_AT_EPOCH => {
        self.stats.borrow_mut().shard_op_hits += 1;
        let Ok(req) = decode_msg::<WireShardOpReq>(&first.payload) else {
          return send_err(&mut stream, SVC_TOPO, first.method_id, 400, "bad req").await;
        };
        if req.remove {
          self
            .coord
            .remove_shard_grant_at_epoch(
              ShardId::new(req.shard_id),
              NodeId::new(req.owner),
              Epoch::new(req.epoch),
            )
            .await;
        } else {
          self
            .coord
            .upsert_shard_grant(
              ShardId::new(req.shard_id),
              NodeId::new(req.owner),
              Epoch::new(req.epoch),
            )
            .await;
        }
        let resp = match self.coord.build_snapshot().await {
          Ok((ver, sc, snap)) => WireSyncResp::Snapshot {
            ver,
            shard_count: sc,
            snap: snap.to_wire(),
          },
          Err(err) => WireSyncResp::Err {
            message: err.to_string(),
          },
        };
        write_frame(
          &mut stream,
          &RpcFrame::new(
            MsgKind::RespOk,
            SVC_TOPO,
            first.method_id,
            encode_msg(&resp)?,
          ),
          true,
        )
        .await
      }
      M_TOPO_REDIRECT_GRANT => {
        if self.stats.borrow().drop_redirect {
          return Ok(());
        }
        let Ok(req) = decode_msg::<WireRedirectGrantReq>(&first.payload) else {
          return send_err(&mut stream, SVC_TOPO, M_TOPO_REDIRECT_GRANT, 400, "bad req").await;
        };
        self.stats.borrow_mut().redirect_reqs.push(req);
        let target = (req.target_owner != 0).then_some(NodeId::new(req.target_owner));
        let resp = match self
          .coord
          .redirect_shard_grant(
            ShardId::new(req.shard_id),
            NodeId::new(req.owner),
            Epoch::new(req.epoch),
            target,
          )
          .await
        {
          Ok(_) => match self.coord.build_snapshot().await {
            Ok((ver, sc, snap)) => WireSyncResp::Snapshot {
              ver,
              shard_count: sc,
              snap: snap.to_wire(),
            },
            Err(err) => WireSyncResp::Err {
              message: err.to_string(),
            },
          },
          Err(err) => WireSyncResp::Err {
            message: err.to_string(),
          },
        };
        write_frame(
          &mut stream,
          &RpcFrame::new(
            MsgKind::RespOk,
            SVC_TOPO,
            M_TOPO_REDIRECT_GRANT,
            encode_msg(&resp)?,
          ),
          true,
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

pub(crate) async fn spawn_witness_mock(
  coord: NodeTopoCoord,
  shard_count: u32,
  leases: Rc<RefCell<LeaseState>>,
  bind_addr: SocketAddr,
  route: u8,
  stop: &Shutdown,
) -> Result<(SocketAddr, Rc<RefCell<WitnessServerStats>>, ListenerHandle), Box<dyn Error>> {
  let ep = server_ep(bind_addr, route)?;
  let addr = ep.local_addr()?;
  let srv = RpcServer::new(ep);
  let handler = MockWitnessHandler::new(coord, shard_count, leases);
  let stats = Rc::clone(&handler.stats);
  let task_stop = stop.clone();
  let handle = spawn_local(async move {
    let _ = hio::select(task_stop.wait(), srv.serve(handler)).await;
    Ok(())
  });
  Ok((addr, stats, handle))
}

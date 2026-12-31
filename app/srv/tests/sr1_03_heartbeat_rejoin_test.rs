//! Integration tests for 3-state witness heartbeats and debounced auto-rejoin (`SR1_03`).

#![cfg(feature = "role-kv")]

use core::{cell::RefCell, time::Duration};
use std::{
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
};

use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{
  TopoView, from_wire_endpoint_li, from_wire_locality, single_endpoint_set,
};
use anydb_kv_rpc::KvRpcClient;
use anydb_net::Shutdown;
use anydb_spi_cluster::{MemberState, NodeRoleMask};
use anydb_spi_type::{Epoch, Locality, NetClass, NodeId, PlaneMask, ShardId};
use anydb_srv::server::{
  kv_adapter::NodeLocalKv,
  node_topo::{
    M_TOPO_ALLOC_INC, M_TOPO_ANNOUNCE, M_TOPO_HEARTBEAT, M_TOPO_SNAPSHOT, M_TOPO_WAIT_UPDATE,
    MemberUpdate, NodeTopoCoord, SVC_TOPO, TopoSyncArgs, TrackedPeers, WireAllocIncReq,
    WireAllocIncResp, WireAnnounceReq, WireHeartbeatReject, WireHeartbeatReq, WireHeartbeatResp,
    WireSnapReq, WireSyncResp, bind_client_ep_for, spawn_topo_sync_loops,
  },
};
use hio::{PlatDriver, Runtime, current_net_core, select, spawn_local, time::sleep};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainStream};
use hio_rpc::{
  CallCtx, MsgKind, RpcFrame, RpcHandler, RpcResult, RpcServer, decode_msg, encode_msg, send_err,
  write_frame,
};

const SHARD_COUNT: u32 = 8;
const SELF_NODE: NodeId = NodeId(11);

#[derive(Default)]
struct SharedStats {
  alloc_calls: u64,
  announce_reqs: Vec<WireAnnounceReq>,
  last_ok_hb_inc: Option<u64>,
  stale_hb_sent: u64,
  fenced_hb_sent: u64,
}

#[derive(Clone)]
struct MockWitness {
  coord: NodeTopoCoord,
  stats: Rc<RefCell<SharedStats>>,
  hb_override: Rc<RefCell<Option<WireHeartbeatResp>>>,
  revert_to_ok_after_stale: Rc<RefCell<Option<u64>>>,
  lag_ok_inc: Rc<RefCell<Option<u64>>>,
}

impl MockWitness {
  fn new(coord: NodeTopoCoord, stats: Rc<RefCell<SharedStats>>) -> Self {
    Self {
      coord,
      stats,
      hb_override: Rc::new(RefCell::new(None)),
      revert_to_ok_after_stale: Rc::new(RefCell::new(None)),
      lag_ok_inc: Rc::new(RefCell::new(None)),
    }
  }
}

impl RpcHandler<PlatDriver> for MockWitness {
  async fn handle(
    &self,
    _ctx: CallCtx,
    first: RpcFrame,
    mut stream: PlainStream<PlatDriver>,
  ) -> RpcResult<()> {
    match first.method_id {
      M_TOPO_SNAPSHOT => {
        let Ok(_req) = decode_msg::<WireSnapReq>(&first.payload) else {
          return send_err(&mut stream, SVC_TOPO, M_TOPO_SNAPSHOT, 400, "bad req").await;
        };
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
            M_TOPO_SNAPSHOT,
            encode_msg(&resp)?,
          ),
          true,
        )
        .await
      }
      M_TOPO_WAIT_UPDATE => {
        let Ok(req) = decode_msg::<WireSnapReq>(&first.payload) else {
          return send_err(&mut stream, SVC_TOPO, M_TOPO_WAIT_UPDATE, 400, "bad req").await;
        };
        let wait_ms = req.wait_ms.clamp(10, 500);
        self
          .coord
          .wait_for_update(req.min_ver, Duration::from_millis(wait_ms))
          .await;
        let resp = match self.coord.build_snapshot().await {
          Ok((ver, sc, snap)) if ver > req.min_ver => WireSyncResp::Snapshot {
            ver,
            shard_count: sc,
            snap: snap.to_wire(),
          },
          Ok((ver, sc, _)) => WireSyncResp::Unchanged {
            ver,
            shard_count: sc,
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
        self.stats.borrow_mut().alloc_calls += 1;
        let Ok(loc) = from_wire_locality(req.locality) else {
          return send_err(&mut stream, SVC_TOPO, M_TOPO_ALLOC_INC, 400, "bad loc").await;
        };
        let Ok(eps) = from_wire_endpoint_li(req.endpoint_li) else {
          return send_err(&mut stream, SVC_TOPO, M_TOPO_ALLOC_INC, 400, "bad eps").await;
        };
        let resp = match self
          .coord
          .allocate_incarnation_with_snapshot(
            NodeId(req.id),
            (loc, eps),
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
            err: err.to_string(),
            ..WireAllocIncResp::default()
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
        let Ok(eps) = from_wire_endpoint_li(req.endpoint_li.clone()) else {
          return send_err(&mut stream, SVC_TOPO, M_TOPO_ANNOUNCE, 400, "bad eps").await;
        };
        self.stats.borrow_mut().announce_reqs.push(req.clone());
        let update = MemberUpdate {
          id: NodeId(req.id),
          incarnation: req.incarnation,
          locality: loc,
          endpoint_li: eps,
          roles: NodeRoleMask::from_raw(req.roles),
          ready_roles: NodeRoleMask::from_raw(req.ready_roles),
          active: req.active,
        };
        let resp = match self
          .coord
          .authoritative_announce(update, req.grant_li, SHARD_COUNT)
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
        let resp = if let Some(forced) = *self.hb_override.borrow() {
          forced
        } else if self
          .lag_ok_inc
          .borrow()
          .is_some_and(|inc| inc == req.incarnation)
        {
          WireHeartbeatResp {
            ok: true,
            reason: WireHeartbeatReject::None,
          }
        } else {
          let ok = match self.coord.snapshot().await {
            Ok((_, snap)) => snap.member_li.iter().any(|m| {
              m.id.0 == req.node_id
                && m.incarnation == req.incarnation
                && m.state != MemberState::Down
            }),
            Err(_) => false,
          };
          WireHeartbeatResp {
            ok,
            reason: if ok {
              WireHeartbeatReject::None
            } else {
              WireHeartbeatReject::StaleOrDownMember
            },
          }
        };
        {
          let mut st = self.stats.borrow_mut();
          if resp.ok {
            st.last_ok_hb_inc = Some(req.incarnation);
          } else if resp.reason == WireHeartbeatReject::StaleOrDownMember {
            st.stale_hb_sent += 1;
            let mut revert = self.revert_to_ok_after_stale.borrow_mut();
            if let Some(left) = revert.as_mut() {
              *left = left.saturating_sub(1);
              if *left == 0 {
                *revert = None;
                *self.hb_override.borrow_mut() = Some(WireHeartbeatResp {
                  ok: true,
                  reason: WireHeartbeatReject::None,
                });
              }
            }
          } else if resp.reason == WireHeartbeatReject::WitnessFenced {
            st.fenced_hb_sent += 1;
          }
        }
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
      _ => send_err(&mut stream, SVC_TOPO, first.method_id, 404, "unknown").await,
    }
  }
}

fn spawn_mock_witness(
  coord: NodeTopoCoord,
  stats: Rc<RefCell<SharedStats>>,
  route: u8,
  stop: &Shutdown,
) -> (SocketAddr, MockWitness) {
  let ep = PlainEndpoint::bind(
    current_net_core(),
    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
    PlainCfg::new(DcidRoute::new(0, route)),
  )
  .expect("bind witness ep");
  let addr = ep.local_addr().expect("witness local_addr");
  let handler = MockWitness::new(coord, stats);
  let h_clone = handler.clone();
  let task_stop = stop.clone();
  let srv = RpcServer::new(ep);
  drop(spawn_local(async move {
    let _ = select(task_stop.wait(), srv.serve(h_clone)).await;
    Ok::<(), ()>(())
  }));
  (addr, handler)
}

async fn setup_active_member(coord: &NodeTopoCoord, self_addr: SocketAddr) -> u64 {
  let eps = single_endpoint_set(self_addr, NetClass::Private, PlaneMask::ALL).expect("self ep");
  let inc = coord
    .allocate_incarnation(
      SELF_NODE,
      (Locality::default(), eps.clone()),
      NodeRoleMask::DATA,
      NodeRoleMask::EMPTY,
      false,
    )
    .await
    .expect("alloc inc 1");
  let _ = coord
    .authoritative_announce(
      MemberUpdate {
        id: SELF_NODE,
        incarnation: inc,
        locality: Locality::default(),
        endpoint_li: eps,
        roles: NodeRoleMask::DATA,
        ready_roles: NodeRoleMask::DATA,
        active: true,
      },
      Vec::new(),
      SHARD_COUNT,
    )
    .await
    .expect("announce inc 1");
  inc
}

#[test]
fn sr1_03_transient_and_minority_stale_do_not_trigger_rejoin() {
  Runtime::new().expect("rt").block_on(Box::pin(async {
    let stop = Shutdown::new();
    let remote = NodeTopoCoord::new(SHARD_COUNT);
    let _ra = remote.spawn_actor(&stop).expect("spawn remote");
    let self_addr: SocketAddr = "127.0.0.1:19511".parse().expect("addr");
    let inc1 = setup_active_member(&remote, self_addr).await;
    let (_, init_snap) = remote.snapshot().await.expect("init snap");

    let stats = Rc::new(RefCell::new(SharedStats::default()));
    let (a0, w0) = spawn_mock_witness(remote.clone(), Rc::clone(&stats), 1, &stop);
    let (a1, w1) = spawn_mock_witness(remote.clone(), Rc::clone(&stats), 2, &stop);
    let (a2, w2) = spawn_mock_witness(remote.clone(), Rc::clone(&stats), 3, &stop);

    // Phase 1: all witnesses return WitnessFenced (transient, must not trigger rejoin).
    let fenced = WireHeartbeatResp {
      ok: false,
      reason: WireHeartbeatReject::WitnessFenced,
    };
    for w in [&w0, &w1, &w2] {
      *w.hb_override.borrow_mut() = Some(fenced);
    }

    let local_coord = NodeTopoCoord::new(SHARD_COUNT);
    let _la = local_coord.spawn_actor(&stop).expect("spawn local");
    local_coord
      .merge_snapshot(SHARD_COUNT, init_snap.clone())
      .await;
    let mut router = ClusterRouter::new(SELF_NODE, SHARD_COUNT, TopoView::default()).expect("rtr");
    let _ = router.install_snapshot(&init_snap).expect("install");
    let client = Rc::new(
      KvRpcClient::new(router, NodeLocalKv::default(), Duration::from_secs(2), 1)
        .with_topo_refresh_queue(),
    );
    let ep = bind_client_ep_for(0, a0).expect("bind cli");
    let _hs = spawn_topo_sync_loops(
      TopoSyncArgs {
        client: Rc::clone(&client),
        ep,
        self_node: SELF_NODE,
        seed_addrs: vec![a0, a1, a2],
        tracked: Rc::new(RefCell::new(TrackedPeers::default())),
        local_topo: Some(local_coord),
      },
      &stop,
    )
    .expect("spawn sync");

    sleep(Duration::from_millis(1_100)).await;
    assert!(stats.borrow().fenced_hb_sent >= 3);
    assert_eq!(stats.borrow().alloc_calls, 0);
    assert_eq!(client.self_member_incarnation(), Some(inc1));

    // Phase 2: minority (1/3) StaleOrDownMember while 2/3 return Ok must not trigger rejoin.
    *w0.hb_override.borrow_mut() = Some(WireHeartbeatResp {
      ok: false,
      reason: WireHeartbeatReject::StaleOrDownMember,
    });
    *w1.hb_override.borrow_mut() = Some(WireHeartbeatResp {
      ok: true,
      reason: WireHeartbeatReject::None,
    });
    *w2.hb_override.borrow_mut() = Some(WireHeartbeatResp {
      ok: true,
      reason: WireHeartbeatReject::None,
    });
    sleep(Duration::from_millis(1_500)).await;
    assert!(stats.borrow().stale_hb_sent >= 2);
    assert_eq!(stats.borrow().alloc_calls, 0);
    assert_eq!(client.self_member_incarnation(), Some(inc1));

    // Phase 3: single-round majority (2/3) StaleOrDownMember reverts to Ok before debounce hits.
    *w0.revert_to_ok_after_stale.borrow_mut() = Some(1);
    *w1.revert_to_ok_after_stale.borrow_mut() = Some(1);
    *w0.hb_override.borrow_mut() = Some(WireHeartbeatResp {
      ok: false,
      reason: WireHeartbeatReject::StaleOrDownMember,
    });
    *w1.hb_override.borrow_mut() = Some(WireHeartbeatResp {
      ok: false,
      reason: WireHeartbeatReject::StaleOrDownMember,
    });
    sleep(Duration::from_millis(1_100)).await;
    assert_eq!(stats.borrow().alloc_calls, 0);
    assert_eq!(client.self_member_incarnation(), Some(inc1));

    stop.trigger();
  }));
}

#[test]
fn sr1_03_majority_stale_or_down_auto_rejoins_with_higher_incarnation() {
  Runtime::new().expect("rt").block_on(Box::pin(async {
    let stop = Shutdown::new();
    let remote = NodeTopoCoord::new(SHARD_COUNT);
    let _ra = remote.spawn_actor(&stop).expect("spawn remote");
    let self_addr: SocketAddr = "127.0.0.1:19512".parse().expect("addr");
    let inc1 = setup_active_member(&remote, self_addr).await;
    remote
      .upsert_shard_grant(ShardId::new(0), SELF_NODE, Epoch(1))
      .await;
    let (_, init_snap) = remote.snapshot().await.expect("init snap");

    let stats = Rc::new(RefCell::new(SharedStats::default()));
    let (a0, _w0) = spawn_mock_witness(remote.clone(), Rc::clone(&stats), 4, &stop);
    let (a1, _w1) = spawn_mock_witness(remote.clone(), Rc::clone(&stats), 5, &stop);
    let (a2, w2) = spawn_mock_witness(remote.clone(), Rc::clone(&stats), 6, &stop);
    // Witness 2 lags and keeps returning Ok for old inc1 while 2/3 majority says StaleOrDown.
    *w2.lag_ok_inc.borrow_mut() = Some(inc1);

    let local_coord = NodeTopoCoord::new(SHARD_COUNT);
    let _la = local_coord.spawn_actor(&stop).expect("spawn local");
    local_coord
      .merge_snapshot(SHARD_COUNT, init_snap.clone())
      .await;
    let mut router = ClusterRouter::new(SELF_NODE, SHARD_COUNT, TopoView::default()).expect("rtr");
    let _ = router.install_snapshot(&init_snap).expect("install");
    let client = Rc::new(
      KvRpcClient::new(router, NodeLocalKv::default(), Duration::from_secs(2), 1)
        .with_topo_refresh_queue(),
    );
    let ep = bind_client_ep_for(0, a0).expect("bind cli");
    let _hs = spawn_topo_sync_loops(
      TopoSyncArgs {
        client: Rc::clone(&client),
        ep,
        self_node: SELF_NODE,
        seed_addrs: vec![a0, a1, a2],
        tracked: Rc::new(RefCell::new(TrackedPeers::default())),
        local_topo: Some(local_coord.clone()),
      },
      &stop,
    )
    .expect("spawn sync");

    // Simulate witness majority committing MarkDown for SELF_NODE after partition timeout.
    remote
      .mark_down_member(SELF_NODE, inc1)
      .await
      .expect("mark down");

    let mut rejoined = false;
    for _ in 0..80 {
      if client
        .self_member_incarnation()
        .is_some_and(|inc| inc > inc1)
        && stats.borrow().last_ok_hb_inc.is_some_and(|inc| inc > inc1)
      {
        rejoined = true;
        break;
      }
      sleep(Duration::from_millis(100)).await;
    }
    assert!(rejoined, "node must auto-rejoin after majority StaleOrDown");

    let new_inc = client.self_member_incarnation().expect("new inc");
    assert!(new_inc > inc1);
    {
      let st = stats.borrow();
      assert!(st.alloc_calls >= 1);
      let last_ann = st.announce_reqs.last().expect("announce req");
      assert_eq!(last_ann.incarnation, new_inc);
      assert!(last_ann.active);
      assert!(
        last_ann.grant_li.is_empty(),
        "rejoin announce must not carry old-incarnation shard grants"
      );
    }

    let (_, local_snap) = local_coord.snapshot().await.expect("local snap");
    let local_member = local_snap
      .member_li
      .iter()
      .find(|m| m.id == SELF_NODE)
      .expect("local member");
    assert_eq!(local_member.incarnation, new_inc);
    assert_eq!(local_member.state, MemberState::Active);
    assert!(
      !local_snap
        .shard_override_li
        .iter()
        .any(|&(sid, ov, _)| sid == ShardId::new(0)
          && ov.owner == SELF_NODE
          && ov.epoch == Epoch(1)),
      "old incarnation shard override must be cleared after rejoin"
    );

    stop.trigger();
  }));
}

#[cfg(feature = "role-obj")]
mod topo_fence_test {
  use core::cell::{Cell, OnceCell};
  use std::{
    collections::BTreeMap,
    env,
    error::Error,
    fs, process,
    time::{SystemTime, UNIX_EPOCH},
  };

  use anydb_cache_hybrid::{HybridAdmit, HybridCache, open_region_cache};
  use anydb_kv_rpc::{KvLocalStore, KvRpcErr};
  use anydb_kv_shard::{
    CoverageMember, CoverageRoster, HotCfg, LeaseAuthority, RemoteLeaseClient, ShardAuthView,
    ShardMgr,
  };
  use anydb_obj_disk::{DiskCfg, DiskObjStore};
  use anydb_spi_cluster::{DriverErr, DriverResult, LeaseGrant, LeaseSpi};
  use anydb_spi_type::{DeadlineMs, TopoVer};
  use anydb_srv::server::{
    kv_adapter::RemoteKvStore,
    node_kv::{KvNodeMesh, LeaseRenewArgs, spawn_lease_renew_loop},
    obj_adapter::{LocalDiskObj, NodeObjStore},
  };
  use hio::current_driver;
  use hio_cache::{HybridCfg, RegionCfg};
  use hio_sync::Notify;

  use super::*;

  type TestResult = Result<(), Box<dyn Error>>;
  const SHARD: ShardId = ShardId(0);
  const LEASE_TTL_MS: u64 = 60_000;

  #[derive(Clone)]
  struct CountingAuthority {
    clock_ms: Rc<Cell<u64>>,
    fenced: Rc<Cell<Epoch>>,
    serviceable: Rc<Cell<Option<LeaseGrant>>>,
    seq: Rc<Cell<u64>>,
    renew_calls: Rc<Cell<u64>>,
  }

  impl CountingAuthority {
    fn stale(&self, actual: Epoch) -> DriverErr {
      DriverErr::StaleEpoch {
        expected: self.fenced.get(),
        actual,
      }
    }
    fn mk_grant(&self, owner: NodeId, epoch: Epoch, ttl_ms: u64) -> LeaseGrant {
      LeaseGrant {
        shard: SHARD,
        owner,
        epoch,
        expire_ms: DeadlineMs(self.clock_ms.get() + ttl_ms),
      }
    }
  }

  impl LeaseAuthority for CountingAuthority {
    async fn begin_handoff(&mut self, _: ShardId, owner: NodeId) -> DriverResult<LeaseGrant> {
      let epoch = Epoch(self.fenced.get().0 + 1);
      self.fenced.set(epoch);
      self.serviceable.set(None);
      self.seq.set(0);
      Ok(self.mk_grant(owner, epoch, 0))
    }
    async fn publish(
      &mut self,
      _: ShardId,
      owner: NodeId,
      epoch: Epoch,
      ttl: u64,
    ) -> DriverResult<LeaseGrant> {
      if self.fenced.get() != epoch {
        return Err(self.stale(epoch));
      }
      self.seq.set(self.seq.get() + 1);
      let g = self.mk_grant(owner, epoch, ttl);
      self.serviceable.set(Some(g));
      Ok(g)
    }
    async fn renew(
      &mut self,
      _: ShardId,
      owner: NodeId,
      epoch: Epoch,
      prev: u64,
      ttl: u64,
    ) -> DriverResult<LeaseGrant> {
      self.renew_calls.set(self.renew_calls.get() + 1);
      if self.fenced.get() != epoch || self.seq.get() != prev {
        return Err(self.stale(epoch));
      }
      self.seq.set(self.seq.get() + 1);
      let g = self.mk_grant(owner, epoch, ttl);
      self.serviceable.set(Some(g));
      Ok(g)
    }
    async fn revoke(&mut self, _: ShardId, _: NodeId, epoch: Epoch, seq: u64) -> DriverResult<()> {
      if self.fenced.get() != epoch || self.seq.get() != seq {
        return Err(self.stale(epoch));
      }
      self.serviceable.set(None);
      Ok(())
    }
    async fn sync_view(&self, _: ShardId) -> DriverResult<Option<(ShardAuthView, u64)>> {
      let fenced_epoch = self.fenced.get();
      Ok((fenced_epoch.0 != 0).then(|| {
        (
          ShardAuthView {
            fenced_epoch,
            serviceable: self.serviceable.get(),
          },
          self.seq.get(),
        )
      }))
    }
  }

  fn run_fence_case(tag: &str, bump_inc: bool) -> TestResult {
    let nonce = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map_or(0, |d| d.as_nanos());
    let dir = env::temp_dir().join(format!("anydb-sr1-03-{tag}-{}-{nonce}", process::id()));
    let _ = fs::remove_dir_all(&dir);
    let _ = fs::create_dir_all(&dir);
    let res: TestResult = Runtime::new()?.block_on(Box::pin(async {
      let stop = Shutdown::new();
      let mesh = KvNodeMesh::new(1, SHARD_COUNT);
      let topo_h = mesh.topo().spawn_actor(&stop)?;
      let mesh_h = mesh.spawn_mesh_actor(&stop)?;
      let addr: SocketAddr = "127.0.0.1:19513".parse()?;
      let inc1 = setup_active_member(&mesh.topo(), addr).await;
      let clock = Rc::new(Cell::new(1_000));
      let renew_calls = Rc::new(Cell::new(0));
      let disk = DiskObjStore::open(DiskCfg::new(dir.join("obj"))).await?;
      let obj = NodeObjStore::Local(LocalDiskObj::new(disk), None);
      let mut cfg = RegionCfg::new(dir.join("cache"), 4, 4 * 1024 * 1024);
      (cfg.direct, cfg.fixed_buf_slots) = (false, 16);
      let cache = HybridCache::with_cfg(
        HybridCfg::new(4 * 1024 * 1024),
        open_region_cache(current_driver(), cfg).await?,
        HybridAdmit::default(),
      );
      let mgr = Rc::new(
        ShardMgr::new(SELF_NODE, LEASE_TTL_MS, obj, cache, HotCfg::default())?
          .with_clock_ms(Rc::clone(&clock)),
      );
      let auth = CountingAuthority {
        clock_ms: clock,
        fenced: Rc::new(Cell::new(Epoch(0))),
        serviceable: Rc::new(Cell::new(None)),
        seq: Rc::new(Cell::new(0)),
        renew_calls: Rc::clone(&renew_calls),
      };
      let mut client = RemoteLeaseClient::new(Rc::clone(&mgr), auth);
      let grant = client.acquire(SHARD).await?;
      assert_eq!(grant.epoch, Epoch(1));
      let member = CoverageMember {
        node_id: SELF_NODE,
        core_id: 0,
        keyspace_id: 0,
      };
      mgr
        .set_coverage_roster(
          SHARD,
          grant.epoch,
          CoverageRoster {
            coverage_ver: 1,
            member_li: vec![member],
          },
        )
        .await?;
      mesh.register_live_grant(0, grant, &[]).await;
      let mut grant_li = BTreeMap::new();
      grant_li.insert(SHARD.0, grant);
      let args = LeaseRenewArgs {
        core_idx: 0,
        spi_node: SELF_NODE,
        lease_ttl_ms: LEASE_TTL_MS,
        mesh: mesh.clone(),
        mgr: Rc::clone(&mgr),
        grant_li,
        lease_client: client,
        renew_seed_li: Vec::new(),
        kv_store_cell: Rc::new(OnceCell::<RemoteKvStore>::new()),
        kv_store_ready: Rc::new(Notify::new()),
      };
      let lease_h = spawn_lease_renew_loop(args, &stop)?;
      let dispatch = mesh.dispatch_for_core(0, SELF_NODE, Rc::clone(&mgr))?;
      sleep(Duration::from_millis(100)).await;
      dispatch
        .put(SHARD, Some(grant.epoch), b"k".to_vec(), b"v1".to_vec())
        .await?;
      if bump_inc {
        let (_, mut snap) = mesh.topo().snapshot().await?;
        snap.ver = TopoVer(snap.ver.0.saturating_add(1));
        if let Some(m) = snap.member_li.iter_mut().find(|m| m.id == SELF_NODE) {
          m.incarnation += 1;
        }
        mesh.topo().merge_snapshot(SHARD_COUNT, snap).await;
      } else {
        mesh.topo().mark_down_member(SELF_NODE, inc1).await?;
      }
      let mut revoked = false;
      for _ in 0..500 {
        if mgr.lease(SHARD).is_none() {
          revoked = true;
          break;
        }
        sleep(Duration::from_millis(10)).await;
      }
      assert!(revoked, "lease must be revoked on TopoUpdate ({tag})");
      assert_eq!(
        renew_calls.get(),
        0,
        "must not wait for renew() RPC ({tag})"
      );
      let rejected = dispatch
        .put(SHARD, Some(grant.epoch), b"k".to_vec(), b"v2".to_vec())
        .await;
      assert!(
        matches!(rejected, Err(KvRpcErr::NotHeld(s)) if s == SHARD),
        "got {rejected:?} ({tag})"
      );
      stop.trigger();
      let _ = (lease_h.await, topo_h.await, mesh_h.await);
      Ok(())
    }));
    let _ = fs::remove_dir_all(&dir);
    res
  }

  #[test]
  fn sr1_03_topo_update_fences_held_lease_without_renew_or_ttl() -> TestResult {
    run_fence_case("down", false)?;
    run_fence_case("inc-bump", true)
  }
}

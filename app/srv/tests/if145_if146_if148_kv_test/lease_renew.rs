use core::{pin::pin, time::Duration};
use std::{
  cell::{Cell, RefCell},
  fs,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
  thread::sleep as std_sleep,
  time::Instant,
};

use anydb_kv_shard::lease_rpc::{
  LeasePublishReq, LeaseRenewReq, LeaseRevokeReq, LeaseRpcResp, LeaseViewReq, M_LEASE_PUBLISH,
  M_LEASE_RENEW, M_LEASE_REVOKE, M_LEASE_VIEW, SVC_LEASE, WireLeaseErr,
};
use anydb_net::Shutdown;
use anydb_spi_kv::{KvStore, WriteCond, WriteItem, WriteOp};
use anydb_srv::{
  role::{CompiledRoleMask, NodeRole, validate_node_roles},
  server::{
    node::boot_node_obj,
    node_kv::{KvNodeMesh, NodeKvBootOpts, boot_node_kv_with_mesh},
    node_topo::{
      M_SHARD_ACQUIRE, M_TOPO_REMOVE_GRANT_AT_EPOCH, M_TOPO_SHARD_OP, NodeShardCtrlCmd, SVC_TOPO,
      ShardCtrlReq, WireShardOpReq,
    },
    node_witness::boot_node_witness_with_relay,
    run_generic_topology_until_unpinned,
  },
};
use hio::{Either, PlatDriver, Runtime, current_net_core, select, spawn_local, time::sleep};
use hio_chan::{MAsyncTx, mpmc};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainConn, PlainEndpoint, PlainStream};
use hio_rpc::{
  CallCtx, CallOpts, RpcClient, RpcConn, RpcErr, RpcFrame, RpcHandler, RpcResult, RpcServer,
  decode_msg, read_frame, write_frame,
};

use crate::common::{
  DataNodeSpec, base_cfg, data_cfg, free_peer_block, peer_offset, send_uds_init, shard_ctrl_rpc,
  spawn_8m, unique_dir, view_lease, wait_healthz, wait_http_200, witness_cfg,
};

#[test]
fn if162_if163_lease_renew_starvation_recovery_and_eviction() {
  let dir = unique_dir("162_163");
  let peer_base = free_peer_block();
  let mut cfg = base_cfg(&dir);
  cfg.engine.shared.node_id = Some(1);
  cfg.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus];
  cfg.node.cluster_id = Some(1);
  cfg.node.peer_listen = Some(peer_base);
  cfg.node.shard_count = Some(2);
  cfg.node.init_shard_li = Some(vec![0, 1]);
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[]).expect("roles");
  let witness_addr = peer_offset(peer_base, 2);

  Runtime::new().expect("rt 162").block_on(Box::pin(async {
    let stop = Shutdown::new();
    let mesh = KvNodeMesh::new(1, 2);
    if let Some(dir) = cfg.engine.shared.data_dir.as_deref() {
      let _ = mesh.plan_cache_budget_for_dir(dir);
    }
    let (obj_opt, mut hs) = boot_node_obj(&cfg, roles, 0, &stop).await.expect("obj");
    if let Some(wh) =
      boot_node_witness_with_relay(&cfg, roles, 1, 0, Some(mesh.witness().clone()), &stop)
        .await
        .expect("witness")
    {
      hs.push(wh);
    }
    let (kv_opt, khs) = boot_node_kv_with_mesh(
      &cfg,
      roles,
      NodeKvBootOpts {
        node_id: 1,
        core_idx: 0,
        obj: obj_opt,
        mesh: Some(mesh.clone()),
      },
      &stop,
    )
    .await
    .expect("kv");
    hs.extend(khs);
    let kv = kv_opt.expect("kv");
    let shard_ctrl = mesh.shard_ctrl_tx();

    // IF163: Flood dual-shard Acquire for >3 TTLs (15.6s) and assert both shards reach seq >= 2 without starvation.
    for round in 0..125_u64 {
      let (tx, rx) = mpmc::one_async();
      shard_ctrl
        .send(NodeShardCtrlCmd::Acquire {
          shard_id: round % 2,
          reply: tx,
        })
        .await
        .expect("send");
      let epoch = rx.recv().await.expect("reply").expect("shard acquire");
      assert!(
        epoch > 0,
        "acquired shard epoch must be positive, got {epoch}"
      );
      sleep(Duration::from_millis(125)).await;
    }

    let s0_key = (0..256_u32)
      .map(|i| format!("if162-s0-{i}").into_bytes())
      .find(|k| kv.shard_fence(k).is_ok_and(|f| f.shard.0 == 0))
      .expect("s0 key");
    let ep = PlainEndpoint::bind(
      current_net_core(),
      SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
      PlainCfg::new(DcidRoute::new(0, 12)),
    )
    .expect("ep");
    let rpc = RpcClient::new(ep.connect(witness_addr).await.expect("conn witness"));
    let v0 = view_lease(&rpc, 0).await.expect("active shard 0 view");
    let v1 = view_lease(&rpc, 1).await.expect("active shard 1 view");
    assert!(
      v0.seq >= 2 && v1.seq >= 2,
      "IF163 dual-shard renewal must advance both views (s0={}, s1={})",
      v0.seq,
      v1.seq
    );
    let (cur_epoch, cur_seq) = (v0.epoch, v0.seq);
    let rev_resp: LeaseRpcResp = rpc
      .unary_with_opts(
        SVC_LEASE,
        M_LEASE_REVOKE,
        &LeaseRevokeReq {
          shard: 0,
          owner: 1,
          epoch: cur_epoch,
          seq: cur_seq,
        },
        CallOpts::default().with_timeout(Duration::from_secs(3)),
      )
      .await
      .expect("revoke rpc");
    assert!(
      matches!(rev_resp, LeaseRpcResp::Unit),
      "external revoke failed: {rev_resp:?}"
    );

    // Wait one renew cycle so ShardMgr observes terminal revoke error, then Acquire must re-acquire at higher epoch.
    let (acq_tx, acq_rx) = mpmc::one_async();
    sleep(Duration::from_millis(5_400)).await;
    shard_ctrl
      .send(NodeShardCtrlCmd::Acquire {
        shard_id: 0,
        reply: acq_tx,
      })
      .await
      .expect("send acq");
    let new_epoch = acq_rx
      .recv()
      .await
      .expect("acq reply")
      .expect("IF162 re-acquire must succeed");
    assert!(
      new_epoch > cur_epoch,
      "re-acquired epoch {new_epoch} must exceed {cur_epoch}"
    );

    let view2: LeaseRpcResp = rpc
      .unary_with_opts(
        SVC_LEASE,
        M_LEASE_VIEW,
        &LeaseViewReq {
          shard: 0,
          sync: true,
        },
        CallOpts::default().with_timeout(Duration::from_secs(3)),
      )
      .await
      .expect("view2 rpc");
    assert!(
      matches!(view2, LeaseRpcResp::View(Some(v)) if v.epoch == new_epoch),
      "witness view must advance to {new_epoch}: {view2:?}"
    );
    let mut fence = kv.shard_fence(&s0_key);
    for _ in 0..40 {
      if let Ok(f) = fence
        && f.epoch.get() == new_epoch
      {
        fence = Ok(f);
        break;
      }
      sleep(Duration::from_millis(50)).await;
      fence = kv.shard_fence(&s0_key);
    }
    let f = [fence.expect("fence")];
    kv.write_batch(
      &f,
      &[WriteItem {
        key: s0_key.clone(),
        op: WriteOp::Put(b"recovered".to_vec()),
        cond: WriteCond::None,
      }],
      None,
    )
    .await
    .expect("write after IF162 recovery");
    assert_eq!(
      kv.get(&s0_key, None, None).await.expect("get"),
      Some(b"recovered".to_vec())
    );

    stop.trigger();
    for h in hs {
      let _ = h.await;
    }
  }));
  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn if145_rpc_witness_evicts_closed_idle_conn_without_refcell_panic() {
  {
    let (dw1, dw2, dw3, dd1) = (
      unique_dir("145_rc_w1"),
      unique_dir("145_rc_w2"),
      unique_dir("145_rc_w3"),
      unique_dir("145_rc_d10"),
    );
    let (pw1, pw2, pw3, pd1) = (
      free_peer_block(),
      free_peer_block(),
      free_peer_block(),
      free_peer_block(),
    );
    let (w1, w2, w3) = (
      peer_offset(pw1, 2),
      peer_offset(pw2, 2),
      peer_offset(pw3, 2),
    );
    let w_peers = vec![(1, w1), (2, w2), (3, w3)];

    let cw1 = witness_cfg(1, &dw1, pw1, w_peers.clone(), false, 4);
    let cw2 = witness_cfg(2, &dw2, pw2, w_peers.clone(), false, 4);
    let cw3 = witness_cfg(3, &dw3, pw3, w_peers.clone(), false, 4);
    let (aw1, aw2, aw3) = (cw1.admin_listen, cw2.admin_listen, cw3.admin_listen);

    let ((sw1_tx, sw1_rx), (sw2_tx, sw2_rx), (sw3_tx, sw3_rx)) =
      (mpmc::null_async(), mpmc::null_async(), mpmc::null_async());
    let hw1 = spawn_8m(move || run_generic_topology_until_unpinned(cw1, sw1_rx));
    let hw2 = spawn_8m(move || run_generic_topology_until_unpinned(cw2, sw2_rx));
    let hw3 = spawn_8m(move || run_generic_topology_until_unpinned(cw3, sw3_rx));
    let tok_w1 = send_uds_init(&dw1.join("admin.sock"));
    let tok_w2 = send_uds_init(&dw2.join("admin.sock"));
    let tok_w3 = send_uds_init(&dw3.join("admin.sock"));
    for (a, tok) in [aw1, aw2, aw3].into_iter().zip([&tok_w1, &tok_w2, &tok_w3]) {
      wait_http_200(a, "/api/v1/witness/status", tok);
    }

    let uds1 = unique_dir("145_rc_uds").join("admin.sock");
    let cd1 = data_cfg(
      10,
      &dd1,
      pd1,
      DataNodeSpec {
        witness_peers: w_peers,
        kv_seeds: vec![w1, w2],
        obj_peers: Vec::new(),
        shard_count: 4,
        uds_path: Some(uds1.clone()),
      },
    );
    let ad1 = cd1.admin_listen;
    let (sd1_tx, sd1_rx) = mpmc::null_async();
    let hd1 = spawn_8m(move || run_generic_topology_until_unpinned(cd1, sd1_rx));
    let _ = send_uds_init(&uds1);
    wait_healthz(ad1);

    // Acquire shard 0 so `RpcWitnessLeaseAuthority` caches a live `RpcClient` to witness 1.
    let acq0 = shard_ctrl_rpc(pd1, M_SHARD_ACQUIRE, &ShardCtrlReq { shard_id: 0 });
    assert!(acq0.ok, "initial shard 0 acquire failed: {acq0:?}");

    // Gracefully stop witness 1 so its cached QUIC `RpcClient` transitions to closed/draining while idle.
    drop(sw1_tx);
    hw1.join().unwrap().unwrap();
    std_sleep(Duration::from_millis(200));

    // Subsequent acquire calls `RpcWitnessLeaseAuthority::get_client(0)` on the closed/draining cached client;
    // it must evict `conn_li[0]` without panicking `RefCell already borrowed` and fail over cleanly to w2/w3.
    let acq1 = shard_ctrl_rpc(pd1, M_SHARD_ACQUIRE, &ShardCtrlReq { shard_id: 1 });
    assert!(
      acq1.ok,
      "shard 1 acquire after idle witness close must succeed without RefCell panic: {acq1:?}"
    );

    drop(sd1_tx);
    drop(sw2_tx);
    drop(sw3_tx);
    hd1.join().unwrap().unwrap();
    hw2.join().unwrap().unwrap();
    hw3.join().unwrap().unwrap();
    for d in [dw1, dw2, dw3, dd1] {
      let _ = fs::remove_dir_all(d);
    }
  }
}

const IF163_LEASE_TTL_MS: u64 = 1_000;
const IF163_CLEANUP_DELAY: Duration = Duration::from_secs(2);

/// Sibling-shard lease counters observed by the IF163 delaying proxy.
#[derive(Default)]
struct If163LeaseProxyState {
  publish_cnt: u64,
  renew_ok_cnt: u64,
  expired_cnt: u64,
}

/// Witness proxy that delays shard A cleanup RPCs and counts sibling lease traffic.
#[derive(Clone)]
struct If163LeaseProxyHandler {
  upstream_addr: SocketAddr,
  upstream_ep: Rc<PlainEndpoint<PlatDriver>>,
  upstream_conn: Rc<RefCell<Option<PlainConn<PlatDriver>>>>,
  state: Rc<RefCell<If163LeaseProxyState>>,
  delay_shard: u64,
  watched_shard: u64,
  cleanup_delay: Duration,
}

#[derive(Debug, Clone, Copy)]
enum If163CtrlKind {
  Acquire(u64),
  OnDemand(u64),
  Drain(u64, u64),
}

#[derive(Debug, PartialEq, Eq)]
enum If163CtrlErr {
  Dropped,
  Reply(String),
}

/// Binds an ephemeral loopback plain endpoint with a dedicated DCID route.
fn if163_loopback_ep(id: u8) -> PlainEndpoint<PlatDriver> {
  let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
  let cfg = PlainCfg::new(DcidRoute::new(0, id));
  PlainEndpoint::bind(current_net_core(), addr, cfg).expect("ep")
}

/// Sends one shard control command and maps its reply to shard epoch or error.
async fn if163_ctrl(
  ctrl: &MAsyncTx<mpmc::Ring<NodeShardCtrlCmd>>,
  kind: If163CtrlKind,
) -> Result<u64, If163CtrlErr> {
  let (tx, rx) = mpmc::one_async();
  let cmd = match kind {
    If163CtrlKind::Acquire(shard_id) => NodeShardCtrlCmd::Acquire {
      shard_id,
      reply: tx,
    },
    If163CtrlKind::OnDemand(shard_id) => NodeShardCtrlCmd::AcquireOnDemand {
      shard_id,
      reply: tx,
    },
    If163CtrlKind::Drain(shard_id, epoch) => NodeShardCtrlCmd::Drain {
      shard_id,
      expected_owner: 2,
      expected_epoch: epoch,
      reply: tx,
    },
  };
  ctrl.send(cmd).await.map_err(|_| If163CtrlErr::Dropped)?;
  let reply = rx.recv().await.map_err(|_| If163CtrlErr::Dropped)?;
  reply.map_err(|err| If163CtrlErr::Reply(err.to_string()))
}

impl If163LeaseProxyHandler {
  async fn ensure_upstream(&self) -> RpcResult<PlainConn<PlatDriver>> {
    if let Some(conn) = self.upstream_conn.borrow().clone()
      && !conn.is_closed()
    {
      return Ok(conn);
    }
    let conn = match self.upstream_ep.connect(self.upstream_addr).await {
      Ok(conn) => conn,
      Err(err) => return Err(RpcErr::Transport(err.to_string().into())),
    };
    *self.upstream_conn.borrow_mut() = Some(conn.clone());
    Ok(conn)
  }

  /// Reports whether `first` is a shard A cleanup RPC whose reply must be delayed.
  fn delays_cleanup(&self, first: &RpcFrame) -> bool {
    let (d, p) = (self.delay_shard, &first.payload);
    match (first.service_id, first.method_id) {
      (SVC_LEASE, M_LEASE_REVOKE) => decode_msg::<LeaseRevokeReq>(p).is_ok_and(|r| r.shard == d),
      (SVC_TOPO, M_TOPO_SHARD_OP | M_TOPO_REMOVE_GRANT_AT_EPOCH) => {
        decode_msg::<WireShardOpReq>(p).is_ok_and(|r| r.remove && r.shard_id == d)
      }
      _ => false,
    }
  }

  /// Counts sibling publishes, successful renews and terminal renew failures.
  fn observe(&self, first: &RpcFrame, resp: &RpcFrame) {
    if first.service_id != SVC_LEASE {
      return;
    }
    let Ok(resp_msg) = decode_msg::<LeaseRpcResp>(&resp.payload) else {
      return;
    };
    let (w, p) = (self.watched_shard, &first.payload);
    let mut st = self.state.borrow_mut();
    match first.method_id {
      M_LEASE_PUBLISH if decode_msg::<LeasePublishReq>(p).is_ok_and(|r| r.shard == w) => {
        st.publish_cnt += 1;
      }
      M_LEASE_RENEW if decode_msg::<LeaseRenewReq>(p).is_ok_and(|r| r.shard == w) => match resp_msg
      {
        LeaseRpcResp::Grant { .. } => st.renew_ok_cnt += 1,
        LeaseRpcResp::Err(
          WireLeaseErr::LeaseExpired | WireLeaseErr::StaleEpoch { .. } | WireLeaseErr::NotFound(_),
        ) => st.expired_cnt += 1,
        _ => {}
      },
      _ => {}
    }
  }
}

impl RpcHandler<PlatDriver> for If163LeaseProxyHandler {
  async fn handle(
    &self,
    ctx: CallCtx,
    first: RpcFrame,
    mut stream: PlainStream<PlatDriver>,
  ) -> RpcResult<()> {
    let delay = self.delays_cleanup(&first);
    let conn = self.ensure_upstream().await?;
    let mut up = RpcConn::open_bidi(&conn)?;
    write_frame(&mut up, &first, true).await?;
    let resp = match select(ctx.cancelled(), read_frame(&mut up)).await {
      Either::Left(()) => return Err(RpcErr::Canceled),
      Either::Right(Ok(Some(resp))) => resp,
      Either::Right(Ok(None)) => return Err(RpcErr::Closed),
      Either::Right(Err(err)) => return Err(err),
    };
    self.observe(&first, &resp);
    if delay {
      let _ = select(ctx.cancelled(), sleep(self.cleanup_delay)).await;
    }
    write_frame(&mut stream, &resp, true).await
  }
}

#[test]
fn if163_isolated_delayed_drain_cleanup_and_ctrl_flood_preserve_sibling_renew() {
  const SHARD_A: u64 = 0;
  const SHARD_B: u64 = 1;
  const FLOOD_FLOOR: Duration = Duration::from_millis(3_600);
  const BURST_CNT: usize = 12;
  const INFLIGHT_MAX: usize = 16;
  use If163CtrlKind::{Acquire, Drain, OnDemand};
  let (dw, dd) = (unique_dir("163_iso_w"), unique_dir("163_iso_d"));
  let (pw, pd) = (free_peer_block(), free_peer_block());
  let witness_addr = peer_offset(pw, 2);

  let mut cw = base_cfg(&dw);
  cw.engine.shared.node_id = Some(1);
  cw.dir_services.lease_ttl_ms = Some(IF163_LEASE_TTL_MS);
  cw.node.enabled_role_li = vec![NodeRole::Consensus];
  cw.node.cluster_id = Some(1);
  cw.node.peer_listen = Some(pw);
  cw.node.shard_count = Some(8);
  let rw = validate_node_roles(&cw, CompiledRoleMask::current(), &[]).expect("witness roles");

  Runtime::new().expect("rt 163").block_on(Box::pin(async {
    let stop = Shutdown::new();
    let mw = KvNodeMesh::new(1, 8);
    let mut hs = Vec::new();
    let wh = boot_node_witness_with_relay(&cw, rw, 1, 0, Some(mw.witness().clone()), &stop);
    hs.push(wh.await.expect("witness 163").expect("witness handle"));
    let proxy_ep = if163_loopback_ep(61);
    let proxy_addr = proxy_ep.local_addr().expect("proxy addr");
    let proxy_state = Rc::new(RefCell::new(If163LeaseProxyState::default()));
    let proxy_handler = If163LeaseProxyHandler {
      upstream_addr: witness_addr,
      upstream_ep: Rc::new(if163_loopback_ep(62)),
      upstream_conn: Rc::new(RefCell::new(None)),
      state: Rc::clone(&proxy_state),
      delay_shard: SHARD_A,
      watched_shard: SHARD_B,
      cleanup_delay: IF163_CLEANUP_DELAY,
    };
    let (proxy_srv, proxy_stop) = (RpcServer::new(proxy_ep), stop.clone());
    hs.push(spawn_local(async move {
      let mut fut = pin!(proxy_srv.serve(proxy_handler));
      let _ = select(proxy_stop.wait(), &mut fut).await;
      Ok(())
    }));

    let mut cd = base_cfg(&dd);
    cd.engine.shared.node_id = Some(2);
    cd.engine.shared.worker_core_cnt = 1;
    cd.dir_services.lease_ttl_ms = Some(IF163_LEASE_TTL_MS);
    cd.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv];
    cd.node.peer_listen = Some(pd);
    cd.node.consensus_peer_li = vec![(1, proxy_addr)];
    cd.node.shard_count = Some(8);
    cd.node.init_shard_li = Some(Vec::new());
    let rd = validate_node_roles(&cd, CompiledRoleMask::current(), &[]).expect("data roles");
    let md = KvNodeMesh::new(1, 8);
    if let Some(dir) = cd.engine.shared.data_dir.as_deref() {
      let _ = md.plan_cache_budget_for_dir(dir);
    }
    let (od, mut hd) = boot_node_obj(&cd, rd, 0, &stop).await.expect("data obj");
    hs.append(&mut hd);
    let opts = NodeKvBootOpts {
      node_id: 2,
      core_idx: 0,
      obj: od,
      mesh: Some(md.clone()),
    };
    let kv_boot = boot_node_kv_with_mesh(&cd, rd, opts, &stop).await;
    let (_kv, mut hk) = kv_boot.expect("data kv");
    hs.append(&mut hk);

    let ctrl = md.shard_ctrl_tx();
    let ep_a = if163_ctrl(&ctrl, Acquire(SHARD_A)).await.expect("A");
    let ep_b = if163_ctrl(&ctrl, Acquire(SHARD_B)).await.expect("B");
    let w_ep = if163_loopback_ep(63);
    let w_rpc = RpcClient::new(w_ep.connect(witness_addr).await.expect("w"));
    let b_init = view_lease(&w_rpc, SHARD_B).await.expect("b init");
    assert_eq!(b_init.owner, Some(2), "b init owner");
    assert_eq!(b_init.epoch, ep_b, "b init epoch");

    // On-demand acquire requires the published grant to reach local topology first.
    let mut on_demand_ready = false;
    for _ in 0..80 {
      if if163_ctrl(&ctrl, OnDemand(SHARD_B)).await == Ok(ep_b) {
        on_demand_ready = true;
        break;
      }
      sleep(Duration::from_millis(50)).await;
    }
    assert!(on_demand_ready, "shard B on-demand acquire never succeeded");

    let drain_slot = Rc::new(RefCell::new(None::<(Result<u64, String>, Duration)>));
    let drain_go = Rc::new(Cell::new(false));
    let (slot_t, go_t, ctrl_t) = (Rc::clone(&drain_slot), Rc::clone(&drain_go), ctrl.clone());
    let drain_a = spawn_local(async move {
      let (dtx, drx) = mpmc::one_async();
      let started = Instant::now();
      let sent = ctrl_t
        .send(NodeShardCtrlCmd::Drain {
          shard_id: SHARD_A,
          expected_owner: 2,
          expected_epoch: ep_a,
          reply: dtx,
        })
        .await
        .is_ok();
      go_t.set(true);
      let res = match drx.recv().await {
        Ok(reply) => reply.map_err(|err| err.to_string()),
        Err(_) => Err(format!("drain A command dropped: sent={sent}")),
      };
      *slot_t.borrow_mut() = Some((res, started.elapsed()));
    });
    while !drain_go.get() {
      sleep(Duration::from_millis(1)).await;
    }

    let burst_kind_li = [
      Drain(SHARD_A, ep_a),
      Acquire(SHARD_B),
      OnDemand(SHARD_B),
      Drain(SHARD_B, ep_b + 1),
    ];
    let (inflight, max_inflight) = (Rc::new(Cell::new(0_usize)), Rc::new(Cell::new(0_usize)));
    let flood_start = Instant::now();
    let (mut last_seq, mut mid_seq) = (b_init.seq, 0_u64);
    let (mut dup_drain_err_cnt, mut dropped_replies) = (0_u64, 0_u64);
    loop {
      let drain_running = drain_slot.borrow().is_none();
      if !drain_running && flood_start.elapsed() >= FLOOD_FLOOR {
        break;
      }
      let mut burst = Vec::with_capacity(BURST_CNT);
      for kind in burst_kind_li.into_iter().cycle().take(BURST_CNT) {
        let (ctrl_burst, inflight_burst, max_burst) =
          (ctrl.clone(), Rc::clone(&inflight), Rc::clone(&max_inflight));
        burst.push(spawn_local(async move {
          let cur = inflight_burst.get() + 1;
          inflight_burst.set(cur);
          max_burst.set(max_burst.get().max(cur));
          let out = if163_ctrl(&ctrl_burst, kind).await;
          inflight_burst.set(inflight_burst.get().saturating_sub(1));
          (kind, out)
        }));
      }
      for h in burst {
        let (kind, out) = h.await.expect("burst task");
        let must_fail = matches!(kind, Drain(..));
        match out {
          Err(If163CtrlErr::Dropped) => dropped_replies += 1,
          Ok(ep) => {
            assert!(!must_fail, "{kind:?} must fail, got epoch {ep}");
            assert_eq!(ep, ep_b, "{kind:?} must keep sibling epoch");
          }
          Err(If163CtrlErr::Reply(err)) => {
            assert!(must_fail, "{kind:?} must succeed: {err}");
            if matches!(kind, Drain(0, _)) {
              dup_drain_err_cnt += 1;
            }
          }
        }
      }
      let view = view_lease(&w_rpc, SHARD_B).await.expect("b view mid flood");
      let seq = view.seq;
      assert_eq!(view.owner, Some(2), "sibling owner drifted");
      assert_eq!(view.epoch, ep_b, "sibling epoch drifted");
      assert!(seq >= last_seq, "sibling seq {seq} < {last_seq}");
      last_seq = seq;
      let running_now = drain_slot.borrow().is_none();
      if running_now && seq > b_init.seq {
        mid_seq = seq;
      }
      sleep(Duration::from_millis(200)).await;
    }

    let _ = drain_a.await;
    let (drain_res, drain_elapsed) = drain_slot.borrow_mut().take().expect("drain A reply");
    assert_eq!(drain_res.expect("drain A ok"), ep_a, "drain A epoch");
    let floor = Duration::from_millis(1_800);
    assert!(drain_elapsed >= floor, "early {drain_elapsed:?}");
    let b_view = view_lease(&w_rpc, SHARD_B).await.expect("final b view");
    assert_eq!(b_view.owner, Some(2), "final sibling owner");
    assert_eq!(b_view.epoch, ep_b, "final sibling epoch");
    assert!(mid_seq > b_init.seq, "mid-flood seq {mid_seq} stalled");
    let (b_seq, min_seq) = (b_view.seq, b_init.seq + 6);
    assert!(b_seq >= min_seq, "final seq {b_seq} < {min_seq}");
    {
      let st = proxy_state.borrow();
      assert_eq!(st.expired_cnt, 0, "sibling lease expired");
      assert!(st.renew_ok_cnt >= 6, "sibling renew starved");
      assert_eq!(st.publish_cnt, 1, "sibling publish count");
    }
    assert!(dup_drain_err_cnt > 0, "duplicate drain never rejected");
    assert_eq!(dropped_replies, 0, "control replies dropped");
    let peak = max_inflight.get();
    assert!(peak <= INFLIGHT_MAX, "inflight {peak}");
    stop.trigger();
    for h in hs {
      let _ = h.await;
    }
  }));
  let _ = fs::remove_dir_all(&dw);
  let _ = fs::remove_dir_all(&dd);
}

#[test]
fn if145_renew_sorts_by_earliest_expiry_and_does_not_starve_tail_shards() {
  {
    let (dw1, dw2, dw3, dd1) = (
      unique_dir("145_tail_w1"),
      unique_dir("145_tail_w2"),
      unique_dir("145_tail_w3"),
      unique_dir("145_tail_d10"),
    );
    let (pw1, pw2, pw3, pd1) = (
      free_peer_block(),
      free_peer_block(),
      free_peer_block(),
      free_peer_block(),
    );
    let (w1, w2, w3) = (
      peer_offset(pw1, 2),
      peer_offset(pw2, 2),
      peer_offset(pw3, 2),
    );
    let w_peers = vec![(1, w1), (2, w2), (3, w3)];

    let cw1 = witness_cfg(1, &dw1, pw1, w_peers.clone(), false, 16);
    let cw2 = witness_cfg(2, &dw2, pw2, w_peers.clone(), false, 16);
    let cw3 = witness_cfg(3, &dw3, pw3, w_peers.clone(), false, 16);
    let (aw1, aw2, aw3) = (cw1.admin_listen, cw2.admin_listen, cw3.admin_listen);

    let ((sw1_tx, sw1_rx), (sw2_tx, sw2_rx), (sw3_tx, sw3_rx)) =
      (mpmc::null_async(), mpmc::null_async(), mpmc::null_async());
    let hw1 = spawn_8m(move || run_generic_topology_until_unpinned(cw1, sw1_rx));
    let hw2 = spawn_8m(move || run_generic_topology_until_unpinned(cw2, sw2_rx));
    let hw3 = spawn_8m(move || run_generic_topology_until_unpinned(cw3, sw3_rx));
    let tok_w1 = send_uds_init(&dw1.join("admin.sock"));
    let tok_w2 = send_uds_init(&dw2.join("admin.sock"));
    let tok_w3 = send_uds_init(&dw3.join("admin.sock"));
    for (a, tok) in [aw1, aw2, aw3].into_iter().zip([&tok_w1, &tok_w2, &tok_w3]) {
      wait_http_200(a, "/api/v1/witness/status", tok);
    }

    let uds1 = unique_dir("145_tail_uds").join("admin.sock");
    let cd1 = data_cfg(
      10,
      &dd1,
      pd1,
      DataNodeSpec {
        witness_peers: w_peers,
        kv_seeds: vec![w1, w2],
        obj_peers: Vec::new(),
        shard_count: 16,
        uds_path: Some(uds1.clone()),
      },
    );
    let ad1 = cd1.admin_listen;
    let (sd1_tx, sd1_rx) = mpmc::null_async();
    let hd1 = spawn_8m(move || run_generic_topology_until_unpinned(cd1, sd1_rx));
    let _ = send_uds_init(&uds1);
    wait_healthz(ad1);

    for sid in 0..16_u64 {
      let acq = shard_ctrl_rpc(pd1, M_SHARD_ACQUIRE, &ShardCtrlReq { shard_id: sid });
      assert!(acq.ok, "initial shard {sid} acquire failed: {acq:?}");
    }

    // Stop primary witness 1 so remaining 2/3 quorum experiences failover while renewing all 16 shards across >1 TTL.
    drop(sw1_tx);
    hw1.join().unwrap().unwrap();
    Runtime::new()
      .expect("rt tail check")
      .block_on(Box::pin(async {
        let ep = PlainEndpoint::bind(
          current_net_core(),
          SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
          PlainCfg::new(DcidRoute::new(0, 15)),
        )
        .expect("ep");
        let rpc = RpcClient::new(ep.connect(w2).await.expect("conn w2"));
        let mut all_renewed = false;
        for _ in 0..80 {
          let mut ok = true;
          for sid in [0_u64, 7, 15] {
            let Some(v) = view_lease(&rpc, sid).await else {
              ok = false;
              break;
            };
            if v.owner != Some(10) || v.seq < 2 {
              ok = false;
              break;
            }
          }
          if ok {
            all_renewed = true;
            break;
          }
          sleep(Duration::from_millis(250)).await;
        }
        assert!(
          all_renewed,
          "tail shards failed to renew across 2/3 witness failover within 20s"
        );
        for sid in [0_u64, 7, 15] {
          let v = view_lease(&rpc, sid)
            .await
            .expect("tail shard view must remain live");
          assert_eq!(
            v.owner,
            Some(10),
            "shard {sid} owner mismatch after witness failover"
          );
          assert!(
            v.seq >= 2,
            "tail shard {sid} starved without renewal: seq={}",
            v.seq
          );
        }
      }));

    drop(sd1_tx);
    drop(sw2_tx);
    drop(sw3_tx);
    hd1.join().unwrap().unwrap();
    hw2.join().unwrap().unwrap();
    hw3.join().unwrap().unwrap();
    for d in [dw1, dw2, dw3, dd1] {
      let _ = fs::remove_dir_all(d);
    }
  }
}

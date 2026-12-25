use core::{cell::RefCell, time::Duration};
use std::{fs, net::SocketAddr, rc::Rc};

use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::TopoView;
use anydb_kv_rpc::{KvRpcClient, KvRpcHandler};
use anydb_net::Shutdown;
use anydb_spi_cluster::NodeRoleMask;
use anydb_spi_type::{Epoch, NodeId, ShardId};
use anydb_srv::server::{
  kv_adapter::NodeLocalKv,
  node_topo::{
    M_TOPO_ALLOC_INC, M_TOPO_ANNOUNCE, M_TOPO_SHARD_OP, NodePeerRpcHandler, NodeTopoCoord,
    SVC_TOPO, TopoSyncArgs, TrackedPeers, bind_client_ep_for, fetch_snapshot_from_seeds,
    spawn_topo_sync_loops,
  },
  node_witness::{WitnessRelayMesh, boot_node_witness_with_relay},
};
use hio::{select, spawn_local, time::sleep};
use hio_rpc::{CallOpts, RpcClient, RpcServer};

use super::support::{
  MockKvStore, WireAllocResp, WireSyncResp, ep_wire, free_peer_block_3, loc_w, loopback_ep,
  mk_witness_cfg, net_sock, net_str, witness_test_dir,
};

#[test]
fn if143_witness_topo_persists_across_restart_and_rejects_stale() {
  let dir = witness_test_dir("restart");
  let peer_base = free_peer_block_3();
  let w_addr = SocketAddr::new(peer_base.ip(), peer_base.port() + 2);
  let (cfg, roles) = mk_witness_cfg(&dir, peer_base);

  let inc1 = hio::Runtime::new().expect("rt1").block_on(async {
    let stop = Shutdown::new();
    let wh = boot_node_witness_with_relay(&cfg, roles, 1, 0, Some(WitnessRelayMesh::new(1)), &stop)
      .await
      .expect("boot witness 1")
      .expect("witness handle 1");
    let cli_ep = loopback_ep(8);
    let rpc = RpcClient::new(cli_ep.connect(w_addr).await.expect("connect witness 1"));
    let alloc_req = (
      11_u64,
      loc_w(),
      ep_wire("127.0.0.1:19511"),
      NodeRoleMask::DATA.raw(),
      NodeRoleMask::EMPTY.raw(),
      false,
      1_u64,
    );
    let (ok, inc1, _, _, _, err): WireAllocResp = rpc
      .unary_with_opts(
        SVC_TOPO,
        M_TOPO_ALLOC_INC,
        &alloc_req,
        CallOpts::default().with_timeout(Duration::from_secs(5)),
      )
      .await
      .expect("alloc inc 1");
    assert!(ok, "{err}");
    let ann_req = (
      11_u64,
      inc1,
      loc_w(),
      ep_wire("127.0.0.1:19511"),
      NodeRoleMask::DATA.raw(),
      NodeRoleMask::DATA.raw(),
      true,
      vec![(0_u64, 11_u64, 2_u64)],
    );
    let (st, _, sc, _, snap_bytes, ann_err): WireSyncResp = rpc
      .unary_with_opts(
        SVC_TOPO,
        M_TOPO_ANNOUNCE,
        &ann_req,
        CallOpts::default().with_timeout(Duration::from_secs(5)),
      )
      .await
      .expect("announce 1");
    assert!(st == 3 && sc == 8 && !snap_bytes.is_empty(), "{ann_err}");
    stop.trigger();
    let _ = wh.await;
    inc1
  });

  hio::Runtime::new().expect("rt2").block_on(async {
    let stop = Shutdown::new();
    let wh = boot_node_witness_with_relay(&cfg, roles, 1, 0, Some(WitnessRelayMesh::new(1)), &stop)
      .await
      .expect("boot witness 2")
      .expect("witness handle 2");
    let (sc, snap) = fetch_snapshot_from_seeds(&[w_addr], 0)
      .await
      .expect("fetch persisted topo");
    assert_eq!(sc, 8);
    assert_eq!(
      snap
        .member_li
        .iter()
        .find(|m| m.id == NodeId(11))
        .expect("persisted member 11")
        .incarnation,
      inc1
    );
    let ov0 = snap
      .shard_override_li
      .iter()
      .find(|&(s, ..)| s.0 == 0)
      .expect("persisted override");
    assert_eq!((ov0.1.owner, ov0.1.epoch), (NodeId(11), Epoch(2)));

    let cli_ep = loopback_ep(9);
    let rpc = RpcClient::new(cli_ep.connect(w_addr).await.expect("connect witness 2"));
    let alloc_req = (
      11_u64,
      loc_w(),
      ep_wire("127.0.0.1:19512"),
      NodeRoleMask::DATA.raw(),
      NodeRoleMask::EMPTY.raw(),
      false,
      1_u64,
    );
    let (ok, inc2, _, _, _, err): WireAllocResp = rpc
      .unary_with_opts(
        SVC_TOPO,
        M_TOPO_ALLOC_INC,
        &alloc_req,
        CallOpts::default().with_timeout(Duration::from_secs(5)),
      )
      .await
      .expect("alloc inc 2");
    assert!(
      ok && inc2 > inc1,
      "monotonic inc2={inc2} vs inc1={inc1}: {err}"
    );

    let stale_req = (
      11_u64,
      inc1,
      loc_w(),
      ep_wire("127.0.0.1:19511"),
      NodeRoleMask::DATA.raw(),
      NodeRoleMask::DATA.raw(),
      true,
      Vec::<(u64, u64, u64)>::new(),
    );
    let (st, _, _, _, _, err_msg): WireSyncResp = rpc
      .unary_with_opts(
        SVC_TOPO,
        M_TOPO_ANNOUNCE,
        &stale_req,
        CallOpts::default().with_timeout(Duration::from_secs(5)),
      )
      .await
      .expect("stale announce rpc");
    assert!(
      st == 0 && !err_msg.is_empty(),
      "stale incarnation after restart must fail"
    );

    stop.trigger();
    let _ = wh.await;
  });
  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn if186_local_topo_concurrently_long_polls_remote_seeds() {
  let rt = hio::Runtime::new().expect("rt");
  rt.block_on(async {
    let stop = Shutdown::new();
    let remote_coord = NodeTopoCoord::new(8);
    let _ra = remote_coord.spawn_actor(&stop).expect("spawn remote");
    let srv_ep = loopback_ep(10);
    let srv_addr = srv_ep.local_addr().expect("srv addr");
    remote_coord
      .allocate_incarnation(
        NodeId(1),
        net_sock(srv_addr),
        NodeRoleMask::DATA,
        NodeRoleMask::DATA,
        true,
      )
      .await
      .expect("add node 1");
    let (_, _, init_snap) = remote_coord.build_snapshot().await.expect("init snap");

    let srv_b_ep = loopback_ep(11);
    let srv_b_addr = srv_b_ep.local_addr().expect("srv b addr");
    let srv_b = RpcServer::new(srv_b_ep);
    let hb = NodePeerRpcHandler::new(
      KvRpcHandler::new(MockKvStore::default()),
      NodeTopoCoord::new(8),
      None,
    );
    let srv = RpcServer::new(srv_ep);
    let ha = NodePeerRpcHandler::new(
      KvRpcHandler::new(MockKvStore::default()),
      remote_coord.clone(),
      None,
    );
    let s1 = stop.clone();
    let t1 = spawn_local(async move {
      let mut f = core::pin::pin!(srv.serve(ha));
      let _ = select(s1.wait(), &mut f).await;
    });
    let s2 = stop.clone();
    let t2 = spawn_local(async move {
      let mut f = core::pin::pin!(srv_b.serve(hb));
      let _ = select(s2.wait(), &mut f).await;
    });

    let local_coord = NodeTopoCoord::new(8);
    let _la = local_coord.spawn_actor(&stop).expect("spawn local");
    local_coord.merge_snapshot(8, init_snap.clone()).await;

    let mut router = ClusterRouter::new(NodeId(1), 8, TopoView::default()).expect("router");
    let _ = router.install_snapshot(&init_snap).expect("install init");
    let client = Rc::new(
      KvRpcClient::new(router, NodeLocalKv::default(), Duration::from_secs(2), 1)
        .with_topo_refresh_queue(),
    );
    let ep = bind_client_ep_for(0, srv_addr).expect("bind cli");
    let tracked = Rc::new(RefCell::new(TrackedPeers::default()));
    let hs = spawn_topo_sync_loops(
      TopoSyncArgs {
        client: Rc::clone(&client),
        ep,
        self_node: NodeId(1),
        seed_addrs: vec![srv_addr, srv_b_addr],
        tracked,
        local_topo: Some(local_coord.clone()),
      },
      &stop,
    )
    .expect("spawn sync");

    sleep(Duration::from_millis(20)).await;
    remote_coord
      .allocate_incarnation(
        NodeId(2),
        net_sock(srv_b_addr),
        NodeRoleMask::DATA,
        NodeRoleMask::DATA,
        true,
      )
      .await
      .expect("add node 2 remotely");

    for _ in 0..40 {
      if client.has_peer(NodeId(2)) {
        break;
      }
      sleep(Duration::from_millis(15)).await;
    }
    assert!(
      client.has_peer(NodeId(2)),
      "DATA node with local_topo must promptly connect to remote node 2"
    );
    let (_, local_snap) = local_coord.snapshot().await.expect("local snap");
    assert!(
      local_snap.member_li.iter().any(|m| m.id == NodeId(2)),
      "remote update must propagate to local_topo"
    );

    stop.trigger();
    for h in hs {
      let _ = h.await;
    }
    let _ = (t1.await, t2.await);
  });
}

#[test]
fn if143_local_topo_update_no_echo_loop() {
  let rt = hio::Runtime::new().expect("rt");
  rt.block_on(async {
    let stop = Shutdown::new();
    let local_coord = NodeTopoCoord::new(8);
    let _la = local_coord.spawn_actor(&stop).expect("spawn local");
    let srv_ep = loopback_ep(12);
    let srv_addr = srv_ep.local_addr().expect("srv addr");
    local_coord
      .allocate_incarnation(
        NodeId(1),
        net_sock(srv_addr),
        NodeRoleMask::DATA,
        NodeRoleMask::DATA,
        true,
      )
      .await
      .expect("m1");
    local_coord
      .allocate_incarnation(
        NodeId(2),
        net_str("127.0.0.1:19602"),
        NodeRoleMask::DATA,
        NodeRoleMask::DATA,
        true,
      )
      .await
      .expect("m2");
    local_coord
      .upsert_shard_grant(ShardId(0), NodeId(1), Epoch(1))
      .await;
    let (_, _, init_snap) = local_coord.build_snapshot().await.expect("init snap");

    let mut router = ClusterRouter::new(NodeId(1), 8, TopoView::default()).expect("router");
    let _ = router.install_snapshot(&init_snap).expect("install init");
    let client = Rc::new(
      KvRpcClient::new(router, NodeLocalKv::default(), Duration::from_secs(2), 1)
        .with_topo_refresh_queue(),
    );
    let ep = bind_client_ep_for(0, srv_addr).expect("bind cli");
    let tracked = Rc::new(RefCell::new(TrackedPeers::default()));
    let hs = spawn_topo_sync_loops(
      TopoSyncArgs {
        client: Rc::clone(&client),
        ep,
        self_node: NodeId(1),
        seed_addrs: Vec::new(),
        tracked,
        local_topo: Some(local_coord.clone()),
      },
      &stop,
    )
    .expect("spawn sync");

    local_coord.remove_shard_grant(ShardId(0), NodeId(1)).await;
    local_coord
      .upsert_shard_grant(ShardId(0), NodeId(2), Epoch(2))
      .await;
    let (ver_after_ops, ..) = local_coord.build_snapshot().await.expect("ver after ops");

    sleep(Duration::from_millis(80)).await;
    let (ver_settled, _, settled_snap) = local_coord.build_snapshot().await.expect("ver settled");
    assert_eq!(
      ver_settled, ver_after_ops,
      "local_topo must not self-echo and bump version"
    );
    let ov0 = settled_snap
      .shard_override_li
      .iter()
      .find(|&(s, ..)| s.0 == 0)
      .expect("ov0");
    assert_eq!((ov0.1.owner, ov0.1.epoch), (NodeId(2), Epoch(2)));
    assert_eq!(client.topo_ver(), ver_settled);

    stop.trigger();
    for h in hs {
      let _ = h.await;
    }
  });
}

#[test]
fn if143_witness_joint_compact_64_slots_restart_and_commit_order() {
  let (dir_ab, dir_ba) = (witness_test_dir("ab"), witness_test_dir("ba"));
  let (pb_ab, pb_ba) = (free_peer_block_3(), free_peer_block_3());
  let (wa, wb) = (
    SocketAddr::new(pb_ab.ip(), pb_ab.port() + 2),
    SocketAddr::new(pb_ba.ip(), pb_ba.port() + 2),
  );
  let (cfg_ab, roles) = mk_witness_cfg(&dir_ab, pb_ab);
  let (cfg_ba, _) = mk_witness_cfg(&dir_ba, pb_ba);

  let snap_before_bytes = hio::Runtime::new().expect("rt_cmp").block_on(async {
    let stop = Shutdown::new();
    let h_ab =
      boot_node_witness_with_relay(&cfg_ab, roles, 1, 0, Some(WitnessRelayMesh::new(1)), &stop)
        .await
        .expect("wab")
        .expect("wab");
    let h_ba =
      boot_node_witness_with_relay(&cfg_ba, roles, 1, 0, Some(WitnessRelayMesh::new(1)), &stop)
        .await
        .expect("wba")
        .expect("wba");
    let (ep_a, ep_b) = (loopback_ep(13), loopback_ep(14));
    let (rpc_a, rpc_b) = (
      RpcClient::new(ep_a.connect(wa).await.expect("ca")),
      RpcClient::new(ep_b.connect(wb).await.expect("cb")),
    );
    let req_a = (
      1_u64,
      loc_w(),
      ep_wire("127.0.0.1:19701"),
      NodeRoleMask::DATA.raw(),
      NodeRoleMask::DATA.raw(),
      true,
      1_u64,
    );
    let req_b = (
      2_u64,
      loc_w(),
      ep_wire("127.0.0.1:19702"),
      NodeRoleMask::DATA.raw(),
      NodeRoleMask::DATA.raw(),
      true,
      1_u64,
    );
    let _: WireAllocResp = rpc_a
      .unary_with_opts(
        SVC_TOPO,
        M_TOPO_ALLOC_INC,
        &req_a,
        CallOpts::default().with_timeout(Duration::from_secs(5)),
      )
      .await
      .expect("a1");
    let _: WireAllocResp = rpc_a
      .unary_with_opts(
        SVC_TOPO,
        M_TOPO_ALLOC_INC,
        &req_b,
        CallOpts::default().with_timeout(Duration::from_secs(5)),
      )
      .await
      .expect("a2");
    let _: WireAllocResp = rpc_b
      .unary_with_opts(
        SVC_TOPO,
        M_TOPO_ALLOC_INC,
        &req_b,
        CallOpts::default().with_timeout(Duration::from_secs(5)),
      )
      .await
      .expect("b2");
    let _: WireAllocResp = rpc_b
      .unary_with_opts(
        SVC_TOPO,
        M_TOPO_ALLOC_INC,
        &req_a,
        CallOpts::default().with_timeout(Duration::from_secs(5)),
      )
      .await
      .expect("b1");
    let (_, s_ab) = fetch_snapshot_from_seeds(&[wa], 0).await.expect("sab");
    let (_, s_ba) = fetch_snapshot_from_seeds(&[wb], 0).await.expect("sba");
    assert_ne!(
      s_ab.encode(),
      s_ba.encode(),
      "opposite witness commit orders must remain distinguishable"
    );

    for ep_n in 1..=66_u64 {
      let req = (0_u64, (ep_n % 2) + 1, ep_n, false);
      let (st, _, _, _, _, err): WireSyncResp = rpc_a
        .unary_with_opts(
          SVC_TOPO,
          M_TOPO_SHARD_OP,
          &req,
          CallOpts::default().with_timeout(Duration::from_secs(5)),
        )
        .await
        .expect("shard op");
      assert_eq!(st, 3, "{err}");
    }
    let (_, snap_before) = fetch_snapshot_from_seeds(&[wa], 0)
      .await
      .expect("snap before restart");
    stop.trigger();
    let _ = (h_ab.await, h_ba.await);
    snap_before.encode()
  });

  hio::Runtime::new().expect("rt_reopen").block_on(async {
    let stop = Shutdown::new();
    let h_ab2 =
      boot_node_witness_with_relay(&cfg_ab, roles, 1, 0, Some(WitnessRelayMesh::new(1)), &stop)
        .await
        .expect("wab2")
        .expect("wab2");
    let (_, snap_after) = fetch_snapshot_from_seeds(&[wa], 0)
      .await
      .expect("snap after compacted restart");
    assert_eq!(
      snap_after.encode(),
      snap_before_bytes,
      "compacted joint snapshot must restore byte-identical TopoSnapshot"
    );
    stop.trigger();
    let _ = h_ab2.await;
  });
  let _ = (fs::remove_dir_all(&dir_ab), fs::remove_dir_all(&dir_ba));
}

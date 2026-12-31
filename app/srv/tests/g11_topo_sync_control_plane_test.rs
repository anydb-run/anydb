//! Integration tests for `G11` `node_topo_sync` control-plane `PlaneMask::CONTROL` endpoint
//! filtering, same-member backup failover, and `sync_shard_redirect_to_seeds_cached` compatibility.

#![cfg(feature = "role-kv")]

#[path = "g11_topo_sync_control_plane_test/support.rs"]
mod support;

use core::{cell::RefCell, time::Duration};
use std::{error::Error, net::SocketAddr, rc::Rc, time::Instant};

use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::TopoView;
use anydb_kv_rpc::KvRpcClient;
use anydb_net::Shutdown;
use anydb_obj_server::{ObjRpcServer, PeerObjClient};
use anydb_spi_cluster::NodeRoleMask;
use anydb_spi_type::{Locality, NodeEndpointSet, NodeId, PlaneMask};
use anydb_srv::server::{
  node_kv::{KvNodeMesh, NodeKvBootOpts, boot_node_kv_with_mesh},
  node_topo::{
    NodeShardCtrlCmd, NodeTopoCoord, TopoSyncArgs, TrackedPeers, bind_client_ep_for,
    fetch_snapshot_from_seeds, spawn_topo_sync_loops, target_for_kv_client,
  },
  obj_adapter::NodeObjStore,
};
use hio::{
  Runtime, spawn_local,
  time::{sleep, timeout},
};
use hio_chan::mpmc;
use hio_rpc::RpcClient;
use support::{
  DummyKvLocalStore, IdentMemObj, LeaseState, TIMEOUT, TempDir, TestRes, base_kv_cfg, bulk_peer,
  ep, free_peer_block, free_udp_addr, ipv6_loopback_available, server_ep, snap_with,
  spawn_witness_mock, v4_loopback, v6_loopback,
};

#[test]
fn control_plane_filters_non_control_endpoints_and_fails_over_on_dead_primary() -> TestRes {
  let runtime = Runtime::new()?;
  runtime.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let remote_coord = NodeTopoCoord::new(8);
    let remote_actor = remote_coord.spawn_actor(&stop)?;
    let leases = Rc::new(RefCell::new(LeaseState::default()));

    let dead_ctrl = free_udp_addr(v4_loopback().ip())?;
    let (data_only_addr, data_stats, data_h) = spawn_witness_mock(
      remote_coord.clone(),
      8,
      Rc::clone(&leases),
      v4_loopback(),
      10,
      &stop,
    )
    .await?;
    data_stats.borrow_mut().reject_all_topo = true;
    let (bulk_only_addr, bulk_stats, bulk_h) = spawn_witness_mock(
      remote_coord.clone(),
      8,
      Rc::clone(&leases),
      v4_loopback(),
      11,
      &stop,
    )
    .await?;
    bulk_stats.borrow_mut().reject_all_topo = true;
    let (live_ctrl, live_stats, live_h) = spawn_witness_mock(
      remote_coord.clone(),
      8,
      Rc::clone(&leases),
      v4_loopback(),
      12,
      &stop,
    )
    .await?;

    // Member 1 exposes dead primary CONTROL, higher-weight DATA/BULK endpoints, and backup CONTROL.
    let witness_eps = NodeEndpointSet::new([
      ep(dead_ctrl, PlaneMask::CONTROL, 0, 300)?,
      ep(data_only_addr, PlaneMask::DATA, 1, 500)?,
      ep(bulk_only_addr, PlaneMask::BULK, 2, 500)?,
      ep(live_ctrl, PlaneMask::CONTROL, 3, 100)?,
    ])?;
    let _inc1 = remote_coord
      .allocate_incarnation(
        NodeId(1),
        (Locality::default(), witness_eps),
        NodeRoleMask::WITNESS,
        NodeRoleMask::WITNESS,
        true,
      )
      .await?;

    let self_data = free_udp_addr(v4_loopback().ip())?;
    let _inc2 = remote_coord
      .allocate_incarnation(
        NodeId(2),
        (
          Locality::default(),
          NodeEndpointSet::single(ep(self_data, PlaneMask::ALL, 0, 100)?)?,
        ),
        NodeRoleMask::DATA,
        NodeRoleMask::DATA,
        true,
      )
      .await?;
    let (_, init_snap) = remote_coord.snapshot().await?;

    let local_coord = NodeTopoCoord::new(8);
    let local_actor = local_coord.spawn_actor(&stop)?;
    local_coord.merge_snapshot(8, init_snap.clone()).await;

    let mut router = ClusterRouter::new(NodeId(2), 8, TopoView::default())?;
    let _ = router.install_snapshot(&init_snap)?;
    let client = Rc::new(
      KvRpcClient::new(router, DummyKvLocalStore, Duration::from_secs(2), 1)
        .with_topo_refresh_queue(),
    );
    let cli_ep = bind_client_ep_for(0, target_for_kv_client(&init_snap, &[dead_ctrl], None))?;
    let tracked = Rc::new(RefCell::new(TrackedPeers::default()));
    let sync_handles = spawn_topo_sync_loops(
      TopoSyncArgs {
        client: Rc::clone(&client),
        ep: cli_ep,
        self_node: NodeId(2),
        seed_addrs: vec![dead_ctrl],
        tracked,
        local_topo: Some(local_coord.clone()),
      },
      &stop,
    )?;

    // Remote topology advance must fail over to `live_ctrl` while ignoring `DATA`/`BULK` endpoints.
    let node3_addr = free_udp_addr(v4_loopback().ip())?;
    let _inc3 = remote_coord
      .allocate_incarnation(
        NodeId(3),
        (
          Locality::default(),
          NodeEndpointSet::single(ep(node3_addr, PlaneMask::DATA, 0, 100)?)?,
        ),
        NodeRoleMask::DATA,
        NodeRoleMask::DATA,
        true,
      )
      .await?;

    let dl = Instant::now() + TIMEOUT;
    loop {
      let (_, snap) = local_coord.snapshot().await?;
      let got_member3 = snap.member_li.iter().any(|m| m.id == NodeId(3));
      let hb_ok = live_stats.borrow().hb_hits >= 1;
      if got_member3 && hb_ok {
        break;
      }
      assert!(
        Instant::now() < dl,
        "timed out waiting for control-plane failover (member3={got_member3}, hb_hits={})",
        live_stats.borrow().hb_hits
      );
      sleep(Duration::from_millis(20)).await;
    }

    assert_eq!(
      data_stats.borrow().topo_hits,
      0,
      "PlaneMask::DATA endpoint must never receive control-plane RPCs"
    );
    assert_eq!(data_stats.borrow().shard_op_hits, 0);
    assert_eq!(
      bulk_stats.borrow().topo_hits,
      0,
      "PlaneMask::BULK endpoint must never receive control-plane RPCs"
    );
    assert!(live_stats.borrow().poll_hits >= 1);
    assert!(live_stats.borrow().hb_hits >= 1);

    stop.trigger();
    for h in sync_handles {
      let _ = timeout(TIMEOUT, h).await;
    }
    for h in [live_h, bulk_h, data_h, local_actor, remote_actor] {
      let _ = timeout(TIMEOUT, h).await;
    }
    Ok::<(), Box<dyn Error>>(())
  }))
}

#[test]
fn control_plane_midflight_failover_and_update_endpoints_cross_family() -> TestRes {
  let runtime = Runtime::new()?;
  runtime.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let stop_a = Shutdown::new();
    let stop_b = Shutdown::new();
    let remote_coord = NodeTopoCoord::new(8);
    let remote_actor = remote_coord.spawn_actor(&stop)?;
    let leases = Rc::new(RefCell::new(LeaseState::default()));

    let (ctrl_a, stats_a, h_a) = spawn_witness_mock(
      remote_coord.clone(),
      8,
      Rc::clone(&leases),
      v4_loopback(),
      20,
      &stop_a,
    )
    .await?;
    let (ctrl_b, stats_b, h_b) = spawn_witness_mock(
      remote_coord.clone(),
      8,
      Rc::clone(&leases),
      v4_loopback(),
      21,
      &stop_b,
    )
    .await?;
    let alt_bind = if ipv6_loopback_available() {
      v6_loopback()
    } else {
      v4_loopback()
    };
    let (ctrl_c, stats_c, h_c) = spawn_witness_mock(
      remote_coord.clone(),
      8,
      Rc::clone(&leases),
      alt_bind,
      22,
      &stop,
    )
    .await?;

    let ep_set_ab = NodeEndpointSet::new([
      ep(ctrl_a, PlaneMask::CONTROL, 0, 200)?,
      ep(ctrl_b, PlaneMask::CONTROL, 1, 100)?,
    ])?;
    let inc1 = remote_coord
      .allocate_incarnation(
        NodeId(1),
        (Locality::default(), ep_set_ab),
        NodeRoleMask::WITNESS,
        NodeRoleMask::WITNESS,
        true,
      )
      .await?;

    let self_data = free_udp_addr(v4_loopback().ip())?;
    let _inc2 = remote_coord
      .allocate_incarnation(
        NodeId(2),
        (
          Locality::default(),
          NodeEndpointSet::single(ep(self_data, PlaneMask::ALL, 0, 100)?)?,
        ),
        NodeRoleMask::DATA,
        NodeRoleMask::DATA,
        true,
      )
      .await?;
    let (_, init_snap) = remote_coord.snapshot().await?;

    let local_coord = NodeTopoCoord::new(8);
    let local_actor = local_coord.spawn_actor(&stop)?;
    local_coord.merge_snapshot(8, init_snap.clone()).await;

    let mut router = ClusterRouter::new(NodeId(2), 8, TopoView::default())?;
    let _ = router.install_snapshot(&init_snap)?;
    let client = Rc::new(
      KvRpcClient::new(router, DummyKvLocalStore, Duration::from_secs(2), 1)
        .with_topo_refresh_queue(),
    );
    let cli_ep = bind_client_ep_for(0, ctrl_a)?;
    let tracked = Rc::new(RefCell::new(TrackedPeers::default()));
    let sync_handles = spawn_topo_sync_loops(
      TopoSyncArgs {
        client: Rc::clone(&client),
        ep: cli_ep,
        self_node: NodeId(2),
        seed_addrs: vec![ctrl_a],
        tracked,
        local_topo: Some(local_coord.clone()),
      },
      &stop,
    )?;

    // Wait for `ctrl_a` to receive at least one heartbeat before tearing it down.
    let dl_a = Instant::now() + TIMEOUT;
    while stats_a.borrow().hb_hits == 0 {
      assert!(Instant::now() < dl_a, "timed out waiting for ctrl_a hb");
      sleep(Duration::from_millis(15)).await;
    }

    // Drain primary `ctrl_a`; control plane must fail over mid-flight to `ctrl_b`.
    stop_a.trigger();
    let _ = timeout(TIMEOUT, h_a).await;
    let node3_addr = free_udp_addr(v4_loopback().ip())?;
    let _ = remote_coord
      .allocate_incarnation(
        NodeId(3),
        (
          Locality::default(),
          NodeEndpointSet::single(ep(node3_addr, PlaneMask::DATA, 0, 100)?)?,
        ),
        NodeRoleMask::DATA,
        NodeRoleMask::DATA,
        true,
      )
      .await?;

    let dl_b = Instant::now() + TIMEOUT;
    loop {
      let (_, snap) = local_coord.snapshot().await?;
      if snap.member_li.iter().any(|m| m.id == NodeId(3)) && stats_b.borrow().hb_hits >= 1 {
        break;
      }
      assert!(
        Instant::now() < dl_b,
        "timed out waiting for mid-flight failover to ctrl_b"
      );
      sleep(Duration::from_millis(20)).await;
    }

    // Replace member 1 endpoints with `ctrl_c` (cross-family IPv6 when available) and stop `ctrl_b`.
    let (_, cur_snap) = remote_coord.snapshot().await?;
    assert!(
      remote_coord
        .update_member_endpoints(
          NodeId(1),
          inc1,
          NodeEndpointSet::single(ep(ctrl_c, PlaneMask::CONTROL, 2, 300)?)?,
          cur_snap.ver,
        )
        .await?
    );
    let dl_sync = Instant::now() + TIMEOUT;
    while client.topo_ver() <= cur_snap.ver.0 {
      assert!(
        Instant::now() < dl_sync,
        "timed out waiting for UpdateEndpoints propagation"
      );
      sleep(Duration::from_millis(15)).await;
    }

    stop_b.trigger();
    let _ = timeout(TIMEOUT, h_b).await;
    let node4_addr = free_udp_addr(v4_loopback().ip())?;
    let _ = remote_coord
      .allocate_incarnation(
        NodeId(4),
        (
          Locality::default(),
          NodeEndpointSet::single(ep(node4_addr, PlaneMask::DATA, 0, 100)?)?,
        ),
        NodeRoleMask::DATA,
        NodeRoleMask::DATA,
        true,
      )
      .await?;

    let dl_c = Instant::now() + TIMEOUT;
    loop {
      let (_, snap) = local_coord.snapshot().await?;
      if snap.member_li.iter().any(|m| m.id == NodeId(4)) && stats_c.borrow().hb_hits >= 1 {
        break;
      }
      assert!(
        Instant::now() < dl_c,
        "timed out waiting for failover to updated ctrl_c"
      );
      sleep(Duration::from_millis(20)).await;
    }

    stop.trigger();
    for h in sync_handles {
      let _ = timeout(TIMEOUT, h).await;
    }
    for h in [h_c, local_actor, remote_actor] {
      let _ = timeout(TIMEOUT, h).await;
    }
    Ok::<(), Box<dyn Error>>(())
  }))
}

#[test]
fn control_plane_port_offset_2_and_target_for_kv_client_compat() -> TestRes {
  let runtime = Runtime::new()?;
  runtime.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let remote_coord = NodeTopoCoord::new(8);
    let remote_actor = remote_coord.spawn_actor(&stop)?;
    let leases = Rc::new(RefCell::new(LeaseState::default()));

    let dead_base = free_peer_block(v4_loopback().ip())?;
    let dead_witness = SocketAddr::new(dead_base.ip(), dead_base.port() + 2);
    let live_base = free_peer_block(v4_loopback().ip())?;
    let live_witness = SocketAddr::new(live_base.ip(), live_base.port() + 2);
    let data_only_base = free_peer_block(v4_loopback().ip())?;
    let data_only_witness = SocketAddr::new(data_only_base.ip(), data_only_base.port() + 2);

    let (_w_addr, live_stats, live_h) = spawn_witness_mock(
      remote_coord.clone(),
      8,
      Rc::clone(&leases),
      live_witness,
      30,
      &stop,
    )
    .await?;
    let (_d_addr, data_stats, data_h) = spawn_witness_mock(
      remote_coord.clone(),
      8,
      Rc::clone(&leases),
      data_only_witness,
      31,
      &stop,
    )
    .await?;
    data_stats.borrow_mut().reject_all_topo = true;

    // Co-located member advertises base `peer_listen` (`PlaneMask::ALL`), while `seed_addrs`
    // uses `base + 2` (`dead_witness`). `DATA`-only endpoint must remain ignored on `+2`.
    let m1_eps = NodeEndpointSet::new([
      ep(dead_base, PlaneMask::ALL, 0, 300)?,
      ep(data_only_base, PlaneMask::DATA, 1, 500)?,
      ep(live_base, PlaneMask::ALL, 2, 100)?,
    ])?;
    let _ = remote_coord
      .allocate_incarnation(
        NodeId(1),
        (Locality::default(), m1_eps.clone()),
        NodeRoleMask::DATA | NodeRoleMask::WITNESS,
        NodeRoleMask::DATA | NodeRoleMask::WITNESS,
        true,
      )
      .await?;

    let self_data = free_udp_addr(v4_loopback().ip())?;
    let _ = remote_coord
      .allocate_incarnation(
        NodeId(2),
        (
          Locality::default(),
          NodeEndpointSet::single(ep(self_data, PlaneMask::ALL, 0, 100)?)?,
        ),
        NodeRoleMask::DATA,
        NodeRoleMask::DATA,
        true,
      )
      .await?;
    let (_, init_snap) = remote_coord.snapshot().await?;

    // Verify `target_for_kv_client` resolves active `DATA` address instead of `CONTROL` seed.
    let kv_target = target_for_kv_client(&init_snap, &[dead_witness], None);
    let m1_primary_data = m1_eps
      .primary_for_plane(PlaneMask::DATA)
      .map(|e| e.addr)
      .ok_or("missing primary DATA addr")?;
    assert_eq!(kv_target, m1_primary_data);
    assert_ne!(kv_target, dead_witness);

    // Also verify `target_for_kv_client` falls back to seed when snapshot has zero members.
    let empty_snap = snap_with(1, Vec::new());
    assert_eq!(
      target_for_kv_client(&empty_snap, &[dead_witness], None),
      dead_witness
    );

    let local_coord = NodeTopoCoord::new(8);
    let local_actor = local_coord.spawn_actor(&stop)?;
    local_coord.merge_snapshot(8, init_snap.clone()).await;

    let mut router = ClusterRouter::new(NodeId(2), 8, TopoView::default())?;
    let _ = router.install_snapshot(&init_snap)?;
    let client = Rc::new(
      KvRpcClient::new(router, DummyKvLocalStore, Duration::from_secs(2), 1)
        .with_topo_refresh_queue(),
    );
    let cli_ep = bind_client_ep_for(0, kv_target)?;
    let tracked = Rc::new(RefCell::new(TrackedPeers::default()));
    let sync_handles = spawn_topo_sync_loops(
      TopoSyncArgs {
        client: Rc::clone(&client),
        ep: cli_ep,
        self_node: NodeId(2),
        seed_addrs: vec![dead_witness],
        tracked,
        local_topo: Some(local_coord.clone()),
      },
      &stop,
    )?;

    // Wait for the seed pool to resolve the `+2` CONTROL endpoints of member 1 before
    // allocating member 3, so the failover path is established first.
    let dl_ready = Instant::now() + TIMEOUT;
    loop {
      let polled = live_stats.borrow().poll_hits >= 1;
      if polled {
        break;
      }
      assert!(
        Instant::now() < dl_ready,
        "timed out waiting for +2 witness control poll"
      );
      sleep(Duration::from_millis(10)).await;
    }

    let m3_addr = free_udp_addr(v4_loopback().ip())?;
    let _ = remote_coord
      .allocate_incarnation(
        NodeId(3),
        (
          Locality::default(),
          NodeEndpointSet::single(ep(m3_addr, PlaneMask::DATA, 0, 100)?)?,
        ),
        NodeRoleMask::DATA,
        NodeRoleMask::DATA,
        true,
      )
      .await?;

    let dl = Instant::now() + TIMEOUT;
    loop {
      let (_, snap) = local_coord.snapshot().await?;
      if snap.member_li.iter().any(|m| m.id == NodeId(3)) && live_stats.borrow().hb_hits >= 1 {
        break;
      }
      assert!(
        Instant::now() < dl,
        "timed out waiting for +2 witness control failover"
      );
      sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(data_stats.borrow().topo_hits, 0);

    stop.trigger();
    for h in sync_handles {
      let _ = timeout(TIMEOUT, h).await;
    }
    for h in [live_h, data_h, local_actor, remote_actor] {
      let _ = timeout(TIMEOUT, h).await;
    }
    Ok::<(), Box<dyn Error>>(())
  }))
}

#[test]
fn sync_shard_redirect_to_seeds_cached_compat_and_failover() -> TestRes {
  let dir = TempDir::new("redirect-compat")?;
  let runtime = Runtime::new()?;
  runtime.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let stop_w1 = Shutdown::new();
    let witness_coord = NodeTopoCoord::new(4);
    let witness_actor = witness_coord.spawn_actor(&stop)?;
    let leases = Rc::new(RefCell::new(LeaseState::default()));

    let (w1_addr, w1_stats, w1_h) = spawn_witness_mock(
      witness_coord.clone(),
      4,
      Rc::clone(&leases),
      v4_loopback(),
      40,
      &stop_w1,
    )
    .await?;
    let (w2_addr, w2_stats, w2_h) = spawn_witness_mock(
      witness_coord.clone(),
      4,
      Rc::clone(&leases),
      v4_loopback(),
      41,
      &stop,
    )
    .await?;

    // Register witness member 10 with `[w1_addr, w2_addr]` (`PlaneMask::CONTROL`) and peer 2 (`DATA`).
    let _ = witness_coord
      .allocate_incarnation(
        NodeId(10),
        (
          Locality::default(),
          NodeEndpointSet::new([
            ep(w1_addr, PlaneMask::CONTROL, 0, 200)?,
            ep(w2_addr, PlaneMask::CONTROL, 1, 100)?,
          ])?,
        ),
        NodeRoleMask::WITNESS,
        NodeRoleMask::WITNESS,
        true,
      )
      .await?;
    let peer2_addr = free_udp_addr(v4_loopback().ip())?;
    let _ = witness_coord
      .allocate_incarnation(
        NodeId(2),
        (
          Locality::default(),
          NodeEndpointSet::single(ep(peer2_addr, PlaneMask::ALL, 0, 100)?)?,
        ),
        NodeRoleMask::DATA,
        NodeRoleMask::DATA,
        true,
      )
      .await?;

    // Remote object store backing node 1 KV boot.
    let obj_ep = server_ep(v4_loopback(), 42)?;
    let obj_addr = obj_ep.local_addr()?;
    let obj_srv = ObjRpcServer::new(obj_ep, IdentMemObj::new([9_u8; 16]));
    let obj_stop = stop.clone();
    let obj_h = spawn_local(async move {
      let _ = hio::select(obj_stop.wait(), obj_srv.serve()).await;
    });
    let cli_obj_ep = server_ep(v4_loopback(), 43)?;
    let obj_conn = cli_obj_ep.connect(obj_addr).await?;
    let obj_client: PeerObjClient<_> = bulk_peer(RpcClient::new(obj_conn), 0, TIMEOUT);

    let kv_peer_base = free_peer_block(v4_loopback().ip())?;
    let (cfg, roles) = base_kv_cfg(dir.path(), 1, kv_peer_base, vec![(10, w1_addr)], obj_addr)?;
    let mesh = KvNodeMesh::new(1, 4);
    if let Some(dir) = cfg.engine.shared.data_dir.as_deref() {
      let _ = mesh.plan_cache_budget_for_dir(dir);
    }
    let (_kv_backend, kv_handles) = boot_node_kv_with_mesh(
      &cfg,
      roles,
      NodeKvBootOpts {
        node_id: 1,
        core_idx: 0,
        obj: Some(NodeObjStore::Remote(Rc::new(obj_client))),
        mesh: Some(mesh.clone()),
      },
      &stop,
    )
    .await?;

    // Acquire shard 0 on node 1 while `w1_addr` is live so `run_grant_sync` observes witness snapshot.
    let ctrl = mesh.shard_ctrl_tx();
    let (acq_tx, acq_rx) = mpmc::one_async();
    ctrl
      .send(NodeShardCtrlCmd::Acquire {
        shard_id: 0,
        reply: acq_tx,
      })
      .await
      .map_err(|_| "send Acquire failed")?;
    let epoch = timeout(TIMEOUT, acq_rx.recv())
      .await?
      .map_err(|_| "Acquire reply lost")??;
    let dl_grant = Instant::now() + TIMEOUT;
    loop {
      let (_, snap) = witness_coord.snapshot().await?;
      if snap
        .shard_override_li
        .iter()
        .any(|(s, ov, _)| s.0 == 0 && ov.owner == NodeId(1) && ov.epoch.0 == epoch)
      {
        break;
      }
      assert!(
        Instant::now() < dl_grant,
        "timed out waiting for initial shard grant sync"
      );
      sleep(Duration::from_millis(15)).await;
    }

    // Inject transport drop for `M_TOPO_REDIRECT_GRANT` on `w1_addr` while keeping only
    // `w1_addr` in `consensus_peer_li`; `sync_shard_redirect_to_seeds_cached` must fail over
    // via `MemberInfo.endpoint_li` (`PlaneMask::CONTROL`) to `w2_addr`.
    w1_stats.borrow_mut().drop_redirect = true;

    let (drain_tx, drain_rx) = mpmc::one_async();
    ctrl
      .send(NodeShardCtrlCmd::DrainTo {
        shard_id: 0,
        expected_owner: 1,
        expected_epoch: epoch,
        target_owner: Some(2),
        reply: drain_tx,
      })
      .await
      .map_err(|_| "send DrainTo failed")?;
    let drained_epoch = timeout(TIMEOUT, drain_rx.recv())
      .await?
      .map_err(|_| "DrainTo reply lost")??;
    assert_eq!(drained_epoch, epoch);

    let (_, final_snap) = fetch_snapshot_from_seeds(&[w2_addr], 0).await?;
    let ov = final_snap
      .shard_override_li
      .iter()
      .find(|(s, ..)| s.0 == 0)
      .ok_or("missing redirected shard 0 override")?;
    assert_eq!(ov.1.owner, NodeId(2));
    assert_eq!(ov.1.epoch.0, epoch);
    assert!(
      w2_stats
        .borrow()
        .redirect_reqs
        .iter()
        .any(|r| r.shard_id == 0 && r.owner == 1 && r.epoch == epoch && r.target_owner == 2),
      "backup CONTROL endpoint w2_addr must receive M_TOPO_REDIRECT_GRANT"
    );

    stop_w1.trigger();
    let _ = timeout(TIMEOUT, w1_h).await;
    stop.trigger();
    for h in kv_handles {
      let _ = timeout(TIMEOUT, h).await;
    }
    let _ = timeout(TIMEOUT, obj_h).await;
    let _ = timeout(TIMEOUT, w2_h).await;
    let _ = timeout(TIMEOUT, witness_actor).await;
    Ok::<(), Box<dyn Error>>(())
  }))
}

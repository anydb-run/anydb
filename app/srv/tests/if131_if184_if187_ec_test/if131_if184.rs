use core::time::Duration;
use std::{
  collections::BTreeSet,
  fs,
  io::ErrorKind,
  net::{SocketAddr, TcpListener, UdpSocket},
  sync::{Arc, Mutex, mpsc},
  thread::{self, sleep as std_sleep},
  time::Instant,
};

use anydb_net::Shutdown;
use anydb_obj_server::PeerObjClient;
use anydb_spi_obj::{DeleteCond, ListPageReq, ObjErr, ObjKey, ObjStore, PutCond};
use anydb_srv::{
  role::{CompiledRoleMask, NodeRole, NvmeDeviceCfg, ResolvedRoles, validate_node_roles},
  server::node::boot_node_obj,
};
use hio::{PlatDriver, Runtime, rt::run_each_unpinned_with};
use hio_chan::mpmc;
use hio_rpc::RpcClient;

use crate::common::{
  ClusterPorts, NodePortHandoff, NodePorts, assert_tcp_released, base_obj_cfg, bind_client_ep,
  bulk_peer, connect_pool_cli, is_healthz_ready, make_3node_ec_cfgs, obj_addr,
  read_replicated_layout, spawn_node_with_handoff, unique_dir, wait_all_ready,
};

#[test]
fn if184_three_node_ec_cold_start_simultaneous_and_staggered() {
  // Part A: Simultaneous cold start of 3 empty-dir nodes (each 2 drives, 3+3 EC).
  let d1 = unique_dir("if184_sim1");
  let d2 = unique_dir("if184_sim2");
  let d3 = unique_dir("if184_sim3");
  let mut ports = ClusterPorts::<3>::alloc();
  let cfgs = make_3node_ec_cfgs([&d1, &d2, &d3], ports.peer_li, ports.admin_li, 3, 3);

  let (tx1, h1) = spawn_node_with_handoff(cfgs[0].clone(), ports.take_handoff(0));
  let (tx2, h2) = spawn_node_with_handoff(cfgs[1].clone(), ports.take_handoff(1));
  let (tx3, h3) = spawn_node_with_handoff(cfgs[2].clone(), ports.take_handoff(2));

  assert!(
    wait_all_ready(&ports.admin_li),
    "3 simultaneous EC nodes must reach readiness within deadline"
  );

  // Exercise remote business pool write on node 1 and verify EC shards landed across peer drives.
  Runtime::new().expect("rt cli").block_on(Box::pin(async {
    let ep = bind_client_ep(9);
    let pool_cli = connect_pool_cli(&ep, ports.peer_li[0]).await;
    let k = ObjKey::parse("if184/cold-start-key").expect("key");
    let payload = vec![0x5A_u8; 4096];
    pool_cli
      .put(&k, &payload, PutCond::if_absent())
      .await
      .expect("put via pool");
    assert_eq!(pool_cli.get(&k).await.expect("get via pool").data, payload);

    // Check node 2 and node 3 physical drives contain shards under pool 1 set 1 (`p00`).
    for &p in &[ports.peer_li[1], ports.peer_li[2]] {
      let c = ep.connect(obj_addr(p)).await.expect("connect peer");
      let d0: PeerObjClient<PlatDriver> = bulk_peer(RpcClient::new(c), 0, Duration::from_secs(3));
      let page = d0
        .list_page(&ListPageReq::prefix("p00", 16))
        .await
        .expect("list shards");
      assert!(
        !page.item_li.is_empty(),
        "peer {p} drive 0 must hold EC shard"
      );
    }
  }));

  drop((tx1, tx2, tx3));
  h1.join().unwrap().unwrap();
  h2.join().unwrap().unwrap();
  h3.join().unwrap().unwrap();

  let layout_a = read_replicated_layout([&d1, &d2, &d3]);
  assert_eq!((layout_a.ec_k, layout_a.ec_m), (3, 3));
  assert_eq!(layout_a.slots.len(), 6);
  for d in [d1, d2, d3] {
    let _ = fs::remove_dir_all(&d);
  }

  // Part B: Staggered cold start (nodes 1 & 2 start first, node 3 starts 600ms later).
  let s1 = unique_dir("if184_stg1");
  let s2 = unique_dir("if184_stg2");
  let s3 = unique_dir("if184_stg3");
  let mut sports = ClusterPorts::<3>::alloc();
  let scfgs = make_3node_ec_cfgs([&s1, &s2, &s3], sports.peer_li, sports.admin_li, 3, 3);

  let (stx1, sh1) = spawn_node_with_handoff(scfgs[0].clone(), sports.take_handoff(0));
  let (stx2, sh2) = spawn_node_with_handoff(scfgs[1].clone(), sports.take_handoff(1));

  std_sleep(Duration::from_millis(600));
  let ready_before_3 = sports
    .admin_li
    .iter()
    .filter(|&&a| is_healthz_ready(a))
    .count();
  assert_eq!(
    ready_before_3, 0,
    "business readiness count must remain 0 before 3rd node starts"
  );

  let (stx3, sh3) = spawn_node_with_handoff(scfgs[2].clone(), sports.take_handoff(2));
  assert!(
    wait_all_ready(&sports.admin_li),
    "3 staggered EC nodes must become ready after 3rd node joins"
  );
  drop((stx1, stx2, stx3));
  sh1.join().unwrap().unwrap();
  sh2.join().unwrap().unwrap();
  sh3.join().unwrap().unwrap();

  let layout_b = read_replicated_layout([&s1, &s2, &s3]);
  assert_eq!((layout_b.ec_k, layout_b.ec_m), (3, 3));
  assert_eq!(layout_b.slots.len(), 6);
  for d in [s1, s2, s3] {
    let _ = fs::remove_dir_all(&d);
  }
}

#[test]
fn if184_missing_peer_fails_bounded_and_stop_mid_connect_releases_ports() {
  // Part A: Missing 3rd node must keep readiness=0 and exit with error within bounded timeout.
  let d1 = unique_dir("if184_miss1");
  let d2 = unique_dir("if184_miss2");
  let d3 = unique_dir("if184_miss3");
  let mut nodes = ClusterPorts::<3>::alloc();
  let cfgs = make_3node_ec_cfgs([&d1, &d2, &d3], nodes.peer_li, nodes.admin_li, 3, 3);

  let start = Instant::now();
  let (_tx1, h1) = spawn_node_with_handoff(cfgs[0].clone(), nodes.take_handoff(0));
  let (_tx2, h2) = spawn_node_with_handoff(cfgs[1].clone(), nodes.take_handoff(1));
  // The 3rd node never starts, so the test keeps its admin and object RPC sockets
  // occupied: the two live nodes must fail against a silent peer, not a free port.
  let mut missing = nodes.take_handoff(2);
  let _missing_admin = missing.take_admin_listener();
  let _missing_obj = missing.into_occupied_obj_socket();

  while !h1.is_finished() || !h2.is_finished() {
    assert!(
      !is_healthz_ready(nodes.admin_li[0]) && !is_healthz_ready(nodes.admin_li[1]),
      "must never mark ready with missing peer"
    );
    assert!(
      start.elapsed() < Duration::from_secs(34),
      "missing peer startup must fail within bounded deadline"
    );
    std_sleep(Duration::from_millis(50));
  }
  let err1 = h1
    .join()
    .unwrap()
    .expect_err("node 1 must fail with missing 3rd peer");
  let err2 = h2
    .join()
    .unwrap()
    .expect_err("node 2 must fail with missing 3rd peer");
  assert!(
    err1.to_string().contains("obj peer"),
    "unexpected node 1 missing-peer error: {err1}"
  );
  assert!(
    err2.to_string().contains("obj peer"),
    "unexpected node 2 missing-peer error: {err2}"
  );

  // Ports must be released immediately after failed startup.
  let rebind_obj1 = UdpSocket::bind(obj_addr(nodes.peer_li[0])).expect("rebind obj1 after timeout");
  let rebind_obj2 = UdpSocket::bind(obj_addr(nodes.peer_li[1])).expect("rebind obj2 after timeout");
  drop((rebind_obj1, rebind_obj2));

  // Part B: Stop mid-connect cancels promptly and allows immediate rebind of all ports.
  let d_abort = unique_dir("if184_miss_abort");
  let c1_abort = make_3node_ec_cfgs([&d_abort, &d2, &d3], nodes.peer_li, nodes.admin_li, 3, 3)
    .into_iter()
    .next()
    .unwrap();
  // Rebind node 1's ports after the previous join so no restart window is unowned.
  nodes.rebind_handoff(0);
  let (tx_abort, h_abort) = spawn_node_with_handoff(c1_abort, nodes.take_handoff(0));
  std_sleep(Duration::from_millis(200));
  let abort_t0 = Instant::now();
  drop(tx_abort);
  let abort_err = h_abort
    .join()
    .expect("mid-connect stop thread must join without panic")
    .expect_err("mid-connect stop must abort startup while peers are missing");
  assert!(
    abort_err.to_string().contains("aborted on stop"),
    "mid-connect stop must surface the stop abort, got: {abort_err}"
  );
  let stop_elapsed = abort_t0.elapsed();
  assert!(
    stop_elapsed < Duration::from_secs(2),
    "stop mid-connect took {stop_elapsed:?}"
  );

  let rebind_udp = UdpSocket::bind(obj_addr(nodes.peer_li[0]))
    .expect("immediate UDP rebind after mid-connect stop");
  drop(rebind_udp);
  assert_tcp_released(nodes.admin_li[0]);
  for d in [d1, d2, d3, d_abort] {
    let _ = fs::remove_dir_all(&d);
  }
}

#[test]
fn if131_cross_core_and_remote_share_same_ec_pool_and_tolerate_one_drive_loss() {
  let dir = unique_dir("if131_pool");
  let mut ports = NodePorts::alloc(false);
  let peer_base = ports.peer;
  let mut cfg = base_obj_cfg(&dir);
  cfg.engine.shared.worker_core_cnt = 2;
  cfg.node.peer_listen = Some(peer_base);
  cfg.node.nvme_li = vec![
    NvmeDeviceCfg {
      path: dir.join("d0"),
      io_budget_cost: 2048,
      ec_k: 2,
      ec_m: 1,
    },
    NvmeDeviceCfg {
      path: dir.join("d1"),
      io_budget_cost: 2048,
      ec_k: 2,
      ec_m: 1,
    },
    NvmeDeviceCfg {
      path: dir.join("d2"),
      io_budget_cost: 2048,
      ec_k: 2,
      ec_m: 1,
    },
  ];
  for d in &cfg.node.nvme_li {
    fs::create_dir_all(&d.path).expect("create drive dir");
  }
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[]).expect("roles");

  let mut rem_cfg = base_obj_cfg(&dir);
  rem_cfg.engine.shared.data_dir = None;
  rem_cfg.node.enabled_role_li = vec![NodeRole::Compact];
  rem_cfg.node.kv_peer_li = vec![peer_base];
  rem_cfg.node.obj_peer_li = vec![obj_addr(peer_base)];
  let rem_roles = ResolvedRoles {
    kv: true,
    ..Default::default()
  };

  let k0 = ObjKey::parse("if131/shared/k-core0").expect("k0");
  let k1 = ObjKey::parse("if131/shared/k-core1").expect("k1");
  let kr = ObjKey::parse("if131/shared/k-remote").expect("kr");
  let v0 = b"value-from-core-0-ec-pool".to_vec();
  let v1 = b"value-from-core-1-ec-pool".to_vec();
  let vr = b"value-from-pure-remote-ec-pool".to_vec();

  // Core 0 releases the held node ports right before it binds them, so the
  // thread start window never exposes a free object RPC port.
  let handoff_mc = Arc::new(Mutex::new(Some(ports.take_handoff())));

  let (c1_done_tx, c1_done_rx) = mpmc::one_async::<()>();
  let (all_done_tx, all_done_rx) = mpmc::one_async::<()>();
  let cfg_mc = cfg.clone();
  let rem_cfg_mc = rem_cfg.clone();
  let (k0c, k1c, krc) = (k0.clone(), k1.clone(), kr.clone());
  let (v0c, v1c, vrc) = (v0.clone(), v1.clone(), vr.clone());

  let res_li = run_each_unpinned_with(
    2,
    |_, _, b| b,
    move |ctx| {
      let c = cfg_mc.clone();
      let rc = rem_cfg_mc.clone();
      let (k0, k1, kr) = (k0c.clone(), k1c.clone(), krc.clone());
      let (v0, v1, vr) = (v0c.clone(), v1c.clone(), vrc.clone());
      let c1_tx = (ctx.core_idx == 1).then(|| c1_done_tx.clone());
      let c1_rx = (ctx.core_idx == 0).then(|| c1_done_rx.clone());
      let ad_tx = (ctx.core_idx == 0).then(|| all_done_tx.clone());
      let ad_rx = (ctx.core_idx == 1).then(|| all_done_rx.clone());
      let handoff = Arc::clone(&handoff_mc);
      struct DoneGuard(Option<hio_chan::MAsyncTx<mpmc::One<()>>>);
      impl Drop for DoneGuard {
        fn drop(&mut self) {
          if let Some(tx) = self.0.take() {
            let _ = tx.try_send(());
          }
        }
      }
      async move {
        let stop = Shutdown::new();
        if ctx.core_idx == 0
          && let Some(handoff) = handoff.lock().expect("port handoff mutex").take()
        {
          // Release the sockets at the last moment before core 0 binds them.
          handoff.release();
        }
        let (obj_opt, handles) = boot_node_obj(&c, roles, ctx.core_idx, &stop)
          .await
          .map_err(|e| e.to_string())?;
        let obj = obj_opt.ok_or_else(|| String::from("missing obj store"))?;

        if ctx.core_idx == 1 {
          let _c1_guard = DoneGuard(c1_tx);
          obj
            .put(&k1, &v1, PutCond::if_absent())
            .await
            .map_err(|e| e.to_string())?;
          drop(_c1_guard);
          if let Some(rx) = ad_rx {
            let _ = rx.recv().await;
          }
        } else {
          let _ad_guard = DoneGuard(ad_tx);
          if let Some(rx) = c1_rx {
            let _ = rx.recv().await;
          }
          // Core 0 writes k0, pure remote writes kr, then cross-read / list / CAS / delete.
          obj
            .put(&k0, &v0, PutCond::if_absent())
            .await
            .map_err(|e| e.to_string())?;
          let (rem_opt, _) = boot_node_obj(&rc, rem_roles, 0, &stop)
            .await
            .map_err(|e| e.to_string())?;
          let rem = rem_opt.ok_or_else(|| String::from("missing remote obj"))?;
          let m_r = rem
            .put(&kr, &vr, PutCond::if_absent())
            .await
            .map_err(|e| e.to_string())?;

          // Cross-read and list from all entrypoints.
          assert_eq!(obj.get(&k1).await.map_err(|e| e.to_string())?.data, v1);
          assert_eq!(obj.get(&kr).await.map_err(|e| e.to_string())?.data, vr);
          assert_eq!(rem.get(&k0).await.map_err(|e| e.to_string())?.data, v0);
          assert_eq!(rem.get(&k1).await.map_err(|e| e.to_string())?.data, v1);

          let listed_c0 = obj
            .list_page(&ListPageReq::prefix("if131/shared/", 10))
            .await
            .map_err(|e| e.to_string())?;
          let listed_rem = rem
            .list_page(&ListPageReq::prefix("if131/shared/", 10))
            .await
            .map_err(|e| e.to_string())?;
          assert_eq!(listed_c0.item_li.len(), 3);
          assert_eq!(listed_rem.item_li.len(), 3);

          // Update via CAS from remote, read back from pool, and verify parity/data shards exist on all 3 drives.
          let v_upd = b"updated-via-remote-cas".to_vec();
          let m_upd = rem
            .put(&kr, &v_upd, PutCond::if_version(m_r.version))
            .await
            .map_err(|e| e.to_string())?;
          assert_eq!(
            obj.head(&kr).await.map_err(|e| e.to_string())?.version,
            m_upd.version
          );
          assert_eq!(obj.get(&kr).await.map_err(|e| e.to_string())?.data, v_upd);

          // Delete k1 via remote and confirm gone on core 0.
          assert!(
            rem
              .delete(&k1, DeleteCond::any())
              .await
              .map_err(|e| e.to_string())?
          );
          assert!(matches!(obj.get(&k1).await, Err(ObjErr::NotFound)));

          // Verify data+parity shards exist across all 3 physical drives and survive deleting 1 drive's shard!
          let ep = bind_client_ep(8);
          let conn = ep
            .connect(obj_addr(peer_base))
            .await
            .map_err(|e| e.to_string())?;
          let rpc = RpcClient::new(conn);
          let mut shard_d2 = None;
          for did in 0..3_u16 {
            let dcli: PeerObjClient<PlatDriver> =
              bulk_peer(rpc.clone(), did, Duration::from_secs(3));
            let shards = dcli
              .list_page(&ListPageReq::prefix("p00", 32))
              .await
              .map_err(|e| e.to_string())?;
            assert!(
              !shards.item_li.is_empty(),
              "drive {did} must store EC shards"
            );
            if did == 2 {
              shard_d2 = shards
                .item_li
                .iter()
                .find(|m| m.key.as_str().contains("k-core0"))
                .map(|m| m.key.clone());
            }
          }
          // Simulate 1-drive shard loss on drive 2 for k0 -> EC reconstruction still returns v0!
          if let Some(skey) = shard_d2 {
            let d2: PeerObjClient<PlatDriver> = bulk_peer(rpc, 2, Duration::from_secs(3));
            assert!(
              d2.delete(&skey, DeleteCond::any())
                .await
                .map_err(|e| e.to_string())?
            );
            assert_eq!(obj.get(&k0).await.map_err(|e| e.to_string())?.data, v0);
            assert_eq!(rem.get(&k0).await.map_err(|e| e.to_string())?.data, v0);
          }
        }
        stop.trigger();
        for h in handles {
          let _ = h.await;
        }
        Ok::<(), String>(())
      }
    },
  )
  .expect("run 2 cores");
  for r in res_li {
    r.expect("core ok");
  }

  // Restart and confirm persistence.
  cfg.engine.shared.worker_core_cnt = 1;
  ports.rebind_handoff();
  let restart_handoff = ports.take_handoff();
  Runtime::new()
    .expect("rt restart")
    .block_on(Box::pin(async {
      let stop = Shutdown::new();
      // Release the rebound sockets at the last moment before the restart binds them.
      restart_handoff.release();
      let (obj_opt, handles) = boot_node_obj(&cfg, roles, 0, &stop)
        .await
        .expect("reopen ec pool");
      let obj = obj_opt.expect("obj");
      assert_eq!(obj.get(&k0).await.expect("k0 after restart").data, v0);
      assert_eq!(
        obj.get(&kr).await.expect("kr after restart").data,
        b"updated-via-remote-cas"
      );
      assert!(matches!(obj.get(&k1).await, Err(ObjErr::NotFound)));
      stop.trigger();
      for h in handles {
        let _ = h.await;
      }
    }));
  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn if224_occupied_target_port_fails_startup_zero_ready_and_releases_other_listeners() {
  // Part A: an occupied object RPC port on node 0 fails startup without marking readiness.
  let d1 = unique_dir("if224_obj1");
  let d2 = unique_dir("if224_obj2");
  let d3 = unique_dir("if224_obj3");
  let mut ports = ClusterPorts::<3>::alloc();
  let cfgs = make_3node_ec_cfgs([&d1, &d2, &d3], ports.peer_li, ports.admin_li, 3, 3);
  let occupied_obj = ports.take_handoff(0).into_occupied_obj_socket();
  let (_tx0, h0) = spawn_node_with_handoff(cfgs[0].clone(), NodePortHandoff::default());
  let (tx1, h1) = spawn_node_with_handoff(cfgs[1].clone(), ports.take_handoff(1));
  let (tx2, h2) = spawn_node_with_handoff(cfgs[2].clone(), ports.take_handoff(2));

  let obj_deadline = Instant::now() + Duration::from_secs(10);
  while !h0.is_finished() {
    let ready_cnt = ports
      .admin_li
      .iter()
      .filter(|&&a| is_healthz_ready(a))
      .count();
    assert_eq!(
      ready_cnt, 0,
      "no node may report ready while node 0 target port is occupied"
    );
    assert!(
      Instant::now() < obj_deadline,
      "occupied obj port startup must fail within bounded deadline"
    );
    std_sleep(Duration::from_millis(25));
  }
  let err0 = h0
    .join()
    .expect("occupied obj port thread must join without panic")
    .expect_err("occupied obj port must fail startup");
  let msg0 = err0.to_string();
  assert!(msg0.contains("obj rpc bind"), "unexpected error: {msg0}");
  assert!(
    msg0.contains("Address already in use")
      || msg0.contains("AddrInUse")
      || msg0.contains("in use"),
    "error must report the occupied address: {msg0}"
  );
  let ready_cnt = ports
    .admin_li
    .iter()
    .filter(|&&a| is_healthz_ready(a))
    .count();
  assert_eq!(
    ready_cnt, 0,
    "cluster readiness must stay 0 after node 0 fails"
  );
  // Node 0 must have dropped its own admin TCP listener on the failed startup.
  assert_tcp_released(ports.admin_li[0]);
  assert!(
    UdpSocket::bind(obj_addr(ports.peer_li[0])).is_err(),
    "occupied obj port must stay bound while the test holds the socket"
  );

  drop((tx1, tx2));
  h1.join()
    .expect("node 1 thread must join without panic")
    .expect_err("node 1 must fail without node 0");
  h2.join()
    .expect("node 2 thread must join without panic")
    .expect_err("node 2 must fail without node 0");
  assert_tcp_released(ports.admin_li[1]);
  assert_tcp_released(ports.admin_li[2]);
  for idx in [1, 2] {
    let sock = UdpSocket::bind(obj_addr(ports.peer_li[idx])).expect("obj port released");
    drop(sock);
  }
  drop(occupied_obj);
  let freed_obj = UdpSocket::bind(obj_addr(ports.peer_li[0])).expect("obj port freed");
  drop(freed_obj);
  // Every node's peer base UDP port must be released after the failed startup.
  for &peer in &ports.peer_li {
    drop(UdpSocket::bind(peer).expect("peer base UDP port released"));
  }

  // Part B: an occupied admin port on node 0 fails startup without marking readiness.
  let a1 = unique_dir("if224_adm1");
  let a2 = unique_dir("if224_adm2");
  let a3 = unique_dir("if224_adm3");
  let mut admin_ports = ClusterPorts::<3>::alloc();
  let admin_cfgs = make_3node_ec_cfgs(
    [&a1, &a2, &a3],
    admin_ports.peer_li,
    admin_ports.admin_li,
    3,
    3,
  );
  let mut adm_handoff = admin_ports.take_handoff(0);
  let occupied_admin = adm_handoff
    .take_admin_listener()
    .expect("occupied admin listener");
  adm_handoff.release();
  // Nodes 1 and 2 never start, so their handoffs go back to the OS as well.
  admin_ports.take_handoff(1).release();
  admin_ports.take_handoff(2).release();
  let (_adm_tx0, h_adm) =
    spawn_node_with_handoff(admin_cfgs[0].clone(), NodePortHandoff::default());

  let adm_deadline = Instant::now() + Duration::from_secs(10);
  while !h_adm.is_finished() {
    assert!(
      Instant::now() < adm_deadline,
      "occupied admin port startup must fail within bounded deadline"
    );
    std_sleep(Duration::from_millis(25));
  }
  let err_adm = h_adm
    .join()
    .expect("occupied admin port thread must join without panic")
    .expect_err("occupied admin port must fail startup");
  let adm_msg = err_adm.to_string();
  assert!(
    adm_msg.contains("Address already in use")
      || adm_msg.contains("AddrInUse")
      || adm_msg.contains("in use")
      || adm_msg.contains("admin"),
    "admin bind failure must report the occupied address: {adm_msg}"
  );
  assert!(
    !is_healthz_ready(admin_ports.admin_li[0]),
    "readiness must be 0 while the admin port stays occupied"
  );
  let other_obj =
    UdpSocket::bind(obj_addr(admin_ports.peer_li[0])).expect("other listener must be released");
  drop(other_obj);
  let other_peer =
    UdpSocket::bind(admin_ports.peer_li[0]).expect("node peer base port must be released");
  drop(other_peer);
  drop(occupied_admin);
  assert_tcp_released(admin_ports.admin_li[0]);

  for d in [d1, d2, d3, a1, a2, a3] {
    let _ = fs::remove_dir_all(&d);
  }
}

/// Asserts every port of one held node rejects a competing bind with `AddrInUse`.
fn assert_node_ports_held(peer: SocketAddr, admin: SocketAddr) {
  for offset in 0..3_u16 {
    let addr = SocketAddr::new(peer.ip(), peer.port() + offset);
    let err = UdpSocket::bind(addr).expect_err("held peer UDP port must reject bind");
    assert_eq!(err.kind(), ErrorKind::AddrInUse, "held UDP {addr}: {err}");
  }
  let err = TcpListener::bind(admin).expect_err("held admin TCP port must reject bind");
  assert_eq!(err.kind(), ErrorKind::AddrInUse, "held TCP {admin}: {err}");
}

/// Asserts every port of one released node binds immediately.
fn assert_node_ports_bindable(peer: SocketAddr, admin: SocketAddr) {
  for offset in 0..3_u16 {
    let addr = SocketAddr::new(peer.ip(), peer.port() + offset);
    drop(UdpSocket::bind(addr).expect("released peer UDP port must bind"));
  }
  drop(TcpListener::bind(admin).expect("released admin TCP port must bind"));
}

/// Asserts all peer blocks and admin ports of `batch` are pairwise disjoint.
fn assert_disjoint_port_batch(batch: &[([SocketAddr; 3], [SocketAddr; 3])]) {
  let mut seen = BTreeSet::new();
  for (peer_li, admin_li) in batch {
    for (idx, &peer) in peer_li.iter().enumerate() {
      for offset in 0..3_u16 {
        let port = peer.port() + offset;
        assert!(seen.insert(port), "peer port {port} reused by node {idx}");
      }
      let admin_port = admin_li[idx].port();
      assert!(
        seen.insert(admin_port),
        "admin port {admin_port} reused by node {idx}"
      );
    }
  }
  assert_eq!(
    seen.len(),
    batch.len() * 12,
    "each batch node must own four unique ports"
  );
}

#[test]
fn if224_concurrent_port_pool_holds_disjoint_ports_until_handoff() {
  const THREAD_CNT: usize = 4;
  let (snap_tx, snap_rx) = mpsc::channel::<([SocketAddr; 3], [SocketAddr; 3])>();
  let mut gate_tx_li = Vec::with_capacity(THREAD_CNT);
  let mut worker_li = Vec::with_capacity(THREAD_CNT);
  for _ in 0..THREAD_CNT {
    let snap_tx = snap_tx.clone();
    let (gate_tx, gate_rx) = mpsc::channel::<()>();
    gate_tx_li.push(gate_tx);
    worker_li.push(
      thread::Builder::new()
        .stack_size(8 * 1024 * 1024)
        .spawn(move || {
          let mut ports = ClusterPorts::<3>::alloc();
          let _ = snap_tx.send((ports.peer_li, ports.admin_li));
          // Hold every socket until the main thread finishes its occupancy probes.
          gate_rx.recv().expect("port release gate");
          for idx in 0..3 {
            ports.take_handoff(idx).release();
          }
          for idx in 0..3 {
            assert_node_ports_bindable(ports.peer_li[idx], ports.admin_li[idx]);
          }
          drop(ports);
          // Reallocation after the reservations return to the pool stays conflict free.
          let mut again = ClusterPorts::<3>::alloc();
          let _ = snap_tx.send((again.peer_li, again.admin_li));
          for idx in 0..3 {
            again.take_handoff(idx).release();
          }
        })
        .expect("spawn port pool worker"),
    );
  }

  let mut first_li = Vec::with_capacity(THREAD_CNT);
  for _ in 0..THREAD_CNT {
    first_li.push(
      snap_rx
        .recv_timeout(Duration::from_secs(30))
        .expect("first port snapshot"),
    );
  }
  assert_disjoint_port_batch(&first_li);
  // Every held port must still be exclusively owned while its handoff lives.
  for (peer_li, admin_li) in &first_li {
    for idx in 0..3 {
      assert_node_ports_held(peer_li[idx], admin_li[idx]);
    }
  }
  for gate_tx in gate_tx_li {
    gate_tx.send(()).expect("release held ports");
  }

  let mut second_li = Vec::with_capacity(THREAD_CNT);
  for _ in 0..THREAD_CNT {
    second_li.push(
      snap_rx
        .recv_timeout(Duration::from_secs(30))
        .expect("second port snapshot"),
    );
  }
  assert_disjoint_port_batch(&second_li);
  for handle in worker_li {
    handle.join().expect("port pool worker");
  }
}

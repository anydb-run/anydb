use core::time::Duration;
use std::{
  fs,
  net::{TcpListener, UdpSocket},
  thread::{Builder as ThreadBuilder, sleep as std_sleep},
  time::Instant,
};

use anydb_net::Shutdown;
use anydb_obj_server::PeerObjClient;
use anydb_spi_obj::{DeleteCond, ListPageReq, ObjErr, ObjKey, ObjStore, PutCond};
use anydb_srv::{
  role::{CompiledRoleMask, NodeRole, NvmeDeviceCfg, ResolvedRoles, validate_node_roles},
  server::{node::boot_node_obj, run_generic_topology_until_unpinned},
};
use hio::{PlatDriver, rt::run_each_unpinned_with};
use hio_chan::mpmc;
use hio_rpc::RpcClient;

use crate::common::{
  base_obj_cfg, bind_client_ep, connect_pool_cli, free_peer_block, free_tcp_addr, is_healthz_ready,
  make_3node_ec_cfgs, obj_addr, read_replicated_layout, unique_dir, wait_all_ready,
};

#[test]
fn if184_three_node_ec_cold_start_simultaneous_and_staggered() {
  // Part A: Simultaneous cold start of 3 empty-dir nodes (each 2 drives, 3+3 EC).
  let d1 = unique_dir("if184_sim1");
  let d2 = unique_dir("if184_sim2");
  let d3 = unique_dir("if184_sim3");
  let peers = [free_peer_block(), free_peer_block(), free_peer_block()];
  let admins = [free_tcp_addr(), free_tcp_addr(), free_tcp_addr()];
  let cfgs = make_3node_ec_cfgs([&d1, &d2, &d3], peers, admins, 3, 3);

  let (tx1, rx1) = mpmc::null_async();
  let (tx2, rx2) = mpmc::null_async();
  let (tx3, rx3) = mpmc::null_async();
  let (c1, c2, c3) = (cfgs[0].clone(), cfgs[1].clone(), cfgs[2].clone());
  let h1 = ThreadBuilder::new()
    .spawn(move || run_generic_topology_until_unpinned(c1, rx1))
    .unwrap();
  let h2 = ThreadBuilder::new()
    .spawn(move || run_generic_topology_until_unpinned(c2, rx2))
    .unwrap();
  let h3 = ThreadBuilder::new()
    .spawn(move || run_generic_topology_until_unpinned(c3, rx3))
    .unwrap();

  assert!(
    wait_all_ready(&admins),
    "3 simultaneous EC nodes must reach readiness within deadline"
  );

  // Exercise remote business pool write on node 1 and verify EC shards landed across peer drives.
  hio::Runtime::new().expect("rt cli").block_on(async {
    let ep = bind_client_ep(9);
    let pool_cli = connect_pool_cli(&ep, peers[0]).await;
    let k = ObjKey::parse("if184/cold-start-key").expect("key");
    let payload = vec![0x5A_u8; 4096];
    pool_cli
      .put(&k, &payload, PutCond::if_absent())
      .await
      .expect("put via pool");
    assert_eq!(pool_cli.get(&k).await.expect("get via pool").data, payload);

    // Check node 2 and node 3 physical drives contain shards under pool 1 set 1 (`p00`).
    for &p in &[peers[1], peers[2]] {
      let c = ep.connect(obj_addr(p)).await.expect("connect peer");
      let d0: PeerObjClient<PlatDriver> =
        PeerObjClient::remote_drive(RpcClient::new(c), 0, Duration::from_secs(3));
      let page = d0
        .list_page(&ListPageReq::prefix("p00", 16))
        .await
        .expect("list shards");
      assert!(
        !page.item_li.is_empty(),
        "peer {p} drive 0 must hold EC shard"
      );
    }
  });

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
  let speers = [free_peer_block(), free_peer_block(), free_peer_block()];
  let sadmins = [free_tcp_addr(), free_tcp_addr(), free_tcp_addr()];
  let scfgs = make_3node_ec_cfgs([&s1, &s2, &s3], speers, sadmins, 3, 3);

  let (stx1, srx1) = mpmc::null_async();
  let (stx2, srx2) = mpmc::null_async();
  let (stx3, srx3) = mpmc::null_async();
  let (sc1, sc2, sc3) = (scfgs[0].clone(), scfgs[1].clone(), scfgs[2].clone());
  let sh1 = ThreadBuilder::new()
    .spawn(move || run_generic_topology_until_unpinned(sc1, srx1))
    .unwrap();
  let sh2 = ThreadBuilder::new()
    .spawn(move || run_generic_topology_until_unpinned(sc2, srx2))
    .unwrap();

  std_sleep(Duration::from_millis(600));
  let ready_before_3 = sadmins.iter().filter(|&&a| is_healthz_ready(a)).count();
  assert_eq!(
    ready_before_3, 0,
    "business readiness count must remain 0 before 3rd node starts"
  );

  let sh3 = ThreadBuilder::new()
    .spawn(move || run_generic_topology_until_unpinned(sc3, srx3))
    .unwrap();
  assert!(
    wait_all_ready(&sadmins),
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
  let peers = [free_peer_block(), free_peer_block(), free_peer_block()];
  let admins = [free_tcp_addr(), free_tcp_addr(), free_tcp_addr()];
  let cfgs = make_3node_ec_cfgs([&d1, &d2, &d3], peers, admins, 3, 3);

  let (_tx1, rx1) = mpmc::null_async();
  let (_tx2, rx2) = mpmc::null_async();
  let (c1, c2) = (cfgs[0].clone(), cfgs[1].clone());
  let start = Instant::now();
  let h1 = ThreadBuilder::new()
    .spawn(move || run_generic_topology_until_unpinned(c1, rx1))
    .unwrap();
  let h2 = ThreadBuilder::new()
    .spawn(move || run_generic_topology_until_unpinned(c2, rx2))
    .unwrap();

  while !h1.is_finished() || !h2.is_finished() {
    assert!(
      !is_healthz_ready(admins[0]) && !is_healthz_ready(admins[1]),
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
  let rebind_obj1 = UdpSocket::bind(obj_addr(peers[0])).expect("rebind obj1 after timeout");
  let rebind_obj2 = UdpSocket::bind(obj_addr(peers[1])).expect("rebind obj2 after timeout");
  drop((rebind_obj1, rebind_obj2));

  // Part B: Stop mid-connect cancels promptly and allows immediate rebind of all ports.
  let (tx_abort, rx_abort) = mpmc::null_async();
  let c1_abort = cfgs[0].clone();
  let h_abort = ThreadBuilder::new()
    .spawn(move || run_generic_topology_until_unpinned(c1_abort, rx_abort))
    .unwrap();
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

  let rebind_udp =
    UdpSocket::bind(obj_addr(peers[0])).expect("immediate UDP rebind after mid-connect stop");
  let rebind_adm =
    TcpListener::bind(admins[0]).expect("immediate TCP rebind after mid-connect stop");
  drop((rebind_udp, rebind_adm));
  for d in [d1, d2, d3] {
    let _ = fs::remove_dir_all(&d);
  }
}

#[test]
fn if131_cross_core_and_remote_share_same_ec_pool_and_tolerate_one_drive_loss() {
  let dir = unique_dir("if131_pool");
  let peer_base = free_peer_block();
  let mut cfg = base_obj_cfg(&dir);
  cfg.engine.worker_core_cnt = 2;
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
  rem_cfg.engine.data_dir = None;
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
              PeerObjClient::remote_drive(rpc.clone(), did, Duration::from_secs(3));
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
            let d2: PeerObjClient<PlatDriver> =
              PeerObjClient::remote_drive(rpc, 2, Duration::from_secs(3));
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
  cfg.engine.worker_core_cnt = 1;
  hio::Runtime::new().expect("rt restart").block_on(async {
    let stop = Shutdown::new();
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
  });
  let _ = fs::remove_dir_all(&dir);
}

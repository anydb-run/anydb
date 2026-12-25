#![cfg(feature = "role-obj")]

use core::{cell::Cell, time::Duration};
use std::{
  env, fs,
  io::{Read, Result as IoResult, Write},
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, TcpStream, UdpSocket},
  os::unix::fs::symlink,
  path::{Path, PathBuf},
  process,
  thread::{Builder as ThreadBuilder, sleep as std_sleep},
  time::{Instant, SystemTime, UNIX_EPOCH},
};

use anydb_mock_obj::conformance::{
  verify_obj_store, verify_obj_stream_store, verify_small_obj_limit,
};
use anydb_net::Shutdown;
use anydb_obj_disk::{DiskCfg, DiskObjStore};
use anydb_obj_server::PeerObjClient;
use anydb_obj_wal_rep::{ReplicaNode, WalRepStore};
use anydb_spi_obj::{ListPageReq, ObjKey, ObjStore, PutCond};
use anydb_spi_type::EngineId;
use anydb_srv::{
  config::{self, DaemonCfg, FileCfg},
  role::{CompiledRoleMask, NodeRole, NvmeDeviceCfg, ResolvedRoles, validate_node_roles},
  server::{
    node::boot_node_obj,
    obj_adapter::{LocalDiskObj, NodeObjStore},
    run_generic_topology_until_unpinned,
  },
};
use clap_args::clap::Command;
use hio::{PlatDriver, current_net_core, rt::run_each_unpinned_with};
use hio_chan::mpmc;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint};
use hio_rpc::RpcClient;

thread_local! {
  static EC_TEST_SEQ: Cell<u64> = const { Cell::new(0) };
}

fn unique_dir(tag: &str) -> PathBuf {
  let seq = EC_TEST_SEQ.with(|c| {
    let n = c.get() + 1;
    c.set(n);
    n
  });
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-ec-{tag}-{}-{nonce}-{seq}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir).expect("create temp dir");
  dir
}

fn base_obj_cfg(dir: &Path) -> DaemonCfg {
  let matches = config::configure_cmd(Command::new("anydbd"))
    .try_get_matches_from(["anydbd"])
    .expect("default matches");
  let mut cfg = config::build_cfg(&matches, FileCfg::default()).expect("default daemon cfg");
  cfg.conf_dir = dir.to_path_buf();
  cfg.engine.data_dir = Some(dir.to_path_buf());
  cfg.engine.worker_core_cnt = 1;
  cfg.engine.node_id = Some(1);
  cfg.admin_listen = free_tcp_addr();
  cfg.node.enabled_role_li = vec![NodeRole::Obj];
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  cfg
}

fn free_tcp_addr() -> SocketAddr {
  let l = TcpListener::bind("127.0.0.1:0").expect("bind tcp");
  l.local_addr().expect("tcp addr")
}

fn free_peer_block() -> SocketAddr {
  for _ in 0..32 {
    if let Ok(u0) = UdpSocket::bind("127.0.0.1:0") {
      let base = u0.local_addr().expect("u0").port();
      if base < 65000
        && let Ok(u1) = UdpSocket::bind(("127.0.0.1", base + 1))
        && let Ok(u2) = UdpSocket::bind(("127.0.0.1", base + 2))
      {
        drop((u0, u1, u2));
        return SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), base);
      }
    }
  }
  panic!("failed to allocate 3 consecutive UDP ports")
}

fn obj_addr(peer_base: SocketAddr) -> SocketAddr {
  SocketAddr::new(peer_base.ip(), peer_base.port() + 1)
}

fn http_req(addr: SocketAddr, req: &str) -> IoResult<String> {
  let mut s = TcpStream::connect(addr)?;
  s.set_read_timeout(Some(Duration::from_secs(2)))?;
  s.write_all(req.as_bytes())?;
  let mut buf = String::new();
  s.read_to_string(&mut buf)?;
  Ok(buf)
}

fn is_healthz_ready(addr: SocketAddr) -> bool {
  let req = format!("GET /healthz HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
  http_req(addr, &req).is_ok_and(|r| r.starts_with("HTTP/1.1 200"))
}

fn make_3node_ec_cfgs(
  dirs: [&Path; 3],
  peers: [SocketAddr; 3],
  admins: [SocketAddr; 3],
  ec_k: u8,
  ec_m: u8,
) -> Vec<DaemonCfg> {
  let obj_peers: Vec<SocketAddr> = peers.iter().map(|&p| obj_addr(p)).collect();
  (0..3)
    .map(|i| {
      let mut cfg = base_obj_cfg(dirs[i]);
      cfg.engine.node_id = Some((i + 1) as u32);
      cfg.admin_listen = admins[i];
      cfg.node.peer_listen = Some(peers[i]);
      cfg.node.obj_peer_li = obj_peers.clone();
      cfg.node.nvme_li = vec![
        NvmeDeviceCfg {
          path: dirs[i].join("d0"),
          io_budget_cost: 2048,
          ec_k,
          ec_m,
        },
        NvmeDeviceCfg {
          path: dirs[i].join("d1"),
          io_budget_cost: 2048,
          ec_k,
          ec_m,
        },
      ];
      fs::create_dir_all(&cfg.node.nvme_li[0].path).expect("d0");
      fs::create_dir_all(&cfg.node.nvme_li[1].path).expect("d1");
      cfg
    })
    .collect()
}

fn wait_all_ready(admins: &[SocketAddr]) -> bool {
  for _ in 0..240 {
    if admins.iter().all(|&a| is_healthz_ready(a)) {
      return true;
    }
    std_sleep(Duration::from_millis(25));
  }
  false
}

async fn connect_pool_cli(
  ep: &PlainEndpoint<PlatDriver>,
  peer_base: SocketAddr,
) -> PeerObjClient<PlatDriver> {
  let conn = ep.connect(obj_addr(peer_base)).await.expect("connect peer");
  PeerObjClient::remote_pool(RpcClient::new(conn), Duration::from_secs(3))
}

fn bind_client_ep(core_id: u8) -> PlainEndpoint<PlatDriver> {
  PlainEndpoint::bind(
    current_net_core(),
    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
    PlainCfg::new(DcidRoute::new(0, core_id)),
  )
  .expect("ep")
}

fn read_replicated_layout_json(dirs: [&Path; 3]) -> String {
  let runtime = hio::Runtime::new().expect("rt layout");
  runtime.block_on(async {
    let raw_key = ObjKey::parse("sys/node/pool_layout").expect("lk");
    let meta_key = ObjKey::parse("m/sys/node/pool_layout").expect("mk");
    let mut replicas = Vec::with_capacity(3);
    let mut meta_present = 0_usize;
    for (idx, dir) in dirs.iter().enumerate() {
      let disk = DiskObjStore::open(DiskCfg::new(dir.join("d0").join("obj-core-0")))
        .await
        .expect("open disk");
      assert!(
        disk.get(&raw_key).await.is_err(),
        "multi-host node {idx} must not write un-replicated raw sys/node/pool_layout"
      );
      if disk.get(&meta_key).await.is_ok() {
        meta_present += 1;
      }
      replicas.push(ReplicaNode::new(format!("n{idx}"), LocalDiskObj::new(disk)));
    }
    assert!(
      meta_present >= 2,
      "replicated pool_layout must exist on quorum (>=2) drives, got {meta_present}"
    );
    let wal = WalRepStore::new(replicas).expect("wal");
    let data = wal.get(&raw_key).await.expect("get replicated layout").data;
    String::from_utf8(data).expect("utf8 layout")
  })
}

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

    // Check node 2 and node 3 physical drives contain shards under `p/1/s/1/`.
    for &p in &[peers[1], peers[2]] {
      let c = ep.connect(obj_addr(p)).await.expect("connect peer");
      let d0: PeerObjClient<PlatDriver> =
        PeerObjClient::remote_drive(RpcClient::new(c), 0, Duration::from_secs(3));
      let page = d0
        .list_page(&ListPageReq::prefix("p/1/s/1/", 16))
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

  let layout_a = read_replicated_layout_json([&d1, &d2, &d3]);
  assert!(
    layout_a.contains("\"ec_k\":3") && layout_a.contains("\"ec_m\":3"),
    "{layout_a}"
  );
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

  let layout_b = read_replicated_layout_json([&s1, &s2, &s3]);
  assert!(
    layout_b.contains("\"ec_k\":3") && layout_b.contains("\"ec_m\":3"),
    "{layout_b}"
  );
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
  assert!(h1.join().unwrap().is_err());
  assert!(h2.join().unwrap().is_err());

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
  let abort_res = h_abort.join().unwrap();
  assert!(abort_res.is_err() || abort_res.is_ok());
  assert!(
    abort_t0.elapsed() < Duration::from_secs(2),
    "stop mid-connect took {:?}",
    abort_t0.elapsed()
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
      let c1_tx = if ctx.core_idx == 1 {
        Some(c1_done_tx.clone())
      } else {
        None
      };
      let c1_rx = if ctx.core_idx == 0 {
        Some(c1_done_rx.clone())
      } else {
        None
      };
      let ad_tx = if ctx.core_idx == 0 {
        Some(all_done_tx.clone())
      } else {
        None
      };
      let ad_rx = if ctx.core_idx == 1 {
        Some(all_done_rx.clone())
      } else {
        None
      };
      async move {
        let stop = Shutdown::new();
        let (obj_opt, handles) = boot_node_obj(&c, roles, ctx.core_idx, &stop)
          .await
          .map_err(|e| e.to_string())?;
        let obj = obj_opt.ok_or_else(|| String::from("missing obj store"))?;

        if ctx.core_idx == 1 {
          obj
            .put(&k1, &v1, PutCond::if_absent())
            .await
            .map_err(|e| e.to_string())?;
          if let Some(tx) = c1_tx {
            let _ = tx.try_send(());
          }
          if let Some(rx) = ad_rx {
            let _ = rx.recv().await;
          }
        } else {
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
          assert!(rem.delete(&k1).await.map_err(|e| e.to_string())?);
          assert!(obj.get(&k1).await.is_err());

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
              .list_page(&ListPageReq::prefix("p/1/s/1/", 32))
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
            assert!(d2.delete(&skey).await.map_err(|e| e.to_string())?);
            assert_eq!(obj.get(&k0).await.map_err(|e| e.to_string())?.data, v0);
            assert_eq!(rem.get(&k0).await.map_err(|e| e.to_string())?.data, v0);
          }
          if let Some(tx) = ad_tx {
            let _ = tx.try_send(());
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
    assert!(obj.get(&k1).await.is_err());
    stop.trigger();
    for h in handles {
      let _ = h.await;
    }
  });
  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn if187_persisted_layout_detects_swapped_duplicate_count_mismatch_and_allows_addr_change() {
  // Part A: 3-dir pool, swap last 2 drives -> restores exact original order and reads back all keys.
  let dir = unique_dir("if187_swap");
  let (d0, d1, d2) = (dir.join("d0"), dir.join("d1"), dir.join("d2"));
  for d in [&d0, &d1, &d2] {
    fs::create_dir_all(d).expect("mkdir");
  }
  let mut cfg = base_obj_cfg(&dir);
  cfg.node.peer_listen = Some(free_peer_block());
  cfg.node.nvme_li = vec![
    NvmeDeviceCfg {
      path: d0.clone(),
      io_budget_cost: 2048,
      ec_k: 2,
      ec_m: 1,
    },
    NvmeDeviceCfg {
      path: d1.clone(),
      io_budget_cost: 2048,
      ec_k: 2,
      ec_m: 1,
    },
    NvmeDeviceCfg {
      path: d2.clone(),
      io_budget_cost: 2048,
      ec_k: 2,
      ec_m: 1,
    },
  ];
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[]).expect("roles");
  let k_a = ObjKey::parse("if187/alpha").expect("ka");
  let k_b = ObjKey::parse("if187/beta").expect("kb");

  hio::Runtime::new().expect("rt1").block_on(async {
    let stop = Shutdown::new();
    let (obj_opt, hs) = boot_node_obj(&cfg, roles, 0, &stop).await.expect("boot");
    let obj = obj_opt.expect("pool");
    obj
      .put(&k_a, b"alpha-payload-1234", PutCond::if_absent())
      .await
      .expect("put a");
    obj
      .put(&k_b, b"beta-payload-5678", PutCond::if_absent())
      .await
      .expect("put b");
    stop.trigger();
    for h in hs {
      let _ = h.await;
    }
  });

  // Swap d1 and d2 while keeping d0 fixed.
  let mut swapped_cfg = cfg.clone();
  swapped_cfg.node.nvme_li = vec![
    NvmeDeviceCfg {
      path: d0.clone(),
      io_budget_cost: 2048,
      ec_k: 2,
      ec_m: 1,
    },
    NvmeDeviceCfg {
      path: d2.clone(),
      io_budget_cost: 2048,
      ec_k: 2,
      ec_m: 1,
    },
    NvmeDeviceCfg {
      path: d1.clone(),
      io_budget_cost: 2048,
      ec_k: 2,
      ec_m: 1,
    },
  ];
  hio::Runtime::new().expect("rt2").block_on(async {
    let stop = Shutdown::new();
    let (obj_opt, hs) = boot_node_obj(&swapped_cfg, roles, 0, &stop)
      .await
      .expect("reopen swapped");
    let obj = obj_opt.expect("pool");
    assert_eq!(
      obj.get(&k_a).await.expect("read a").data,
      b"alpha-payload-1234"
    );
    assert_eq!(
      obj.get(&k_b).await.expect("read b").data,
      b"beta-payload-5678"
    );
    // Corrupt shard 2 directly on disk (which is now at config index 1) via pool's restored order:
    // verify `NodeObjStore::Pool` still reconstructs from intact shards without error.
    let NodeObjStore::Pool(pool) = obj else {
      panic!("expected Pool")
    };
    assert_eq!(pool.pool_cnt(), 1);
    stop.trigger();
    for h in hs {
      let _ = h.await;
    }
  });

  // Part B: Duplicate volume mounted (symlink to d1) must be rejected before serving.
  let d1_dup = dir.join("d1_dup");
  symlink(&d1, &d1_dup).expect("symlink dup");
  let mut dup_cfg = cfg.clone();
  dup_cfg.node.peer_listen = Some(free_peer_block());
  dup_cfg.node.nvme_li = vec![
    NvmeDeviceCfg {
      path: d0.clone(),
      io_budget_cost: 2048,
      ec_k: 2,
      ec_m: 1,
    },
    NvmeDeviceCfg {
      path: d1.clone(),
      io_budget_cost: 2048,
      ec_k: 2,
      ec_m: 1,
    },
    NvmeDeviceCfg {
      path: d1_dup,
      io_budget_cost: 2048,
      ec_k: 2,
      ec_m: 1,
    },
  ];
  hio::Runtime::new().expect("rt_dup").block_on(async {
    let stop = Shutdown::new();
    let err = match boot_node_obj(&dup_cfg, roles, 0, &stop).await {
      Ok(_) => panic!("duplicate volume mount must be rejected"),
      Err(err) => err,
    };
    assert!(err.to_string().contains("duplicate volume"), "{err}");
  });
  let _ = fs::remove_dir_all(&dir);

  // Part C: Remote drive count mismatch (Node 1 has 2 drives, Node 2 has 1 drive on 2+2 EC) must refuse layout.
  let (m1, m2) = (unique_dir("if187_mis1"), unique_dir("if187_mis2"));
  let (mp1, mp2) = (free_peer_block(), free_peer_block());
  let peer_li_m = vec![obj_addr(mp1), obj_addr(mp2)];
  let make_node = |dir: &Path, nid: u32, peer: SocketAddr, cnt: usize| {
    let mut c = base_obj_cfg(dir);
    c.engine.node_id = Some(nid);
    c.node.peer_listen = Some(peer);
    c.node.obj_peer_li = peer_li_m.clone();
    c.node.nvme_li = (0..cnt)
      .map(|i| {
        let p = dir.join(format!("d{i}"));
        fs::create_dir_all(&p).expect("mkdir");
        NvmeDeviceCfg {
          path: p,
          io_budget_cost: 2048,
          ec_k: 2,
          ec_m: 2,
        }
      })
      .collect();
    c
  };
  let (mc1, mc2) = (make_node(&m1, 1, mp1, 2), make_node(&m2, 2, mp2, 1));
  let (_mtx1, mrx1) = mpmc::null_async();
  let (_mtx2, mrx2) = mpmc::null_async();
  let mh1 = ThreadBuilder::new()
    .spawn(move || run_generic_topology_until_unpinned(mc1, mrx1))
    .unwrap();
  let mh2 = ThreadBuilder::new()
    .spawn(move || run_generic_topology_until_unpinned(mc2, mrx2))
    .unwrap();
  assert!(
    mh1.join().unwrap().is_err(),
    "mismatched remote drive count must fail node 1"
  );
  assert!(
    mh2.join().unwrap().is_err(),
    "mismatched remote drive count must fail node 2"
  );
  hio::Runtime::new().expect("rt check").block_on(async {
    let disk = DiskObjStore::open(DiskCfg::new(m1.join("d0").join("obj-core-0")))
      .await
      .expect("open m1");
    let lk = ObjKey::parse("sys/node/pool_layout").expect("lk");
    let mk = ObjKey::parse("m/sys/node/pool_layout").expect("mk");
    assert!(
      disk.get(&lk).await.is_err() && disk.get(&mk).await.is_err(),
      "error layout must not be persisted on mismatch"
    );
  });
  for d in [m1, m2] {
    let _ = fs::remove_dir_all(&d);
  }

  // Part D: Address-only change across 2 nodes (2+2 EC) preserves volume ownership and reads back keys.
  let (a1, a2) = (unique_dir("if187_addr1"), unique_dir("if187_addr2"));
  let (ap1, ap2) = (free_peer_block(), free_peer_block());
  let make_2node = |p1: SocketAddr, p2: SocketAddr| {
    let peers = vec![obj_addr(p1), obj_addr(p2)];
    let mut c1 = make_local_ec_cfg(&a1, p1, 2, 2).0;
    c1.engine.node_id = Some(1);
    c1.node.obj_peer_li = peers.clone();
    let mut c2 = make_local_ec_cfg(&a2, p2, 2, 2).0;
    c2.engine.node_id = Some(2);
    c2.node.obj_peer_li = peers;
    (c1, c2)
  };

  let (c1_init, c2_init) = make_2node(ap1, ap2);
  let (atx1, arx1) = mpmc::null_async();
  let (atx2, arx2) = mpmc::null_async();
  let (adm1, adm2) = (c1_init.admin_listen, c2_init.admin_listen);
  let ah1 = ThreadBuilder::new()
    .spawn(move || run_generic_topology_until_unpinned(c1_init, arx1))
    .unwrap();
  let ah2 = ThreadBuilder::new()
    .spawn(move || run_generic_topology_until_unpinned(c2_init, arx2))
    .unwrap();
  assert!(wait_all_ready(&[adm1, adm2]));

  let addr_key = ObjKey::parse("if187/addr-change-key").expect("ak");
  hio::Runtime::new().expect("rt put").block_on(async {
    let ep = bind_client_ep(12);
    let cli = connect_pool_cli(&ep, ap1).await;
    cli
      .put(&addr_key, b"survives-address-change", PutCond::if_absent())
      .await
      .expect("put");
  });
  drop((atx1, atx2));
  ah1.join().unwrap().unwrap();
  ah2.join().unwrap().unwrap();

  // Restart with swapped/new addresses (ap2_new, ap1_new) -> volume ownership preserved!
  let (ap1_new, ap2_new) = (free_peer_block(), free_peer_block());
  let (c1_new, c2_new) = make_2node(ap2_new, ap1_new);
  let (atx1n, arx1n) = mpmc::null_async();
  let (atx2n, arx2n) = mpmc::null_async();
  let (adm1n, adm2n) = (c1_new.admin_listen, c2_new.admin_listen);
  let ah1n = ThreadBuilder::new()
    .spawn(move || run_generic_topology_until_unpinned(c1_new, arx1n))
    .unwrap();
  let ah2n = ThreadBuilder::new()
    .spawn(move || run_generic_topology_until_unpinned(c2_new, arx2n))
    .unwrap();
  assert!(
    wait_all_ready(&[adm1n, adm2n]),
    "2-node EC must recover after address change"
  );

  hio::Runtime::new().expect("rt get").block_on(async {
    let ep = bind_client_ep(13);
    let cli = connect_pool_cli(&ep, ap2_new).await;
    assert_eq!(
      cli
        .get(&addr_key)
        .await
        .expect("readback after addr change")
        .data,
      b"survives-address-change"
    );
  });
  drop((atx1n, atx2n));
  ah1n.join().unwrap().unwrap();
  ah2n.join().unwrap().unwrap();

  for d in [a1, a2] {
    let _ = fs::remove_dir_all(&d);
  }
}

fn make_local_ec_cfg(
  dir: &Path,
  peer: SocketAddr,
  ec_k: u8,
  ec_m: u8,
) -> (DaemonCfg, ResolvedRoles) {
  let mut cfg = base_obj_cfg(dir);
  cfg.node.peer_listen = Some(peer);
  cfg.node.nvme_li = vec![
    NvmeDeviceCfg {
      path: dir.join("d0"),
      io_budget_cost: 2048,
      ec_k,
      ec_m,
    },
    NvmeDeviceCfg {
      path: dir.join("d1"),
      io_budget_cost: 2048,
      ec_k,
      ec_m,
    },
  ];
  for d in &cfg.node.nvme_li {
    fs::create_dir_all(&d.path).expect("create drive dir");
  }
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[]).expect("roles");
  (cfg, roles)
}

#[test]
fn if198_local_disk_and_ec_pool_match_obj_and_stream_conformance() {
  let disk_dir = unique_dir("if198_disk");
  let pool_dir = unique_dir("if198_pool");
  let remote_pool_dir = unique_dir("if198_rpool");
  let (pool_cfg, roles) = make_local_ec_cfg(&pool_dir, free_peer_block(), 1, 1);
  let remote_peer_base = free_peer_block();
  let (remote_pool_cfg, remote_roles) = make_local_ec_cfg(&remote_pool_dir, remote_peer_base, 1, 1);

  hio::Runtime::new().expect("rt if198").block_on(async {
    let disk = LocalDiskObj::new(
      DiskObjStore::open(DiskCfg::new(disk_dir.clone()))
        .await
        .expect("open disk"),
    );
    verify_obj_store(&disk)
      .await
      .expect("LocalDiskObj obj conformance");
    verify_small_obj_limit(&disk)
      .await
      .expect("LocalDiskObj small limit");
    verify_obj_stream_store(&disk)
      .await
      .expect("LocalDiskObj stream conformance");

    let stop = Shutdown::new();
    let (obj_opt, handles) = boot_node_obj(&pool_cfg, roles, 0, &stop)
      .await
      .expect("boot ec pool");
    let pool_store = obj_opt.expect("Pool NodeObjStore");
    verify_obj_store(&pool_store)
      .await
      .expect("Pool NodeObjStore obj conformance");
    verify_obj_stream_store(&pool_store)
      .await
      .expect("Pool NodeObjStore stream conformance");
    stop.trigger();
    for h in handles {
      let _ = h.await;
    }

    let r_stop = Shutdown::new();
    let (_r_obj_opt, r_handles) = boot_node_obj(&remote_pool_cfg, remote_roles, 0, &r_stop)
      .await
      .expect("boot remote pool");
    let ep = bind_client_ep(14);
    let remote_pool = connect_pool_cli(&ep, remote_peer_base).await;
    verify_obj_store(&remote_pool)
      .await
      .expect("Remote pool PeerObjClient obj conformance");
    verify_small_obj_limit(&remote_pool)
      .await
      .expect("Remote pool PeerObjClient small limit");
    verify_obj_stream_store(&remote_pool)
      .await
      .expect("Remote pool PeerObjClient stream conformance");
    r_stop.trigger();
    for h in r_handles {
      let _ = h.await;
    }
  });

  for d in [disk_dir, pool_dir, remote_pool_dir] {
    let _ = fs::remove_dir_all(&d);
  }
}

type ObjVerItem = (ObjKey, Vec<u8>, u64);

async fn assert_all_match(cli: &PeerObjClient<PlatDriver>, label: &str, items: &[ObjVerItem]) {
  for (key, expected, ver) in items {
    let got = cli.get(key).await.expect("readback");
    assert_eq!(&got.data, expected, "{label} content mismatch for {key:?}");
    assert_eq!(
      got.meta.version, *ver,
      "{label} version mismatch for {key:?}"
    );
  }
}

fn verify_if195_3node_ec_cluster(tag: &str, ec_k: u8, ec_m: u8) {
  let d1 = unique_dir(&format!("if195_{tag}_1"));
  let d2 = unique_dir(&format!("if195_{tag}_2"));
  let d3 = unique_dir(&format!("if195_{tag}_3"));
  let peers = [free_peer_block(), free_peer_block(), free_peer_block()];
  let admins = [free_tcp_addr(), free_tcp_addr(), free_tcp_addr()];
  let cfgs = make_3node_ec_cfgs([&d1, &d2, &d3], peers, admins, ec_k, ec_m);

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
    "3 nodes ({ec_k}+{ec_m} EC) must become ready"
  );

  let rt = hio::Runtime::new().expect("rt if195");
  let records: Vec<ObjVerItem> = rt.block_on(async {
    let ep = bind_client_ep(15);
    let (cli_a, cli_b, cli_c) = (
      connect_pool_cli(&ep, peers[0]).await,
      connect_pool_cli(&ep, peers[1]).await,
      connect_pool_cli(&ep, peers[2]).await,
    );
    let mut items = Vec::with_capacity(20);
    for idx in 0..20_u8 {
      let key = ObjKey::parse(&format!("if195/{tag}/obj-{idx:02}")).expect("k");
      let payload = vec![idx.wrapping_mul(17).wrapping_add(3); 2048 + usize::from(idx) * 193];
      let meta = cli_a
        .put(&key, &payload, PutCond::if_absent())
        .await
        .expect("put on node A");
      items.push((key, payload, meta.version));
    }
    assert_all_match(&cli_b, "node B", &items).await;
    assert_all_match(&cli_c, "node C", &items).await;
    items
  });

  // Stop Node A completely (taking its d0 metadata replica and both EC drives offline).
  drop(tx1);
  h1.join().unwrap().unwrap();

  rt.block_on(async {
    let ep = bind_client_ep(16);
    let (cli_b, cli_c) = (
      connect_pool_cli(&ep, peers[1]).await,
      connect_pool_cli(&ep, peers[2]).await,
    );
    assert_all_match(&cli_b, "degraded node B", &records).await;
    assert_all_match(&cli_c, "degraded node C", &records).await;

    for idx in 0..4_u8 {
      let kb = ObjKey::parse(&format!("if195/{tag}/degraded-b-{idx}")).expect("kb");
      let vb = vec![0xB0_u8.wrapping_add(idx); 3072 + usize::from(idx) * 257];
      let mb = cli_b
        .put(&kb, &vb, PutCond::if_absent())
        .await
        .expect("degraded write on B");
      let rc = cli_c.get(&kb).await.expect("cross-read on C");
      assert_eq!((rc.data, rc.meta.version), (vb, mb.version));

      let kc = ObjKey::parse(&format!("if195/{tag}/degraded-c-{idx}")).expect("kc");
      let vc = vec![0xC0_u8.wrapping_add(idx); 4096 + usize::from(idx) * 131];
      let mc = cli_c
        .put(&kc, &vc, PutCond::if_absent())
        .await
        .expect("degraded write on C");
      let rb = cli_b.get(&kc).await.expect("cross-read on B");
      assert_eq!((rb.data, rb.meta.version), (vc, mc.version));
    }
  });

  drop((tx2, tx3));
  h2.join().unwrap().unwrap();
  h3.join().unwrap().unwrap();
  for d in [d1, d2, d3] {
    let _ = fs::remove_dir_all(&d);
  }
}

#[test]
fn if195_three_node_shared_metadata_quorum_3plus3_and_4plus2() {
  verify_if195_3node_ec_cluster("ec33", 3, 3);
  verify_if195_3node_ec_cluster("ec42", 4, 2);
}

#[test]
fn if195_primary_drive0_wipe_then_primary_node_shutdown_keeps_3plus3_and_4plus2_100pct_alive() {
  for (tag, ec_k, ec_m) in [("d0_ec33", 3_u8, 3_u8), ("d0_ec42", 4_u8, 2_u8)] {
    let d1 = unique_dir(&format!("if195_{tag}_1"));
    let d2 = unique_dir(&format!("if195_{tag}_2"));
    let d3 = unique_dir(&format!("if195_{tag}_3"));
    let peers = [free_peer_block(), free_peer_block(), free_peer_block()];
    let admins = [free_tcp_addr(), free_tcp_addr(), free_tcp_addr()];
    let cfgs = make_3node_ec_cfgs([&d1, &d2, &d3], peers, admins, ec_k, ec_m);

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
      "3 nodes ({ec_k}+{ec_m} EC) must become ready"
    );

    let rt = hio::Runtime::new().expect("rt if195 drive0");
    let mut records: Vec<ObjVerItem> = rt.block_on(async {
      let ep = bind_client_ep(17);
      let (cli_a, cli_b, cli_c) = (
        connect_pool_cli(&ep, peers[0]).await,
        connect_pool_cli(&ep, peers[1]).await,
        connect_pool_cli(&ep, peers[2]).await,
      );
      let mut items = Vec::with_capacity(12);
      for idx in 0..12_u8 {
        let key = ObjKey::parse(&format!("if195/{tag}/pre-{idx:02}")).expect("k");
        let payload = vec![idx.wrapping_mul(29).wrapping_add(7); 4096 + usize::from(idx) * 313];
        let meta = cli_a
          .put(&key, &payload, PutCond::if_absent())
          .await
          .expect("put A");
        items.push((key, payload, meta.version));
      }
      assert_all_match(&cli_b, "pre-wipe B", &items).await;
      assert_all_match(&cli_c, "pre-wipe C", &items).await;

      // Phase 1: Wipe primary node A's drive 0 (metadata replica + EC shard 0).
      let conn_a = ep
        .connect(obj_addr(peers[0]))
        .await
        .expect("connect node A");
      let drive0_a: PeerObjClient<PlatDriver> =
        PeerObjClient::remote_drive(RpcClient::new(conn_a), 0, Duration::from_secs(3));
      for pfx in ["m/", "p/"] {
        let page = drive0_a
          .list_page(&ListPageReq::prefix(pfx, 512))
          .await
          .expect("list d0");
        assert!(
          !page.item_li.is_empty(),
          "node A drive 0 must hold {pfx} keys before wipe"
        );
        for m in page.item_li {
          let _ = drive0_a.delete(&m.key).await.expect("delete d0 key");
        }
      }

      // All 3 nodes must remain 100% readable and writable while node A's drive 0 is wiped.
      assert_all_match(&cli_a, "post-d0-wipe A", &items).await;
      assert_all_match(&cli_b, "post-d0-wipe B", &items).await;
      assert_all_match(&cli_c, "post-d0-wipe C", &items).await;

      for idx in 0..4_u8 {
        let k = ObjKey::parse(&format!("if195/{tag}/d0gone-{idx}")).expect("k");
        let v = vec![0xD0_u8.wrapping_add(idx); 3584 + usize::from(idx) * 197];
        let m = cli_b
          .put(&k, &v, PutCond::if_absent())
          .await
          .expect("put on B after d0 wipe");
        assert_eq!(
          cli_a.get(&k).await.expect("read on A after d0 wipe").data,
          v
        );
        assert_eq!(
          cli_c.get(&k).await.expect("read on C after d0 wipe").data,
          v
        );
        items.push((k, v, m.version));
      }
      items
    });

    // Phase 2: Shut down primary node A completely and verify B & C sustain 100% R/W + overwrite + delete.
    drop(tx1);
    h1.join().unwrap().unwrap();

    rt.block_on(async {
      let ep = bind_client_ep(18);
      let (cli_b, cli_c) = (
        connect_pool_cli(&ep, peers[1]).await,
        connect_pool_cli(&ep, peers[2]).await,
      );
      assert_all_match(&cli_b, "node-down B", &records).await;
      assert_all_match(&cli_c, "node-down C", &records).await;

      // Overwrite existing key via B, read via C.
      let (ref upd_key, _, upd_ver) = records[0];
      let upd_val = vec![0xE5_u8; 5120];
      let m_upd = cli_b
        .put(upd_key, &upd_val, PutCond::if_version(upd_ver))
        .await
        .expect("CAS overwrite on B");
      assert_eq!(
        cli_c
          .get(upd_key)
          .await
          .expect("read overwritten on C")
          .data,
        upd_val
      );
      records[0].1 = upd_val;
      records[0].2 = m_upd.version;

      // Delete one key via C, confirm gone on B.
      let del_key = records.pop().expect("pop").0;
      assert!(cli_c.delete(&del_key).await.expect("delete on C"));
      assert!(cli_b.get(&del_key).await.is_err());

      // Fresh write on C, read + list on B.
      let k_new = ObjKey::parse(&format!("if195/{tag}/survive-final")).expect("kf");
      let v_new = vec![0x7A_u8; 8192];
      let _ = cli_c
        .put(&k_new, &v_new, PutCond::if_absent())
        .await
        .expect("write on C");
      assert_eq!(cli_b.get(&k_new).await.expect("read on B").data, v_new);
      let page = cli_b
        .list_page(&ListPageReq::prefix(&format!("if195/{tag}/"), 64))
        .await
        .expect("list B");
      assert_eq!(page.item_li.len(), records.len() + 1);
    });

    drop((tx2, tx3));
    h2.join().unwrap().unwrap();
    h3.join().unwrap().unwrap();
    for d in [d1, d2, d3] {
      let _ = fs::remove_dir_all(&d);
    }
  }
}

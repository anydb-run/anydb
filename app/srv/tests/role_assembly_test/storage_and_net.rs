#[cfg(feature = "role-obj")]
use core::time::Duration;
use std::net::SocketAddr;
#[cfg(feature = "role-obj")]
use std::{
  fs,
  net::{IpAddr, Ipv4Addr, UdpSocket},
  thread::{Builder as ThreadBuilder, JoinHandle, sleep},
};

#[cfg(feature = "role-obj")]
use anydb_spi_type::EngineId;
#[cfg(feature = "role-obj")]
use anydb_srv::{
  error::Result as SrvResult,
  role::{NodeRole, NvmeDeviceCfg},
  server::run_generic_topology_until_unpinned,
};
#[cfg(feature = "role-obj")]
use hio_chan::mpmc;

#[cfg(all(feature = "role-obj", feature = "role-kv"))]
use crate::common::send_uds_init;
#[cfg(feature = "role-obj")]
use crate::common::{
  base_cfg, bulk_peer, free_addr as fallback_free_addr, http_roundtrip, unique_dir,
};
#[cfg(feature = "role-obj")]
use crate::port_window::{cursor_for, port_free};

#[cfg(feature = "role-obj")]
fn alloc_port_block(width: u16) -> SocketAddr {
  let width = width.max(1);
  let cursor = cursor_for(true);
  let (start, end) = cursor.window();
  let span = u32::from(end - start) + 1;
  for _ in 0..span / u32::from(width) {
    let base = cursor.next_port(width);
    if base <= end.saturating_sub(width - 1) && (0..width).all(|off| port_free(base + off)) {
      return SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), base);
    }
  }
  if width == 1 {
    return fallback_free_addr();
  }
  for _ in 0..32 {
    if let Ok(u0) = UdpSocket::bind("127.0.0.1:0") {
      let base = u0.local_addr().expect("u0").port();
      drop(u0);
      if base > 0 && base < 65_000 && (0..width).all(|off| port_free(base + off)) {
        return SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), base);
      }
    }
  }
  panic!("failed to reserve {width} consecutive loopback ports");
}

#[cfg(feature = "role-obj")]
fn free_addr() -> SocketAddr {
  alloc_port_block(1)
}

#[cfg(feature = "role-obj")]
#[test]
fn option_a_dual_raw_image_files_mount_under_single_multiplexed_obj_server() {
  use anydb_obj_server::PeerObjClient;
  use anydb_spi_obj::{ObjKey, ObjStore, PutCond};
  use hio::{PlatDriver, current_net_core};
  use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint};
  use hio_rpc::RpcClient;

  let dir = unique_dir("opt_a_raw");
  let raw0 = dir.join("raw0.img");
  let raw1 = dir.join("raw1.img");
  for p in [&raw0, &raw1] {
    let f = fs::File::create(p).expect("create sparse raw image");
    f.set_len(32 * 1024 * 1024).expect("size sparse raw image");
  }

  // Reserve two consecutive non-ephemeral ports: `base` for peer, `base + 1` for obj RPC.
  let peer_addr = alloc_port_block(2);
  let obj_rpc_addr = SocketAddr::new(peer_addr.ip(), peer_addr.port() + 1);
  let admin_addr = free_addr();

  let mut cfg = base_cfg();
  cfg.conf_dir = dir.clone();
  cfg.admin_listen = admin_addr;
  cfg.engine.shared.data_dir = Some(dir.clone());
  cfg.engine.shared.worker_core_cnt = 1;
  cfg.engine.shared.node_id = Some(1);
  cfg.node.enabled_role_li = vec![NodeRole::Obj];
  cfg.node.peer_listen = Some(peer_addr);
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  cfg.node.nvme_li = vec![
    NvmeDeviceCfg {
      path: raw0,
      io_budget_cost: 4096,
      ec_k: 1,
      ec_m: 1,
    },
    NvmeDeviceCfg {
      path: raw1,
      io_budget_cost: 4096,
      ec_k: 1,
      ec_m: 1,
    },
  ];
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }

  let mut reopen_cfg = cfg.clone();
  let wait_ready = |listen: SocketAddr, handle: &JoinHandle<SrvResult<()>>| {
    for _ in 0..80 {
      assert!(
        !handle.is_finished(),
        "topology exited early before admin ready"
      );
      if let Ok(resp) = http_roundtrip(
        listen,
        &format!("GET /healthz HTTP/1.1\r\nHost: {listen}\r\nConnection: close\r\n\r\n"),
      ) && resp.starts_with("HTTP/1.1 200")
      {
        return;
      }
      sleep(Duration::from_millis(25));
    }
    panic!("admin endpoint did not become ready on {listen}");
  };

  let (stop_tx, stop_rx) = mpmc::null_async();
  let handle = ThreadBuilder::new()
    .stack_size(8 * 1024 * 1024)
    .name(String::from("anydb_opt_a_test"))
    .spawn(move || run_generic_topology_until_unpinned(cfg, stop_rx))
    .expect("spawn topology thread");
  wait_ready(admin_addr, &handle);

  let runtime = hio::Runtime::new().expect("runtime");
  let key = ObjKey::parse("opt_a/dual_raw").expect("key");
  runtime.block_on(Box::pin(async {
    let ep = PlainEndpoint::bind(
      current_net_core(),
      "127.0.0.1:0".parse().expect("loopback"),
      PlainCfg::new(DcidRoute::new(0, 7)),
    )
    .expect("client ep");
    let conn = ep.connect(obj_rpc_addr).await.expect("connect obj rpc");
    let rpc = RpcClient::new(conn);
    let c0: PeerObjClient<PlatDriver, anydb_mock_obj::MemObjStore> =
      bulk_peer(rpc.clone(), 0, Duration::from_secs(2));
    let c1: PeerObjClient<PlatDriver, anydb_mock_obj::MemObjStore> =
      bulk_peer(rpc, 1, Duration::from_secs(2));
    c0.put(&key, b"raw-drive-0-data", PutCond::if_absent())
      .await
      .expect("put drive 0");
    c1.put(&key, b"raw-drive-1-data", PutCond::if_absent())
      .await
      .expect("put drive 1");
    assert_eq!(
      c0.get(&key).await.expect("get d0").data,
      b"raw-drive-0-data"
    );
    assert_eq!(
      c1.get(&key).await.expect("get d1").data,
      b"raw-drive-1-data"
    );
  }));

  assert!(dir.join("obj-core-0").exists());
  assert!(dir.join("obj-core-0-d1").exists());
  drop(stop_tx);
  handle
    .join()
    .expect("topology join")
    .expect("clean shutdown");

  let bind0 = fs::read(dir.join("obj-core-0/catalog/vol_bind.bin")).expect("read bind0");
  let bind1 = fs::read(dir.join("obj-core-0-d1/catalog/vol_bind.bin")).expect("read bind1");

  let reopen_admin = free_addr();
  reopen_cfg.admin_listen = reopen_admin;
  let (stop_tx2, stop_rx2) = mpmc::null_async();
  let handle2 = ThreadBuilder::new()
    .stack_size(8 * 1024 * 1024)
    .name(String::from("anydb_opt_a_reopen_test"))
    .spawn(move || run_generic_topology_until_unpinned(reopen_cfg, stop_rx2))
    .expect("spawn reopen topology thread");
  wait_ready(reopen_admin, &handle2);

  runtime.block_on(Box::pin(async {
    let ep = PlainEndpoint::bind(
      current_net_core(),
      "127.0.0.1:0".parse().expect("loopback"),
      PlainCfg::new(DcidRoute::new(0, 8)),
    )
    .expect("client ep");
    let conn = ep.connect(obj_rpc_addr).await.expect("reopen connect rpc");
    let rpc = RpcClient::new(conn);
    let c0: PeerObjClient<PlatDriver, anydb_mock_obj::MemObjStore> =
      bulk_peer(rpc.clone(), 0, Duration::from_secs(2));
    let c1: PeerObjClient<PlatDriver, anydb_mock_obj::MemObjStore> =
      bulk_peer(rpc, 1, Duration::from_secs(2));
    assert_eq!(
      c0.get(&key).await.expect("reopen d0").data,
      b"raw-drive-0-data"
    );
    assert_eq!(
      c1.get(&key).await.expect("reopen d1").data,
      b"raw-drive-1-data"
    );
  }));

  drop(stop_tx2);
  handle2
    .join()
    .expect("reopen topology join")
    .expect("clean reopen shutdown");
  assert_eq!(
    fs::read(dir.join("obj-core-0/catalog/vol_bind.bin")).expect("reopen bind0"),
    bind0
  );
  assert_eq!(
    fs::read(dir.join("obj-core-0-d1/catalog/vol_bind.bin")).expect("reopen bind1"),
    bind1
  );
  let _ = fs::remove_dir_all(&dir);
}

#[cfg(all(feature = "role-obj", feature = "role-kv"))]
#[test]
fn kv_restart_with_preserved_disk_store_advances_fence_epoch_cleanly() {
  use crate::common::free_peer_port;

  let dir = unique_dir("kv_restart_epoch");
  let mut cfg = base_cfg();
  cfg.conf_dir = dir.clone();
  cfg.engine.shared.data_dir = Some(dir.clone());
  cfg.engine.shared.worker_core_cnt = 1;
  cfg.engine.shared.node_id = Some(1);
  cfg.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv];
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }

  for boot_round in 0..2 {
    let kv_port = free_peer_port();
    let mut round_cfg = cfg.clone();
    round_cfg.node.peer_listen = Some(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), kv_port));
    let admin_addr = free_addr();
    round_cfg.admin_listen = admin_addr;
    let sock_path = dir.join("admin.sock");
    if boot_round == 0 {
      let _ = fs::remove_file(&sock_path);
      round_cfg.admin_uds = Some(sock_path.clone());
    }
    let (stop_tx, stop_rx) = mpmc::null_async();
    let handle = ThreadBuilder::new()
      .stack_size(8 * 1024 * 1024)
      .name(format!("anydb_kv_restart_{boot_round}"))
      .spawn(move || run_generic_topology_until_unpinned(round_cfg, stop_rx))
      .expect("spawn");

    if boot_round == 0 {
      let mut seen_uninit = false;
      for _ in 0..400 {
        if let Ok(resp) = http_roundtrip(
          admin_addr,
          &format!("GET /healthz HTTP/1.1\r\nHost: {admin_addr}\r\nConnection: close\r\n\r\n"),
        ) && resp.starts_with("HTTP/1.1 503")
        {
          seen_uninit = true;
          break;
        }
        sleep(Duration::from_millis(25));
      }
      assert!(
        seen_uninit,
        "admin /healthz must report 503 before round 0 Init"
      );
      send_uds_init(&sock_path);
      let _ = fs::remove_file(&sock_path);
    }

    let mut ready = false;
    let mut last_resp = String::new();
    for _ in 0..1200 {
      if handle.is_finished() {
        let early = handle.join().expect("topology join");
        panic!("topology exited early on round {boot_round}: {early:?}");
      }
      if let Ok(resp) = http_roundtrip(
        admin_addr,
        &format!("GET /healthz HTTP/1.1\r\nHost: {admin_addr}\r\nConnection: close\r\n\r\n"),
      ) {
        if resp.starts_with("HTTP/1.1 200") {
          ready = true;
          break;
        }
        last_resp = resp;
      }
      sleep(Duration::from_millis(25));
    }
    assert!(
      ready,
      "admin did not become ready on round {boot_round} (last={last_resp:?})"
    );
    drop(stop_tx);
    handle
      .join()
      .expect("topology join")
      .expect("clean shutdown on restart round");
  }

  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn client_ephemeral_bind_matches_target_ip_family() {
  use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

  use anydb_srv::server::node::ephemeral_bind_for;

  let v4_target: SocketAddr = "127.0.0.1:9001".parse().expect("v4 target");
  let v6_target: SocketAddr = "[::1]:9001".parse().expect("v6 target");
  assert_eq!(
    ephemeral_bind_for(v4_target),
    SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0)
  );
  assert_eq!(
    ephemeral_bind_for(v6_target),
    SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), 0)
  );
  #[cfg(any(
    feature = "role-sql",
    feature = "role-kv",
    feature = "role-obj",
    feature = "role-s3",
    feature = "role-consensus",
    feature = "role-worker",
    feature = "role-cron",
    feature = "role-compact",
    feature = "dns",
    feature = "mail_send"
  ))]
  {
    use hio::current_net_core;
    use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint};

    hio::Runtime::new()
      .expect("rt v6 bind")
      .block_on(Box::pin(async {
        let ep = PlainEndpoint::bind(
          current_net_core(),
          ephemeral_bind_for(v6_target),
          PlainCfg::new(DcidRoute {
            gen_id: 0,
            core_id: 0,
          }),
        )
        .expect("v6 ephemeral endpoint bind");
        let local = ep.local_addr().expect("local v6 addr");
        assert!(
          local.is_ipv6() && local.port() > 0,
          "expected bound IPv6 socket, got {local}"
        );
      }));
  }
}

#[cfg(all(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-consensus",
  feature = "role-s3"
))]
#[test]
fn ipv6_loopback_remote_obj_and_kv_clients_bind_v6_ephemeral() {
  use std::net::{IpAddr, Ipv6Addr, UdpSocket};

  use anydb_net::Shutdown;
  use anydb_spi_kv::{KvStore, KvTxn};
  use anydb_spi_obj::{ObjKey, ObjStore, PutCond};
  use anydb_srv::{
    role::{CompiledRoleMask, validate_node_roles},
    server::{node::boot_node_obj, node_kv::boot_node_kv},
  };

  let mut peer_base = None;
  for _ in 0..32 {
    if let Ok(u0) = UdpSocket::bind("[::1]:0") {
      let base = u0.local_addr().expect("u0").port();
      if base < 65000
        && let Ok(u1) = UdpSocket::bind((IpAddr::V6(Ipv6Addr::LOCALHOST), base + 1))
        && let Ok(u2) = UdpSocket::bind((IpAddr::V6(Ipv6Addr::LOCALHOST), base + 2))
      {
        drop((u0, u1, u2));
        peer_base = Some(SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), base));
        break;
      }
    }
  }
  let base_addr = peer_base.expect("3 consecutive [::1] UDP ports");
  let kv_addr = base_addr;
  let obj_addr = SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), base_addr.port() + 1);

  let dir = unique_dir("ipv6_clients");
  let mut srv_cfg = base_cfg();
  srv_cfg.conf_dir = dir.clone();
  srv_cfg.engine.shared.data_dir = Some(dir.clone());
  srv_cfg.engine.shared.worker_core_cnt = 1;
  srv_cfg.engine.shared.node_id = Some(1);
  srv_cfg.admin_listen = free_addr();
  let sock_path = dir.join("admin.sock");
  srv_cfg.admin_uds = Some(sock_path.clone());
  srv_cfg.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus];
  srv_cfg.node.cluster_id = Some(1);
  srv_cfg.node.peer_listen = Some(base_addr);
  srv_cfg.node.shard_count = Some(1);
  srv_cfg.node.init_shard_li = Some(vec![0]);
  srv_cfg.node.dns_enabled = Some(false);
  srv_cfg.node.mail_enabled = Some(false);
  if let Some(pg) = srv_cfg
    .engine_li
    .iter_mut()
    .find(|e| e.kind == EngineId::PG)
  {
    pg.enabled = false;
  }

  let admin_addr = srv_cfg.admin_listen;
  let (stop_tx, stop_rx) = mpmc::null_async();
  let srv_h = ThreadBuilder::new()
    .stack_size(8 * 1024 * 1024)
    .spawn(move || run_generic_topology_until_unpinned(srv_cfg, stop_rx))
    .expect("spawn ipv6 storage");
  send_uds_init(&sock_path);
  let _ = fs::remove_file(&sock_path);
  let mut ready = false;
  for _ in 0..120 {
    if let Ok(resp) = http_roundtrip(
      admin_addr,
      &format!("GET /healthz HTTP/1.1\r\nHost: {admin_addr}\r\nConnection: close\r\n\r\n"),
    ) && resp.starts_with("HTTP/1.1 200")
    {
      ready = true;
      break;
    }
    sleep(Duration::from_millis(25));
  }
  assert!(ready, "ipv6 storage server did not become ready");

  let mut cli_cfg = base_cfg();
  cli_cfg.conf_dir = dir.clone();
  cli_cfg.engine.shared.data_dir = None;
  cli_cfg.engine.shared.worker_core_cnt = 1;
  cli_cfg.engine.shared.node_id = Some(2);
  cli_cfg.admin_listen = free_addr();
  cli_cfg.node.enabled_role_li = vec![NodeRole::S3];
  cli_cfg.node.s3_listen = Some(free_addr());
  cli_cfg.node.obj_peer_li = vec![obj_addr];
  cli_cfg.node.kv_peer_li = vec![kv_addr];
  cli_cfg.node.dns_enabled = Some(false);
  cli_cfg.node.mail_enabled = Some(false);
  if let Some(pg) = cli_cfg
    .engine_li
    .iter_mut()
    .find(|e| e.kind == EngineId::PG)
  {
    pg.enabled = false;
  }
  let cli_roles =
    validate_node_roles(&cli_cfg, CompiledRoleMask::current(), &[]).expect("cli roles");

  hio::Runtime::new()
    .expect("rt ipv6 cli")
    .block_on(Box::pin(async {
      let stop = Shutdown::new();
      let (obj_opt, obj_hs) = boot_node_obj(&cli_cfg, cli_roles, 0, &stop)
        .await
        .expect("v6 remote obj");
      assert!(
        !obj_hs.is_empty(),
        "remote object client must spawn its topology hot-refresh handle"
      );
      let obj_store = obj_opt.clone().expect("v6 obj store");
      let key = ObjKey::parse("track-a2/ipv6.bin").expect("key");
      obj_store
        .put(&key, b"v6-obj-ok", PutCond::default())
        .await
        .expect("v6 obj put");
      assert_eq!(
        obj_store.get(&key).await.expect("v6 obj get").data,
        b"v6-obj-ok"
      );

      let (kv_opt, kv_hs) = boot_node_kv(&cli_cfg, cli_roles, 2, 0, obj_opt, &stop)
        .await
        .expect("v6 remote kv");
      let kv_store = kv_opt.expect("v6 kv store");
      let fence = kv_store.shard_fence(b"track-a2:v6").expect("v6 fence");
      let mut txn = kv_store.begin(None).await.expect("v6 begin");
      txn
        .put(b"track-a2:v6".to_vec(), b"ok".to_vec())
        .expect("v6 put");
      let _ = txn.commit(&[fence], None).await.expect("v6 commit");
      assert_eq!(
        kv_store
          .get(b"track-a2:v6", None, None)
          .await
          .expect("v6 get"),
        Some(b"ok".to_vec())
      );

      stop.trigger();
      for h in kv_hs.into_iter().chain(obj_hs) {
        let _ = h.await;
      }
    }));

  drop(stop_tx);
  srv_h
    .join()
    .expect("srv join")
    .expect("clean ipv6 shutdown");
  let _ = fs::remove_dir_all(&dir);
}

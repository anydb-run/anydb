//! Integration tests for `node_obj` local EC pool multi-path config alignment and
//! runtime `ObjPeerConn` `BULK`-plane endpoint hot refresh (`G11`).

#![cfg(feature = "role-obj")]

#[path = "g11_node_obj_hot_refresh_test/support.rs"]
mod support;

use core::time::Duration;
use std::{
  error::Error,
  fs,
  net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, UdpSocket},
  rc::Rc,
};

use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_obj_server::ObjRpcServer;
use anydb_spi_obj::{ObjKey, ObjStore, PutCond};
use anydb_spi_type::{
  NetClass as SpiNetClass, NodeEndpoint, NodeEndpointSet, PlaneMask as SpiPlaneMask,
};
use anydb_srv::{
  role::{CompiledRoleMask, NodeRole, NvmeDeviceCfg, ResolvedRoles, validate_node_roles},
  server::node_obj::{boot_node_obj, local_ec_pool_mp_cfg},
};
use hio::{PlatDriver, Runtime, spawn_local, time::timeout};
use hio_quic_plain::PlainConn;
use hio_rpc::{
  EcfBlestPathSelector, MultiPathCfg, MultiPathRpcClient, PathMeta, PathState, Plane, PlaneMask,
  SchedMode,
};
use support::{TIMEOUT, TempDir, TestRes, base_cfg, free_peer_block, server_ep, v4_loopback};

#[test]
fn local_ec_pool_mp_cfg_aligns_with_bulk_mp_cfg_and_multicore_boot() -> TestRes {
  let cfg = local_ec_pool_mp_cfg();
  let expected = MultiPathCfg {
    fail_threshold: 1,
    bulk_sched: SchedMode::BandwidthWeighted,
    ..MultiPathCfg::default()
  };
  assert_eq!(cfg, expected);
  assert_eq!(cfg.fail_threshold, 1);
  assert_eq!(cfg.sched_for(Plane::Bulk), SchedMode::BandwidthWeighted);

  let runtime = Runtime::new()?;
  runtime.block_on(Box::pin(async {
    // Verify fail_threshold=1 trips the circuit breaker after a single recorded failure.
    let ep_a = server_ep(v4_loopback(), 10)?;
    let addr_a = ep_a.local_addr()?;
    let srv_a = Rc::new(ObjRpcServer::new(ep_a, MemObjStore::new()));
    let srv_a_run = Rc::clone(&srv_a);
    let _task_a = spawn_local(async move {
      let _ = srv_a_run.serve().await;
    });
    let ep_b = server_ep(v4_loopback(), 11)?;
    let addr_b = ep_b.local_addr()?;
    let srv_b = Rc::new(ObjRpcServer::new(ep_b, MemObjStore::new()));
    let srv_b_run = Rc::clone(&srv_b);
    let _task_b = spawn_local(async move {
      let _ = srv_b_run.serve().await;
    });

    let cli_ep = server_ep(v4_loopback(), 12)?;
    let conn_a = cli_ep.connect(addr_a).await?;
    let conn_b = cli_ep.connect(addr_b).await?;
    let mp = MultiPathRpcClient::<PlainConn<PlatDriver>>::new(
      local_ec_pool_mp_cfg(),
      EcfBlestPathSelector::new(),
    );
    let s0 = mp.add_path(
      PathMeta::new(addr_a).with_planes(PlaneMask::BULK),
      conn_a.clone(),
    )?;
    let _s1 = mp.add_path(
      PathMeta::new(addr_b).with_planes(PlaneMask::BULK),
      conn_b.clone(),
    )?;
    mp.record_failure_at(s0, hio_exec::now_ns(), false);
    let views = mp.slot_views(Plane::Bulk);
    assert_eq!(views[0].state, PathState::CircuitOpen);
    assert_ne!(views[1].state, PathState::CircuitOpen);
    conn_a.close().await;
    conn_b.close().await;
    srv_a.begin_drain();
    srv_b.begin_drain();

    // Boot core 0 and core 1 with two peer_listen_li addresses to exercise
    // connect_local_ec_pool_multipath through boot_node_obj.
    let dir = TempDir::new("mp-boot")?;
    let nvme0 = dir.path().join("nvme0");
    // Pool startup validates that every configured directory drive already exists.
    fs::create_dir_all(&nvme0)?;
    let p0 = free_peer_block(IpAddr::V4(Ipv4Addr::LOCALHOST))?;
    let p1 = free_peer_block(IpAddr::V4(Ipv4Addr::LOCALHOST))?;
    let mut node_cfg = base_cfg()?;
    node_cfg.conf_dir = dir.path().to_path_buf();
    node_cfg.engine.shared.data_dir = Some(dir.path().to_path_buf());
    node_cfg.engine.shared.worker_core_cnt = 2;
    node_cfg.engine.shared.node_id = Some(1);
    node_cfg.node.enabled_role_li = vec![NodeRole::Obj];
    node_cfg.node.peer_listen = Some(p0);
    node_cfg.dir_services.peer_listen_li = vec![p0, p1];
    node_cfg.dir_services.advertise_endpoint_li = Some(NodeEndpointSet::new([
      NodeEndpoint::new(p0, SpiNetClass::Private, SpiPlaneMask::ALL, 1, 300)?,
      NodeEndpoint::new(p1, SpiNetClass::Private, SpiPlaneMask::ALL, 2, 100)?,
    ])?);
    node_cfg.node.nvme_li = vec![NvmeDeviceCfg {
      path: nvme0,
      io_budget_cost: 4096,
      ec_k: 1,
      ec_m: 0,
    }];
    let roles = validate_node_roles(&node_cfg, CompiledRoleMask::current(), &[])?;

    let stop = Shutdown::new();
    let (core0_opt, core0_handles) = boot_node_obj(&node_cfg, roles, 0, &stop).await?;
    let core0_store = core0_opt.ok_or("core 0 obj store missing")?;
    let (core1_opt, core1_handles) = boot_node_obj(&node_cfg, roles, 1, &stop).await?;
    let core1_store = core1_opt.ok_or("core 1 obj store missing")?;

    let key = ObjKey::parse("g11/local-mp/k0").map_err(|err| err.to_string())?;
    core1_store
      .put(&key, b"via-multipath-core1", PutCond::if_absent())
      .await?;
    assert_eq!(core0_store.get(&key).await?.data, b"via-multipath-core1");
    assert_eq!(core1_store.get(&key).await?.data, b"via-multipath-core1");

    stop.trigger();
    for h in core1_handles.into_iter().chain(core0_handles) {
      let _ = timeout(TIMEOUT, h).await;
    }
    Ok::<(), Box<dyn Error>>(())
  }))
}

#[test]
fn remote_obj_pool_races_dead_paths_and_balances_families_past_max_paths() -> TestRes {
  let runtime = Runtime::new()?;
  runtime.block_on(Box::pin(async {
    let bind_addr = if UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).is_ok() {
      SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 0)
    } else {
      v4_loopback()
    };
    let srv_ep = server_ep(bind_addr, 15)?;
    let live_addr = srv_ep.local_addr()?;
    let srv = Rc::new(ObjRpcServer::new(srv_ep, MemObjStore::new()));
    let srv_run = Rc::clone(&srv);
    let _srv_task = spawn_local(async move {
      let _ = srv_run.serve().await;
    });

    let dead_cnt = if bind_addr.is_ipv6() { 8 } else { 7 };
    let mut dead_socks = Vec::with_capacity(dead_cnt);
    let mut peers = Vec::with_capacity(dead_cnt + 1);
    for _ in 0..dead_cnt {
      let sock = UdpSocket::bind(v4_loopback())?;
      peers.push(sock.local_addr()?);
      dead_socks.push(sock);
    }
    drop(dead_socks);
    peers.push(live_addr);

    let dir = TempDir::new("remote-race")?;
    let mut cfg = base_cfg()?;
    cfg.conf_dir = dir.path().to_path_buf();
    cfg.engine.shared.data_dir = None;
    cfg.engine.shared.node_id = Some(9);
    cfg.node.obj_peer_li = peers;

    let stop = Shutdown::new();
    let (store_opt, handles) = timeout(
      Duration::from_millis(900),
      boot_node_obj(&cfg, ResolvedRoles::default(), 0, &stop),
    )
    .await??;
    let store = store_opt.ok_or("remote obj store missing")?;
    let key = ObjKey::parse("g11/race/k0").map_err(|err| err.to_string())?;
    store.put(&key, b"raced-ok", PutCond::if_absent()).await?;
    assert_eq!(store.get(&key).await?.data, b"raced-ok");

    srv.begin_drain();
    stop.trigger();
    for h in handles {
      let _ = timeout(TIMEOUT, h).await;
    }
    Ok::<(), Box<dyn Error>>(())
  }))
}

#[cfg(any(
  feature = "role-consensus",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-compact",
  feature = "role-cron",
  feature = "role-worker",
  feature = "dns",
  feature = "mail_send"
))]
mod hot_refresh_cases {
  use core::time::Duration;
  use std::{
    error::Error,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    rc::Rc,
    time::Instant,
  };

  use anydb_mock_obj::MemObjStore;
  use anydb_net::Shutdown;
  use anydb_obj_server::{ObjPeerConn, ObjRpcServer, PeerObjClient};
  use anydb_spi_cluster::{MemberState, NodeRoleMask};
  use anydb_spi_obj::{ObjKey, ObjStore, PutCond};
  use anydb_spi_type::{
    Locality, NetClass as SpiNetClass, NodeEndpoint, NodeEndpointSet, NodeId,
    PlaneMask as SpiPlaneMask,
  };
  use anydb_srv::server::{
    node_obj::{
      ObjPeerHotRefresher, boot_node_obj, spawn_obj_topo_coord_refresh_loop,
      spawn_obj_topo_refresh_loop,
    },
    node_topo::{MemberUpdate, NodeTopoCoord},
  };
  use hio::{
    PlatDriver, Runtime, spawn_local,
    time::{sleep, timeout},
  };
  use hio_rpc::{PathMeta, PlaneMask};

  use super::support::{
    TIMEOUT, TempDir, TestRes, free_peer_block, remote_obj_cfg, server_ep,
    topo::{
      bulk_ep, ipv6_loopback_available, member_with, member_with_state, snap_with,
      spawn_mock_topo_server, v6_loopback,
    },
    v4_loopback,
  };

  #[test]
  fn obj_peer_hot_refresher_scales_switches_and_preserves_empty_or_non_bulk() -> TestRes {
    let runtime = Runtime::new()?;
    runtime.block_on(Box::pin(async {
      let backing = MemObjStore::new();
      let ep_a = server_ep(v4_loopback(), 20)?;
      let addr_a = ep_a.local_addr()?;
      let srv_a = Rc::new(ObjRpcServer::new(ep_a, backing.clone()));
      let srv_a_run = Rc::clone(&srv_a);
      let _task_a = spawn_local(async move {
        let _ = srv_a_run.serve().await;
      });

      let ep_b = server_ep(v4_loopback(), 21)?;
      let addr_b = ep_b.local_addr()?;
      let srv_b = Rc::new(ObjRpcServer::new(ep_b, backing.clone()));
      let srv_b_run = Rc::clone(&srv_b);
      let _task_b = spawn_local(async move {
        let _ = srv_b_run.serve().await;
      });

      let v6_pair = if ipv6_loopback_available() {
        let ep_v6 = server_ep(v6_loopback(), 22)?;
        let addr_v6 = ep_v6.local_addr()?;
        let srv_v6 = Rc::new(ObjRpcServer::new(ep_v6, backing));
        let srv_v6_run = Rc::clone(&srv_v6);
        let _task_v6 = spawn_local(async move {
          let _ = srv_v6_run.serve().await;
        });
        Some((addr_v6, srv_v6))
      } else {
        None
      };

      let cli_ep = Rc::new(server_ep(v4_loopback(), 23)?);
      let conn_a = cli_ep.connect(addr_a).await?;
      let peer_conn = Rc::new(ObjPeerConn::with_bulk_conns(
        Rc::clone(&cli_ep),
        vec![(
          PathMeta::new(addr_a)
            .with_planes(PlaneMask::BULK)
            .with_weight(100),
          conn_a,
        )],
      )?);
      let client: PeerObjClient<PlatDriver> =
        PeerObjClient::remote_pool_reconnect(Rc::clone(&peer_conn), TIMEOUT);

      let k0 = ObjKey::parse("g11/refresher/k0").map_err(|err| err.to_string())?;
      client.put(&k0, b"initial-a", PutCond::if_absent()).await?;

      let mut refresher = ObjPeerHotRefresher::new(0, vec![(vec![addr_a], Rc::clone(&peer_conn))]);

      // Unmatched snapshot must preserve the startup static connection.
      let unrelated = snap_with(
        1,
        vec![member_with(
          77,
          1,
          NodeEndpointSet::single(bulk_ep(addr_b, 0, 100)?)?,
        )],
      );
      assert_eq!(refresher.install_snapshot(&unrelated)?, 0);
      assert!(!peer_conn.needs_reconnect());
      assert_eq!(client.get(&k0).await?.data, b"initial-a");

      // Matching initial BULK path with only an added DATA endpoint keeps the path set intact.
      let initial_set = NodeEndpointSet::new([
        bulk_ep(addr_a, 0, 100)?,
        NodeEndpoint::new(addr_b, SpiNetClass::Private, SpiPlaneMask::DATA, 1, 100)?,
      ])?;
      let _ = refresher.install_snapshot(&snap_with(2, vec![member_with(1, 2, initial_set)]))?;
      assert_eq!(client.get(&k0).await?.data, b"initial-a");
      assert_eq!(peer_conn.bulk_path_count(), 1);
      assert_eq!(peer_conn.bulk_slot_views()[0].meta.addr, addr_a);

      // Non-BULK endpoint update must be ignored without breaking existing connections.
      let ctrl_only =
        NodeEndpointSet::from_addr(addr_b, SpiNetClass::Private, SpiPlaneMask::CONTROL)?;
      assert_eq!(
        refresher.install_snapshot(&snap_with(3, vec![member_with(1, 3, ctrl_only)]))?,
        0
      );
      assert!(!peer_conn.needs_reconnect());
      assert_eq!(client.get(&k0).await?.data, b"initial-a");

      // When all bound target members transition to MemberState::Down, preserve the live
      // connection instead of invalidating it.
      let down_set = NodeEndpointSet::single(bulk_ep(addr_b, 1, 300)?)?;
      assert_eq!(
        refresher.install_snapshot(&snap_with(
          4,
          vec![member_with_state(1, 4, MemberState::Down, down_set)],
        ))?,
        0
      );
      assert!(!peer_conn.needs_reconnect());
      assert_eq!(client.get(&k0).await?.data, b"initial-a");

      // Scale out: [addr_a] -> [addr_a, addr_b].
      let scaled_out = NodeEndpointSet::new([bulk_ep(addr_a, 0, 200)?, bulk_ep(addr_b, 1, 200)?])?;
      assert_eq!(
        refresher.install_snapshot(&snap_with(5, vec![member_with(1, 5, scaled_out)]))?,
        1
      );
      assert_eq!(client.get(&k0).await?.data, b"initial-a");
      assert_eq!(peer_conn.bulk_path_count(), 2);

      // Switch to IPv6 when available, verifying dual-stack alt_endpoint wiring.
      if let Some((addr_v6, ref srv_v6)) = v6_pair {
        let v6_only = NodeEndpointSet::single(bulk_ep(addr_v6, 2, 250)?)?;
        assert_eq!(
          refresher.install_snapshot(&snap_with(6, vec![member_with(1, 6, v6_only)]))?,
          1
        );
        assert_eq!(peer_conn.addr(), addr_v6);
        assert_eq!(client.get(&k0).await?.data, b"initial-a");
        assert_eq!(peer_conn.bulk_path_count(), 1);
        assert_eq!(peer_conn.bulk_slot_views()[0].meta.addr, addr_v6);
        srv_v6.begin_drain();
      }

      // Scale in / switch to [addr_b] and drain srv_a to confirm traffic moves to srv_b.
      let switched_b = NodeEndpointSet::single(bulk_ep(addr_b, 1, 300)?)?;
      assert_eq!(
        refresher.install_snapshot(&snap_with(7, vec![member_with(1, 7, switched_b)]))?,
        1
      );
      srv_a.begin_drain();
      assert_eq!(peer_conn.addr(), addr_b);
      assert_eq!(client.get(&k0).await?.data, b"initial-a");
      let k1 = ObjKey::parse("g11/refresher/k1").map_err(|err| err.to_string())?;
      client
        .put(&k1, b"after-switch-b", PutCond::if_absent())
        .await?;
      assert_eq!(client.get(&k1).await?.data, b"after-switch-b");
      assert_eq!(peer_conn.bulk_path_count(), 1);
      assert_eq!(peer_conn.bulk_slot_views()[0].meta.addr, addr_b);

      srv_b.begin_drain();
      Ok::<(), Box<dyn Error>>(())
    }))
  }

  #[test]
  fn node_topo_coord_hot_refresh_loop_updates_obj_peer_conn() -> TestRes {
    let runtime = Runtime::new()?;
    runtime.block_on(Box::pin(async {
      let backing = MemObjStore::new();
      let ep_a = server_ep(v4_loopback(), 30)?;
      let addr_a = ep_a.local_addr()?;
      let srv_a = Rc::new(ObjRpcServer::new(ep_a, backing.clone()));
      let srv_a_run = Rc::clone(&srv_a);
      let _task_a = spawn_local(async move {
        let _ = srv_a_run.serve().await;
      });

      let ep_b = server_ep(v4_loopback(), 31)?;
      let addr_b = ep_b.local_addr()?;
      let srv_b = Rc::new(ObjRpcServer::new(ep_b, backing));
      let srv_b_run = Rc::clone(&srv_b);
      let _task_b = spawn_local(async move {
        let _ = srv_b_run.serve().await;
      });

      let stop = Shutdown::new();
      let coord = NodeTopoCoord::new(16);
      let coord_h = coord.spawn_actor(&stop)?;
      let eps_a = NodeEndpointSet::single(bulk_ep(addr_a, 0, 100)?)?;
      let inc = coord
        .allocate_incarnation(
          NodeId::new(1),
          (Locality::default(), eps_a.clone()),
          NodeRoleMask::DATA,
          NodeRoleMask::DATA,
          true,
        )
        .await?;
      let _ = coord
        .authoritative_announce(
          MemberUpdate {
            id: NodeId::new(1),
            incarnation: inc,
            locality: Locality::default(),
            endpoint_li: eps_a,
            roles: NodeRoleMask::DATA,
            ready_roles: NodeRoleMask::DATA,
            active: true,
          },
          Vec::new(),
          16,
        )
        .await?;

      let cli_ep = Rc::new(server_ep(v4_loopback(), 32)?);
      let conn_a = cli_ep.connect(addr_a).await?;
      let meta_a = PathMeta::new(addr_a).with_planes(PlaneMask::BULK).with_weight(100);
      let peer_conn = Rc::new(ObjPeerConn::with_bulk_conns(Rc::clone(&cli_ep), vec![(meta_a, conn_a)])?);
      let client: PeerObjClient<PlatDriver> =
        PeerObjClient::remote_pool_reconnect(Rc::clone(&peer_conn), TIMEOUT);

      let refresher = ObjPeerHotRefresher::new(0, vec![(vec![addr_a], Rc::clone(&peer_conn))]);
      let refresh_h = spawn_obj_topo_coord_refresh_loop(coord.clone(), refresher, &stop)?;

      let (_, snap) = coord.snapshot().await?;
      let eps_b = NodeEndpointSet::single(bulk_ep(addr_b, 1, 200)?)?;
      assert!(coord.update_member_endpoints(NodeId::new(1), inc, eps_b, snap.ver).await?);

      let dl = Instant::now() + TIMEOUT;
      while peer_conn.addr() != addr_b {
        assert!(Instant::now() < dl, "timed out waiting for coord hot refresh");
        sleep(Duration::from_millis(10)).await;
      }

      srv_a.begin_drain();
      let key = ObjKey::parse("g11/coord-refresh/k0").map_err(|err| err.to_string())?;
      client.put(&key, b"via-coord-refresh", PutCond::if_absent()).await?;
      assert_eq!(client.get(&key).await?.data, b"via-coord-refresh");
      assert_eq!(peer_conn.bulk_slot_views()[0].meta.addr, addr_b);

      srv_b.begin_drain();
      stop.trigger();
      let _ = timeout(TIMEOUT, refresh_h).await;
      let _ = timeout(TIMEOUT, coord_h).await;
      Ok::<(), Box<dyn Error>>(())
    }))
  }

  #[test]
  fn boot_node_obj_runtime_hot_refresh_switches_bulk_endpoints_via_svc_topo() -> TestRes {
    let runtime = Runtime::new()?;
    runtime.block_on(Box::pin(async {
      let backing = MemObjStore::new();
      let ep_a = server_ep(v4_loopback(), 40)?;
      let addr_a = ep_a.local_addr()?;
      let srv_a = Rc::new(ObjRpcServer::new(ep_a, backing.clone()));
      let srv_a_run = Rc::clone(&srv_a);
      let _task_a = spawn_local(async move {
        let _ = srv_a_run.serve().await;
      });

      let ep_b = server_ep(v4_loopback(), 41)?;
      let addr_b = ep_b.local_addr()?;
      let srv_b = Rc::new(ObjRpcServer::new(ep_b, backing));
      let srv_b_run = Rc::clone(&srv_b);
      let _task_b = spawn_local(async move {
        let _ = srv_b_run.serve().await;
      });

      let stop = Shutdown::new();
      let coord = NodeTopoCoord::new(16);
      let coord_h = coord.spawn_actor(&stop)?;
      let eps_a = NodeEndpointSet::single(bulk_ep(addr_a, 0, 100)?)?;
      let inc = coord
        .allocate_incarnation(
          NodeId::new(1),
          (Locality::default(), eps_a.clone()),
          NodeRoleMask::DATA,
          NodeRoleMask::DATA,
          true,
        )
        .await?;
      let (_, snap) = coord
        .authoritative_announce(
          MemberUpdate {
            id: NodeId::new(1),
            incarnation: inc,
            locality: Locality::default(),
            endpoint_li: eps_a,
            roles: NodeRoleMask::DATA,
            ready_roles: NodeRoleMask::DATA,
            active: true,
          },
          Vec::new(),
          16,
        )
        .await?;
      let (topo_addr, topo_h, topo_stats) =
        spawn_mock_topo_server(coord.clone(), 42, &stop).await?;

      let dir = TempDir::new("boot-hot-refresh")?;
      let (cfg, roles) = remote_obj_cfg(dir.path(), vec![addr_a], vec![(1, topo_addr)])?;
      let (obj_opt, obj_handles) = boot_node_obj(&cfg, roles, 0, &stop).await?;
      let obj_store = obj_opt.ok_or("remote obj store missing")?;
      assert!(!obj_handles.is_empty());

      // The refresher binds its tracked members from the first snapshot it adopts, so wait
      // until that snapshot is installed before the member endpoints move.
      let dl_init = Instant::now() + TIMEOUT;
      while topo_stats.borrow().wait_reqs == 0 {
        assert!(Instant::now() < dl_init, "timed out waiting for initial obj hot refresh snapshot");
        sleep(Duration::from_millis(5)).await;
      }

      let k0 = ObjKey::parse("g11/boot-refresh/k0").map_err(|err| err.to_string())?;
      obj_store.put(&k0, b"before-boot-refresh", PutCond::if_absent()).await?;
      assert_eq!(obj_store.get(&k0).await?.data, b"before-boot-refresh");

      // Update member 1 endpoints in topology from [addr_a] -> [addr_b] and retire srv_a.
      let eps_b = NodeEndpointSet::single(bulk_ep(addr_b, 1, 200)?)?;
      assert!(coord.update_member_endpoints(NodeId::new(1), inc, eps_b, snap.ver).await?);
      srv_a.begin_drain();

      let dl = Instant::now() + TIMEOUT;
      let k1 = ObjKey::parse("g11/boot-refresh/k1").map_err(|err| err.to_string())?;
      loop {
        if obj_store.get(&k0).await.is_ok_and(|o| o.data == b"before-boot-refresh")
          && obj_store.put(&k1, b"after-boot-refresh", PutCond::if_absent()).await.is_ok()
        {
          break;
        }
        assert!(Instant::now() < dl, "timed out waiting for boot_node_obj hot refresh");
        sleep(Duration::from_millis(20)).await;
      }
      assert_eq!(obj_store.get(&k1).await?.data, b"after-boot-refresh");

      srv_b.begin_drain();
      stop.trigger();
      for h in obj_handles {
        let _ = timeout(TIMEOUT, h).await;
      }
      let _ = timeout(TIMEOUT, topo_h).await;
      let _ = timeout(TIMEOUT, coord_h).await;
      Ok::<(), Box<dyn Error>>(())
    }))
  }

  #[test]
  fn boot_node_obj_runtime_hot_refresh_handles_base_peer_listen_offset() -> TestRes {
    let runtime = Runtime::new()?;
    runtime.block_on(Box::pin(async {
      let p_a = free_peer_block(IpAddr::V4(Ipv4Addr::LOCALHOST))?;
      let p_b = free_peer_block(IpAddr::V4(Ipv4Addr::LOCALHOST))?;
      let obj_a = SocketAddr::new(p_a.ip(), p_a.port() + 1);
      let obj_b = SocketAddr::new(p_b.ip(), p_b.port() + 1);

      let backing = MemObjStore::new();
      let ep_a = server_ep(obj_a, 50)?;
      let srv_a = Rc::new(ObjRpcServer::new(ep_a, backing.clone()));
      let srv_a_run = Rc::clone(&srv_a);
      let _task_a = spawn_local(async move {
        let _ = srv_a_run.serve().await;
      });

      let ep_b = server_ep(obj_b, 51)?;
      let srv_b = Rc::new(ObjRpcServer::new(ep_b, backing));
      let srv_b_run = Rc::clone(&srv_b);
      let _task_b = spawn_local(async move {
        let _ = srv_b_run.serve().await;
      });

      let stop = Shutdown::new();
      let coord = NodeTopoCoord::new(16);
      let coord_h = coord.spawn_actor(&stop)?;
      let ep_set_a = NodeEndpointSet::from_addr(p_a, SpiNetClass::Private, SpiPlaneMask::ALL)?;
      let inc = coord
        .allocate_incarnation(
          NodeId::new(1),
          (Locality::default(), ep_set_a.clone()),
          NodeRoleMask::DATA,
          NodeRoleMask::DATA,
          true,
        )
        .await?;
      let (_, snap) = coord
        .authoritative_announce(
          MemberUpdate {
            id: NodeId::new(1),
            incarnation: inc,
            locality: Locality::default(),
            endpoint_li: ep_set_a,
            roles: NodeRoleMask::DATA,
            ready_roles: NodeRoleMask::DATA,
            active: true,
          },
          Vec::new(),
          16,
        )
        .await?;
      let (topo_addr, topo_h, topo_stats) =
        spawn_mock_topo_server(coord.clone(), 52, &stop).await?;

      let dir = TempDir::new("boot-offset-refresh")?;
      let (cfg, roles) = remote_obj_cfg(dir.path(), vec![obj_a], vec![(1, topo_addr)])?;
      let (obj_opt, obj_handles) = boot_node_obj(&cfg, roles, 0, &stop).await?;
      let obj_store = obj_opt.ok_or("remote obj store missing")?;

      // The refresher derives its `peer_listen+1` binding from the first adopted snapshot,
      // so wait for that snapshot to be installed before moving the member to `p_b`.
      let dl_init = Instant::now() + TIMEOUT;
      while topo_stats.borrow().wait_reqs == 0 {
        assert!(Instant::now() < dl_init, "timed out waiting for initial obj hot refresh snapshot");
        sleep(Duration::from_millis(5)).await;
      }

      let k0 = ObjKey::parse("g11/offset-refresh/k0").map_err(|err| err.to_string())?;
      obj_store.put(&k0, b"via-offset-a", PutCond::if_absent()).await?;

      let ep_set_b = NodeEndpointSet::from_addr(p_b, SpiNetClass::Private, SpiPlaneMask::ALL)?;
      assert!(coord.update_member_endpoints(NodeId::new(1), inc, ep_set_b, snap.ver).await?);
      srv_a.begin_drain();

      let dl = Instant::now() + TIMEOUT;
      let k1 = ObjKey::parse("g11/offset-refresh/k1").map_err(|err| err.to_string())?;
      loop {
        if obj_store.get(&k0).await.is_ok_and(|o| o.data == b"via-offset-a")
          && obj_store.put(&k1, b"via-offset-b", PutCond::if_absent()).await.is_ok()
        {
          break;
        }
        assert!(Instant::now() < dl, "timed out waiting for peer_listen+1 offset hot refresh");
        sleep(Duration::from_millis(20)).await;
      }
      assert_eq!(obj_store.get(&k1).await?.data, b"via-offset-b");

      srv_b.begin_drain();
      stop.trigger();
      for h in obj_handles {
        let _ = timeout(TIMEOUT, h).await;
      }
      let _ = timeout(TIMEOUT, topo_h).await;
      let _ = timeout(TIMEOUT, coord_h).await;
      Ok::<(), Box<dyn Error>>(())
    }))
  }

  #[test]
  fn obj_hot_refresh_fails_over_past_lagging_seed_unchanged() -> TestRes {
    let runtime = Runtime::new()?;
    runtime.block_on(Box::pin(async {
      let backing = MemObjStore::new();
      let ep_a = server_ep(v4_loopback(), 60)?;
      let addr_a = ep_a.local_addr()?;
      let srv_a = Rc::new(ObjRpcServer::new(ep_a, backing.clone()));
      let srv_a_run = Rc::clone(&srv_a);
      let _task_a = spawn_local(async move {
        let _ = srv_a_run.serve().await;
      });

      let ep_b = server_ep(v4_loopback(), 61)?;
      let addr_b = ep_b.local_addr()?;
      let srv_b = Rc::new(ObjRpcServer::new(ep_b, backing));
      let srv_b_run = Rc::clone(&srv_b);
      let _task_b = spawn_local(async move {
        let _ = srv_b_run.serve().await;
      });

      let stop = Shutdown::new();
      let stale_coord = NodeTopoCoord::new(16);
      let stale_actor = stale_coord.spawn_actor(&stop)?;
      let eps_a = NodeEndpointSet::single(bulk_ep(addr_a, 0, 100)?)?;
      stale_coord.merge_snapshot(16, snap_with(1, vec![member_with(1, 1, eps_a.clone())])).await;
      let (stale_addr, stale_h, stale_stats) =
        spawn_mock_topo_server(stale_coord.clone(), 62, &stop).await?;

      let fresh_coord = NodeTopoCoord::new(16);
      let fresh_actor = fresh_coord.spawn_actor(&stop)?;
      let eps_b = NodeEndpointSet::single(bulk_ep(addr_b, 1, 200)?)?;
      fresh_coord.merge_snapshot(16, snap_with(5, vec![member_with(1, 5, eps_b)])).await;
      let (fresh_addr, fresh_h, fresh_stats) =
        spawn_mock_topo_server(fresh_coord.clone(), 63, &stop).await?;

      let cli_ep = Rc::new(server_ep(v4_loopback(), 64)?);
      let conn_a = cli_ep.connect(addr_a).await?;
      let meta_a = PathMeta::new(addr_a).with_planes(PlaneMask::BULK).with_weight(100);
      let peer_conn = Rc::new(ObjPeerConn::with_bulk_conns(Rc::clone(&cli_ep), vec![(meta_a, conn_a)])?);
      let client: PeerObjClient<PlatDriver> =
        PeerObjClient::remote_pool_reconnect(Rc::clone(&peer_conn), TIMEOUT);
      let k0 = ObjKey::parse("g11/lag-seed/k0").map_err(|err| err.to_string())?;
      client.put(&k0, b"before-lag-failover", PutCond::if_absent()).await?;

      let mut refresher = ObjPeerHotRefresher::new(0, vec![(vec![addr_a], Rc::clone(&peer_conn))]);
      let _ = refresher.install_snapshot(&snap_with(3, vec![member_with(1, 3, eps_a)]))?;
      let refresh_h = spawn_obj_topo_refresh_loop(0, vec![stale_addr, fresh_addr], refresher, &stop)?;

      let dl = Instant::now() + TIMEOUT;
      while peer_conn.addr() != addr_b {
        assert!(Instant::now() < dl, "timed out waiting for obj hot refresh to fail over past lagging seed");
        sleep(Duration::from_millis(10)).await;
      }
      assert!(stale_stats.borrow().wait_reqs >= 1);
      assert!(fresh_stats.borrow().wait_reqs >= 1);
      assert_eq!(client.get(&k0).await?.data, b"before-lag-failover");

      srv_a.begin_drain();
      srv_b.begin_drain();
      stop.trigger();
      let _ = timeout(TIMEOUT, refresh_h).await;
      for h in [stale_h, fresh_h, stale_actor, fresh_actor] {
        let _ = timeout(TIMEOUT, h).await;
      }
      Ok::<(), Box<dyn Error>>(())
    }))
  }
}

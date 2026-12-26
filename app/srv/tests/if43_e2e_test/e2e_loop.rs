use core::time::Duration;
use std::{
  fs,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  path::PathBuf,
  process,
  rc::Rc,
  thread::{Builder as ThreadBuilder, sleep as std_sleep},
};

use anydb_cli::wire::PgClient;
use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView, single_endpoint_set};
use anydb_kv_rpc::KvRpcClient;
use anydb_spi_cluster::NodeRoleMask;
use anydb_spi_kv::{KvErr, KvStore, ShardFence, WriteCond, WriteItem, WriteOp};
use anydb_spi_type::{DeadlineMs, Epoch, NetClass, NodeId, PlaneMask, ShardId};
use anydb_srv::server::{
  kv_adapter::{NodeKvBackend, NodeLocalKv, RemoteKvStore},
  node_topo::{M_SHARD_ACQUIRE, M_SHARD_DRAIN},
  run_generic_topology_until_unpinned, run_topology_until_unpinned,
};
use hio::current_net_core;
use hio_chan::mpmc;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint};
use hio_rpc::RpcClient;

use crate::common::{
  StorageCfgOpts, admin_token, free_peer_block, free_tcp_addr, http_req, pg_connect_cfg,
  query_only_sql_cfg, seed_default_pg_org_via_remote_kv, send_uds_init, shard_ctrl_rpc,
  storage_cfg, unique_dir, wait_healthz_status, with_admin_token_env,
};

#[test]
fn if43_shortest_real_cluster_e2e_loop() {
  with_admin_token_env("e2e_loop::if43_shortest_real_cluster_e2e_loop", || {
    let d1 = unique_dir("n1");
    let d2 = unique_dir("n2");
    let d3 = unique_dir("n3");
    let dq = unique_dir("q_conf");
    let p1 = free_peer_block();
    let p2 = free_peer_block();
    let p3 = free_peer_block();
    let o1 = SocketAddr::new(p1.ip(), p1.port() + 1);
    let w1 = SocketAddr::new(p1.ip(), p1.port() + 2);
    let w2 = SocketAddr::new(p2.ip(), p2.port() + 2);
    let w3 = SocketAddr::new(p3.ip(), p3.port() + 2);
    let peers12 = vec![(1, w1), (2, w2)];
    let uds1 = PathBuf::from(format!("/tmp/anydb_if43_n1_{}.sock", process::id()));
    let _ = fs::remove_file(&uds1);

    let s1_cfg_a = storage_cfg(StorageCfgOpts {
      node_id: 1,
      dir: &d1,
      peer_base: p1,
      peers: peers12.clone(),
      learner: false,
      init_shards: Some(vec![0]),
      kv_seeds: Vec::new(),
      obj_peers: Vec::new(),
      uds_path: Some(uds1.clone()),
    });
    let s2_cfg_a = storage_cfg(StorageCfgOpts {
      node_id: 2,
      dir: &d2,
      peer_base: p2,
      peers: peers12.clone(),
      learner: false,
      init_shards: Some(vec![1]),
      kv_seeds: vec![p1],
      obj_peers: vec![o1],
      uds_path: None,
    });
    let admin1_a = s1_cfg_a.admin_listen;
    let admin2_a = s2_cfg_a.admin_listen;

    let (s1_stop, s1_rx) = mpmc::null_async();
    let (s2_stop, s2_rx) = mpmc::null_async();
    let h1 = ThreadBuilder::new()
      .spawn(move || run_generic_topology_until_unpinned(s1_cfg_a, s1_rx))
      .unwrap();
    assert!(
      wait_healthz_status(admin1_a, "HTTP/1.1 503", 300),
      "n1 must reject before Init"
    );
    std_sleep(Duration::from_millis(100));
    let h2 = ThreadBuilder::new()
      .spawn(move || run_generic_topology_until_unpinned(s2_cfg_a, s2_rx))
      .unwrap();
    assert!(
      wait_healthz_status(admin2_a, "HTTP/1.1 503", 300),
      "n2 must reject before Init"
    );
    let (h1, h2) = send_uds_init(&uds1, h1, h2);
    assert!(
      wait_healthz_status(admin1_a, "HTTP/1.1 200", 300),
      "n1 must become ready"
    );
    assert!(
      wait_healthz_status(admin2_a, "HTTP/1.1 200", 300),
      "n2 must become ready"
    );

    seed_default_pg_org_via_remote_kv(vec![p1, p2]);

    // Boot standalone pure-query SQL node (`0` local drives/obj dirs).
    let pg_port_a = free_tcp_addr();
    let q_admin_a = free_tcp_addr();
    let q_cfg_a = query_only_sql_cfg(
      10,
      &dq,
      pg_port_a,
      q_admin_a,
      vec![p1, p2],
      vec![
        SocketAddr::new(p1.ip(), p1.port() + 1),
        SocketAddr::new(p2.ip(), p2.port() + 1),
      ],
    );
    let (q_stop_a, q_rx_a) = mpmc::null_async();
    let hq_a = ThreadBuilder::new()
      .spawn(move || run_topology_until_unpinned(q_cfg_a, q_rx_a))
      .unwrap();
    assert!(
      wait_healthz_status(q_admin_a, "HTTP/1.1 200", 300),
      "pure-query SQL node must become ready"
    );
    assert!(
      !dq.join("obj-core-0").exists() && !dq.join("cache-core-0").exists(),
      "pure-query node must open 0 local disk stores"
    );

    // Transactional SQL create/write on Conn A + cross-connection read on Conn B.
    let rt_sql = hio::Runtime::new().expect("rt sql");
    rt_sql.block_on(async {
      let mut conn_a = PgClient::connect(&pg_connect_cfg(pg_port_a.port()))
        .await
        .expect("conn A");
      conn_a
        .execute("CREATE TABLE e2e_items (id INT PRIMARY KEY, val TEXT)")
        .await
        .expect("create table");
      conn_a.execute("BEGIN").await.expect("begin");
      conn_a
        .execute("INSERT INTO e2e_items VALUES (1, 'alpha'), (2, 'beta')")
        .await
        .expect("insert");
      conn_a.execute("COMMIT").await.expect("commit");
      conn_a.close().await;

      let mut conn_b = PgClient::connect(&pg_connect_cfg(pg_port_a.port()))
        .await
        .expect("conn B");
      let rows = conn_b
        .query("SELECT val FROM e2e_items ORDER BY id")
        .await
        .expect("cross-conn select");
      assert_eq!(rows.row_cnt(), 2);
      assert_eq!(rows.row_li[0][0].as_deref(), Some(b"alpha".as_slice()));
      assert_eq!(rows.row_li[1][0].as_deref(), Some(b"beta".as_slice()));
      conn_b.close().await;
    });

    // Restart all nodes and verify durable SQL readback across restart.
    // Shut down pure-query SQL node cleanly while storage backends are still alive, then stop remote KV before Obj host.
    drop(q_stop_a);
    hq_a.join().unwrap().unwrap();
    drop(s2_stop);
    h2.join().unwrap().unwrap();
    drop(s1_stop);
    h1.join().unwrap().unwrap();

    let s1_cfg_b = storage_cfg(StorageCfgOpts {
      node_id: 1,
      dir: &d1,
      peer_base: p1,
      peers: peers12.clone(),
      learner: false,
      init_shards: Some(vec![0]),
      kv_seeds: Vec::new(),
      obj_peers: Vec::new(),
      uds_path: None,
    });
    let s2_cfg_b = storage_cfg(StorageCfgOpts {
      node_id: 2,
      dir: &d2,
      peer_base: p2,
      peers: peers12.clone(),
      learner: false,
      init_shards: Some(vec![1]),
      kv_seeds: vec![p1],
      obj_peers: vec![o1],
      uds_path: None,
    });
    let admin1_b = s1_cfg_b.admin_listen;
    let admin2_b = s2_cfg_b.admin_listen;
    let (s1_stop_b, s1_rx_b) = mpmc::null_async();
    let (s2_stop_b, s2_rx_b) = mpmc::null_async();
    let h1_b = ThreadBuilder::new()
      .spawn(move || run_generic_topology_until_unpinned(s1_cfg_b, s1_rx_b))
      .unwrap();
    assert!(
      wait_healthz_status(admin1_b, "HTTP/1.1 503", 300),
      "restarted n1 bound admin/obj"
    );
    std_sleep(Duration::from_millis(100));
    let h2_b = ThreadBuilder::new()
      .spawn(move || run_generic_topology_until_unpinned(s2_cfg_b, s2_rx_b))
      .unwrap();
    assert!(
      wait_healthz_status(admin1_b, "HTTP/1.1 200", 400),
      "restarted n1 ready"
    );
    assert!(
      wait_healthz_status(admin2_b, "HTTP/1.1 200", 400),
      "restarted n2 ready"
    );

    let pg_port_b = free_tcp_addr();
    let q_admin_b = free_tcp_addr();
    let q_cfg_b = query_only_sql_cfg(
      10,
      &dq,
      pg_port_b,
      q_admin_b,
      vec![p1, p2],
      vec![
        SocketAddr::new(p1.ip(), p1.port() + 1),
        SocketAddr::new(p2.ip(), p2.port() + 1),
      ],
    );
    let (q_stop_b, q_rx_b) = mpmc::null_async();
    let hq_b = ThreadBuilder::new()
      .spawn(move || run_topology_until_unpinned(q_cfg_b, q_rx_b))
      .unwrap();
    assert!(
      wait_healthz_status(q_admin_b, "HTTP/1.1 200", 300),
      "restarted query node ready"
    );

    rt_sql.block_on(async {
      let mut conn_c = PgClient::connect(&pg_connect_cfg(pg_port_b.port()))
        .await
        .expect("conn C");
      let rows = conn_c
        .query("SELECT val FROM e2e_items ORDER BY id")
        .await
        .expect("durable select");
      assert_eq!(rows.row_cnt(), 2);
      assert_eq!(rows.row_li[0][0].as_deref(), Some(b"alpha".as_slice()));
      assert_eq!(rows.row_li[1][0].as_deref(), Some(b"beta".as_slice()));
      conn_c.close().await;
    });

    // Online join storage Node 3 (learner witness + 0 initial shards), expand witness to [1,2,3], drain shard 0 off Node 1 -> acquire on Node 3!
    let s3_cfg = storage_cfg(StorageCfgOpts {
      node_id: 3,
      dir: &d3,
      peer_base: p3,
      peers: peers12,
      learner: true,
      init_shards: None,
      kv_seeds: vec![p1, p2],
      obj_peers: vec![o1],
      uds_path: None,
    });
    let admin3 = s3_cfg.admin_listen;
    let (s3_stop, s3_rx) = mpmc::null_async();
    let h3 = ThreadBuilder::new()
      .spawn(move || run_generic_topology_until_unpinned(s3_cfg, s3_rx))
      .unwrap();
    assert!(
      wait_healthz_status(admin3, "HTTP/1.1 200", 300),
      "online-joined n3 ready"
    );

    let tok = admin_token();
    let add_body = format!("{{\"node_id\":3,\"addr\":\"{w3}\"}}");
    assert!(
    http_req(
      admin1_b,
      &format!("POST /api/v1/witness/add-candidate HTTP/1.1\r\nHost: {admin1_b}\r\nAuthorization: Bearer {tok}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{add_body}", add_body.len()),
    )
    .unwrap()
    .starts_with("HTTP/1.1 200")
  );
    let reconf_body =
      format!("{{\"voters\":[1,2,3],\"candidates\":[{{\"node_id\":3,\"addr\":\"{w3}\"}}]}}");
    assert!(
    http_req(
      admin1_b,
      &format!("POST /api/v1/witness/begin-reconfig HTTP/1.1\r\nHost: {admin1_b}\r\nAuthorization: Bearer {tok}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reconf_body}", reconf_body.len()),
    )
    .unwrap()
    .starts_with("HTTP/1.1 200")
  );

    let mut reconf_done = false;
    for _ in 0..400 {
      let ok1 = http_req(
      admin1_b,
      &format!(
        "GET /api/v1/witness/status HTTP/1.1\r\nHost: {admin1_b}\r\nAuthorization: Bearer {tok}\r\nConnection: close\r\n\r\n"
      ),
    )
    .is_ok_and(|st| st.contains("\"member_li\":[1,2,3]"));
      let ok3 = http_req(
      admin3,
      &format!(
        "GET /api/v1/witness/status HTTP/1.1\r\nHost: {admin3}\r\nAuthorization: Bearer {tok}\r\nConnection: close\r\n\r\n"
      ),
    )
    .is_ok_and(|st| st.contains("\"member_li\":[1,2,3]"));
      if ok1 && ok3 {
        reconf_done = true;
        break;
      }
      std_sleep(Duration::from_millis(50));
    }
    assert!(
      reconf_done,
      "witness membership did not finalize to [1,2,3] on n1 and n3"
    );

    let mut drain_resp = shard_ctrl_rpc(p1, M_SHARD_DRAIN, 0);
    for _ in 0..300 {
      if drain_resp.ok
        || !(drain_resp.err.contains("reconfiguration")
          || drain_resp.err.contains("not leader")
          || drain_resp.err.contains("unavailable")
          || drain_resp.err.contains("timed out"))
      {
        break;
      }
      std_sleep(Duration::from_millis(50));
      drain_resp = shard_ctrl_rpc(p1, M_SHARD_DRAIN, 0);
    }
    assert!(drain_resp.ok, "drain shard 0 failed: {}", drain_resp.err);
    let old_epoch = drain_resp.epoch;
    let mut acq_resp = shard_ctrl_rpc(p3, M_SHARD_ACQUIRE, 0);
    for _ in 0..400 {
      if acq_resp.ok
        || !(acq_resp.err.contains("not leader")
          || acq_resp.err.contains("held by peer")
          || acq_resp.err.contains("reconfiguration")
          || acq_resp.err.contains("acquire unavailable")
          || acq_resp.err.contains("active lease not expired")
          || acq_resp.err.contains("acquire stale epoch")
          || acq_resp.err.contains("timed out")
          || acq_resp.err.contains("no quorum"))
      {
        break;
      }
      std_sleep(Duration::from_millis(50));
      acq_resp = shard_ctrl_rpc(p3, M_SHARD_ACQUIRE, 0);
    }
    assert!(
      acq_resp.ok && acq_resp.epoch > old_epoch,
      "acquire on n3 failed: {acq_resp:?}"
    );

    // Verify old-primary Node 1 is fenced (`0` writes accepted on shard 0 at old epoch).
    let fence_rt = hio::Runtime::new().expect("rt fence");
    let old_write_ok = fence_rt.block_on(async {
      let ep = PlainEndpoint::bind(
        current_net_core(),
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        PlainCfg::new(DcidRoute::new(0, 14)),
      )
      .unwrap();
      let conn = ep.connect(p1).await.unwrap();
      let rpc = RpcClient::new(conn);
      let mut stale_topo = TopoView::default();
      let _ = stale_topo.join_member(
        NodeId(1),
        1,
        single_endpoint_set(p1, NetClass::Private, PlaneMask::ALL).unwrap(),
        NodeRoleMask::DATA,
        DeadlineMs(1),
      );
      let _ = stale_topo.activate_member(NodeId(1), 1, NodeRoleMask::DATA, DeadlineMs(2));
      let v = stale_topo.ver();
      let _ = stale_topo.set_shard_override_at_ver(
        ShardId(0),
        OwnerOverride {
          owner: NodeId(1),
          epoch: Epoch::new(old_epoch),
          expire_ms: None,
          reason: OverrideReason::Failover,
        },
        v,
      );
      let router = ClusterRouter::new(NodeId(98), 2, stale_topo).unwrap();
      let fenced_key = (0..256_u32)
        .map(|i| format!("fenced-{i}").into_bytes())
        .find(|k| router.shard_for_key(k).map(|s| s.0 == 0).unwrap_or(false))
        .expect("key on shard 0");
      let client = KvRpcClient::new(router, NodeLocalKv::default(), Duration::from_secs(2), 1);
      let _ = client.add_peer(NodeId(1), rpc);
      let store = RemoteKvStore::new(Rc::new(client)).unwrap();
      let backend = NodeKvBackend::remote(store);
      let fence = ShardFence::new(ShardId(0), NodeId(1), Epoch::new(old_epoch));
      backend
        .write_batch(
          &[fence],
          &[WriteItem {
            key: fenced_key,
            op: WriteOp::Put(b"nope".to_vec()),
            cond: WriteCond::None,
          }],
          None,
        )
        .await
    });
    assert!(
      matches!(
        old_write_ok,
        Err(KvErr::StaleEpoch { .. } | KvErr::NotOwner { .. })
      ),
      "old primary must reject stale writes with StaleEpoch/NotOwner after drain/fencing, got: {old_write_ok:?}"
    );

    // Query Node writes row 3 cleanly after shard 0 moved to Node 3 and reads back all 3 rows!
    rt_sql.block_on(async {
      let mut conn_d = PgClient::connect(&pg_connect_cfg(pg_port_b.port()))
        .await
        .expect("conn D");
      conn_d
        .execute("INSERT INTO e2e_items VALUES (3, 'gamma')")
        .await
        .expect("insert after failover");
      let rows = conn_d
        .query("SELECT val FROM e2e_items ORDER BY id")
        .await
        .expect("read after handoff");
      assert_eq!(rows.row_cnt(), 3);
      assert_eq!(rows.row_li[2][0].as_deref(), Some(b"gamma".as_slice()));
      conn_d.close().await;
    });

    drop(q_stop_b);
    hq_b.join().unwrap().unwrap();
    drop((s3_stop, s2_stop_b));
    h3.join().unwrap().unwrap();
    h2_b.join().unwrap().unwrap();
    drop(s1_stop_b);
    h1_b.join().unwrap().unwrap();

    // Backend unavailable fails pure-query SQL readiness cleanly and opens 0 local disk stores.
    let dead_pg = free_tcp_addr();
    let dead_admin = free_tcp_addr();
    let dead_q_cfg = query_only_sql_cfg(11, &dq, dead_pg, dead_admin, vec![p1, p2], Vec::new());
    let (_dead_stop, dead_rx) = mpmc::null_async();
    let err = run_topology_until_unpinned(dead_q_cfg, dead_rx)
      .expect_err("unreachable KV backend must fail pure-query SQL readiness");
    assert!(!err.to_string().is_empty());
    assert!(!dq.join("obj-core-0").exists());

    let _ = fs::remove_file(&uds1);
    for d in [d1, d2, d3, dq] {
      let _ = fs::remove_dir_all(&d);
    }
  });
}

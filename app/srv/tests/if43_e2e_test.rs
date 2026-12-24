#![cfg(all(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-consensus",
  feature = "role-sql"
))]

use core::{cell::Cell, time::Duration};
use std::{
  env, fs,
  io::{BufRead, BufReader, Read, Result as IoResult, Write},
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, TcpStream, UdpSocket},
  os::unix::net::UnixStream as StdUnixStream,
  path::{Path, PathBuf},
  process,
  rc::Rc,
  thread::{Builder as ThreadBuilder, JoinHandle, sleep as std_sleep},
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_base::TimeoutCeiling;
use anydb_cli::{
  cfg::SslMode,
  wire::{ClientCfg, PgClient},
};
use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView, single_endpoint_set};
use anydb_kv_rpc::KvRpcClient;
use anydb_net::Shutdown;
use anydb_pg_engine::{AnyDbConfig, EngineCtx};
use anydb_pg_proto::ServerSecret;
use anydb_spi_cluster::NodeRoleMask;
use anydb_spi_kv::{KvStore, ShardFence, WriteCond, WriteItem, WriteOp};
use anydb_spi_type::{DeadlineMs, EngineId, Epoch, NetClass, NodeId, PlaneMask, ShardId};
use anydb_srv::{
  config::{self, DaemonCfg, FileCfg},
  error::Result as SrvResult,
  role::{CompiledRoleMask, NodeRole, validate_node_roles},
  server::{
    admin_uds::{AdminUdsChallenge, AdminUdsRequest, AdminUdsResponse},
    kv_adapter::{NodeKvBackend, NodeLocalKv, RemoteKvStore},
    node_kv::boot_node_kv,
    node_topo::{M_SHARD_ACQUIRE, M_SHARD_DRAIN, SVC_TOPO, ShardCtrlReq, ShardCtrlResp},
    run_generic_topology_until_unpinned, run_topology_until_unpinned,
  },
};
use clap_args::clap::Command;
use hio::current_net_core;
use hio_chan::mpmc;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint};
use hio_rpc::{CallOpts, RpcClient};

thread_local! {
  static E2E_SEQ: Cell<u64> = const { Cell::new(0) };
}

fn unique_dir(tag: &str) -> PathBuf {
  let seq = E2E_SEQ.with(|c| {
    let n = c.get() + 1;
    c.set(n);
    n
  });
  let nonce = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-if43-{tag}-{}-{nonce}-{seq}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir).expect("create temp dir");
  dir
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
  panic!("failed to reserve 3 consecutive UDP ports")
}

fn base_daemon_cfg(dir: &Path) -> DaemonCfg {
  let matches = config::configure_cmd(Command::new("anydbd"))
    .try_get_matches_from(["anydbd"])
    .expect("default matches");
  let mut cfg = config::build_cfg(&matches, FileCfg::default()).expect("default daemon cfg");
  cfg.conf_dir = dir.to_path_buf();
  cfg.engine.data_dir = Some(dir.to_path_buf());
  cfg.engine.worker_core_cnt = 1;
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  cfg
}

struct StorageCfgOpts<'a> {
  node_id: u32,
  dir: &'a Path,
  peer_base: SocketAddr,
  peers: Vec<(u32, SocketAddr)>,
  learner: bool,
  init_shards: Option<Vec<u64>>,
  kv_seeds: Vec<SocketAddr>,
  obj_peers: Vec<SocketAddr>,
  uds_path: Option<PathBuf>,
}

fn storage_cfg(opts: StorageCfgOpts<'_>) -> DaemonCfg {
  let mut cfg = base_daemon_cfg(opts.dir);
  cfg.engine.node_id = Some(opts.node_id);
  cfg.admin_listen = free_tcp_addr();
  cfg.admin_uds = opts.uds_path;
  cfg.node.enabled_role_li = if opts.obj_peers.is_empty() {
    vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus]
  } else {
    vec![NodeRole::Kv, NodeRole::Consensus]
  };
  cfg.node.peer_listen = Some(opts.peer_base);
  cfg.node.consensus_peer_li = opts.peers;
  cfg.node.consensus_learner = opts.learner;
  cfg.node.shard_count = Some(2);
  cfg.node.init_shard_li = opts.init_shards;
  cfg.node.kv_peer_li = opts.kv_seeds;
  cfg.node.obj_peer_li = opts.obj_peers;
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  cfg
}

fn query_only_sql_cfg(
  node_id: u32,
  conf_dir: &Path,
  pg_addr: SocketAddr,
  admin_addr: SocketAddr,
  kv_seeds: Vec<SocketAddr>,
  obj_peers: Vec<SocketAddr>,
) -> DaemonCfg {
  let mut cfg = base_daemon_cfg(conf_dir);
  cfg.engine.node_id = Some(node_id);
  cfg.engine.data_dir = None;
  cfg.admin_listen = admin_addr;
  cfg.node.enabled_role_li = vec![NodeRole::Sql];
  cfg.node.kv_peer_li = kv_seeds;
  cfg.node.obj_peer_li = obj_peers;
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = true;
    pg.plain_listen = pg_addr;
  }
  cfg
}

fn http_req(addr: SocketAddr, req: &str) -> IoResult<String> {
  let mut s = TcpStream::connect(addr)?;
  s.set_read_timeout(Some(Duration::from_secs(5)))?;
  s.write_all(req.as_bytes())?;
  let mut out = String::new();
  s.read_to_string(&mut out)?;
  Ok(out)
}

fn wait_healthz_status(addr: SocketAddr, want_prefix: &str, tries: usize) -> bool {
  for _ in 0..tries {
    if let Ok(r) = http_req(
      addr,
      &format!("GET /healthz HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n"),
    ) && r.starts_with(want_prefix)
    {
      return true;
    }
    std_sleep(Duration::from_millis(50));
  }
  false
}

type NodeJoin = JoinHandle<SrvResult<()>>;

fn send_uds_init(sock: &Path, h1: NodeJoin, h2: NodeJoin) -> (NodeJoin, NodeJoin) {
  let mut conn = None;
  for _ in 0..200 {
    if h1.is_finished() {
      let res = h1.join();
      panic!("storage node 1 exited before admin UDS init: {res:?}");
    }
    if h2.is_finished() {
      let res = h2.join();
      panic!("storage node 2 exited before admin UDS init: {res:?}");
    }
    if let Ok(s) = StdUnixStream::connect(sock) {
      conn = Some(s);
      break;
    }
    std_sleep(Duration::from_millis(50));
  }
  let stream = conn.expect("connect admin UDS");
  stream.set_read_timeout(Some(Duration::from_secs(5))).expect("timeout");
  let mut writer = stream.try_clone().expect("clone uds");
  let mut reader = BufReader::new(stream);
  let mut challenge = String::new();
  reader.read_line(&mut challenge).expect("read challenge");
  let _parsed: AdminUdsChallenge = sonic_rs::from_str(challenge.trim()).expect("challenge json");
  let req = AdminUdsRequest::Init {
    admin_user: String::from("admin"),
    password: String::from("TestPassw0rd!"),
    engine_mask: u64::MAX,
  };
  let mut line = sonic_rs::to_string(&req).expect("encode init");
  line.push('\n');
  writer.write_all(line.as_bytes()).expect("write init");
  writer.flush().expect("flush init");
  let mut resp = String::new();
  reader.read_line(&mut resp).expect("read resp");
  let parsed: AdminUdsResponse = sonic_rs::from_str(resp.trim()).expect("resp json");
  assert!(parsed.ok, "init failed: {:?}", parsed.message);
  (h1, h2)
}

fn seed_default_pg_org_via_remote_kv(kv_seeds: Vec<SocketAddr>) {
  let dir = unique_dir("seed_pg");
  let mut cli_cfg = base_daemon_cfg(&dir);
  cli_cfg.engine.node_id = Some(99);
  cli_cfg.engine.data_dir = None;
  cli_cfg.node.enabled_role_li = vec![NodeRole::Sql];
  cli_cfg.node.kv_peer_li = kv_seeds;
  if let Some(pg) = cli_cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = true;
  }
  let roles = validate_node_roles(&cli_cfg, CompiledRoleMask::current(), &[]).expect("roles");
  let runtime = hio::Runtime::new().expect("rt seed");
  runtime.block_on(async {
    let stop = Shutdown::new();
    let (kv_opt, hs) = boot_node_kv(&cli_cfg, roles, 99, 0, None, &stop)
      .await
      .expect("remote kv for seeding");
    let kv = kv_opt.expect("kv backend");
    let pg_cfg = AnyDbConfig { node_id: Some(99), ..AnyDbConfig::default() };
    let engine = Rc::new(EngineCtx::from_backend(kv, &pg_cfg).expect("engine ctx"));
    let (_org, _db, mut role) = engine
      .seed("default", "anydb", "anydb", TimeoutCeiling::default())
      .await
      .expect("seed default org/db/role");
    let secret = ServerSecret::from_password(b"secret", b"anydb-salt", 4096).expect("scram");
    role.scram_verifier = Some(secret.encode().into_bytes());
    engine.alter_role(&role).await.expect("set scram password");
    stop.trigger();
    for h in hs {
      let _ = h.await;
    }
  });
  let _ = fs::remove_dir_all(&dir);
}

fn shard_ctrl_rpc(target_kv: SocketAddr, method_id: u32, shard_id: u64) -> ShardCtrlResp {
  let runtime = hio::Runtime::new().expect("rt shard ctrl");
  runtime.block_on(async {
    let ep = PlainEndpoint::bind(
      current_net_core(),
      SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
      PlainCfg::new(DcidRoute::new(0, 12)),
    )
    .expect("ep");
    let conn = ep.connect(target_kv).await.expect("connect target kv");
    let rpc = RpcClient::new(conn);
    let raw = sonic_rs::to_vec(&ShardCtrlReq { shard_id }).expect("encode ctrl req");
    let resp_raw: Vec<u8> = rpc
      .unary_with_opts(SVC_TOPO, method_id, &raw, CallOpts::default().with_timeout(Duration::from_secs(5)))
      .await
      .expect("shard ctrl rpc");
    sonic_rs::from_slice(&resp_raw).expect("decode ctrl resp")
  })
}

fn pg_connect_cfg(port: u16) -> ClientCfg {
  ClientCfg {
    host: String::from("127.0.0.1"),
    port,
    user: String::from("anydb"),
    password: String::from("secret"),
    database: Some(String::from("anydb")),
    org: None,
    keyspace: None,
    application_name: String::from("if43-e2e"),
    ssl: SslMode::Disable,
  }
}

#[test]
fn if43_shortest_real_cluster_e2e_loop() {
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
  let h1 = ThreadBuilder::new().spawn(move || run_generic_topology_until_unpinned(s1_cfg_a, s1_rx)).unwrap();
  assert!(wait_healthz_status(admin1_a, "HTTP/1.1 503", 100), "n1 must reject before Init");
  std_sleep(Duration::from_millis(100));
  let h2 = ThreadBuilder::new().spawn(move || run_generic_topology_until_unpinned(s2_cfg_a, s2_rx)).unwrap();
  assert!(wait_healthz_status(admin2_a, "HTTP/1.1 503", 100), "n2 must reject before Init");
  let (h1, h2) = send_uds_init(&uds1, h1, h2);
  assert!(wait_healthz_status(admin1_a, "HTTP/1.1 200", 100), "n1 must become ready");
  assert!(wait_healthz_status(admin2_a, "HTTP/1.1 200", 100), "n2 must become ready");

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
  let hq_a = ThreadBuilder::new().spawn(move || run_topology_until_unpinned(q_cfg_a, q_rx_a)).unwrap();
  assert!(wait_healthz_status(q_admin_a, "HTTP/1.1 200", 120), "pure-query SQL node must become ready");
  assert!(!dq.join("obj-core-0").exists() && !dq.join("cache-core-0").exists(), "pure-query node must open 0 local disk stores");

  // Transactional SQL create/write on Conn A + cross-connection read on Conn B.
  let rt_sql = hio::Runtime::new().expect("rt sql");
  rt_sql.block_on(async {
    let mut conn_a = PgClient::connect(&pg_connect_cfg(pg_port_a.port())).await.expect("conn A");
    conn_a.execute("CREATE TABLE e2e_items (id INT PRIMARY KEY, val TEXT)").await.expect("create table");
    conn_a.execute("BEGIN").await.expect("begin");
    conn_a.execute("INSERT INTO e2e_items VALUES (1, 'alpha'), (2, 'beta')").await.expect("insert");
    conn_a.execute("COMMIT").await.expect("commit");
    conn_a.close().await;

    let mut conn_b = PgClient::connect(&pg_connect_cfg(pg_port_a.port())).await.expect("conn B");
    let rows = conn_b.query("SELECT val FROM e2e_items ORDER BY id").await.expect("cross-conn select");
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
  let h1_b = ThreadBuilder::new().spawn(move || run_generic_topology_until_unpinned(s1_cfg_b, s1_rx_b)).unwrap();
  assert!(wait_healthz_status(admin1_b, "HTTP/1.1 503", 100), "restarted n1 bound admin/obj");
  std_sleep(Duration::from_millis(100));
  let h2_b = ThreadBuilder::new().spawn(move || run_generic_topology_until_unpinned(s2_cfg_b, s2_rx_b)).unwrap();
  assert!(wait_healthz_status(admin1_b, "HTTP/1.1 200", 120), "restarted n1 ready");
  assert!(wait_healthz_status(admin2_b, "HTTP/1.1 200", 120), "restarted n2 ready");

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
  let hq_b = ThreadBuilder::new().spawn(move || run_topology_until_unpinned(q_cfg_b, q_rx_b)).unwrap();
  assert!(wait_healthz_status(q_admin_b, "HTTP/1.1 200", 120), "restarted query node ready");

  rt_sql.block_on(async {
    let mut conn_c = PgClient::connect(&pg_connect_cfg(pg_port_b.port())).await.expect("conn C");
    let rows = conn_c.query("SELECT val FROM e2e_items ORDER BY id").await.expect("durable select");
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
  let h3 = ThreadBuilder::new().spawn(move || run_generic_topology_until_unpinned(s3_cfg, s3_rx)).unwrap();
  assert!(wait_healthz_status(admin3, "HTTP/1.1 200", 120), "online-joined n3 ready");

  let add_body = format!("{{\"node_id\":3,\"addr\":\"{w3}\"}}");
  assert!(
    http_req(
      admin1_b,
      &format!("POST /api/v1/witness/add-candidate HTTP/1.1\r\nHost: {admin1_b}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{add_body}", add_body.len()),
    )
    .unwrap()
    .starts_with("HTTP/1.1 200")
  );
  let reconf_body = format!("{{\"voters\":[1,2,3],\"candidates\":[{{\"node_id\":3,\"addr\":\"{w3}\"}}]}}");
  assert!(
    http_req(
      admin1_b,
      &format!("POST /api/v1/witness/begin-reconfig HTTP/1.1\r\nHost: {admin1_b}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reconf_body}", reconf_body.len()),
    )
    .unwrap()
    .starts_with("HTTP/1.1 200")
  );

  let mut reconf_done = false;
  for _ in 0..100 {
    let ok1 = http_req(
      admin1_b,
      &format!("GET /api/v1/witness/status HTTP/1.1\r\nHost: {admin1_b}\r\nConnection: close\r\n\r\n"),
    )
    .is_ok_and(|st| st.contains("\"member_li\":[1,2,3]"));
    let ok3 = http_req(
      admin3,
      &format!("GET /api/v1/witness/status HTTP/1.1\r\nHost: {admin3}\r\nConnection: close\r\n\r\n"),
    )
    .is_ok_and(|st| st.contains("\"member_li\":[1,2,3]"));
    if ok1 && ok3 {
      reconf_done = true;
      break;
    }
    std_sleep(Duration::from_millis(50));
  }
  assert!(reconf_done, "witness membership did not finalize to [1,2,3] on n1 and n3");

  let mut drain_resp = shard_ctrl_rpc(p1, M_SHARD_DRAIN, 0);
  for _ in 0..40 {
    if drain_resp.ok || !drain_resp.err.contains("reconfiguration") {
      break;
    }
    std_sleep(Duration::from_millis(50));
    drain_resp = shard_ctrl_rpc(p1, M_SHARD_DRAIN, 0);
  }
  assert!(drain_resp.ok, "drain shard 0 failed: {}", drain_resp.err);
  let old_epoch = drain_resp.epoch;
  let mut acq_resp = shard_ctrl_rpc(p3, M_SHARD_ACQUIRE, 0);
  for _ in 0..40 {
    if acq_resp.ok {
      break;
    }
    std_sleep(Duration::from_millis(50));
    acq_resp = shard_ctrl_rpc(p3, M_SHARD_ACQUIRE, 0);
  }
  assert!(acq_resp.ok && acq_resp.epoch > old_epoch, "acquire on n3 failed: {acq_resp:?}");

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
    let _ = stale_topo.activate_member(
      NodeId(1),
      1,
      NodeRoleMask::DATA,
      DeadlineMs(2),
    );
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
    let client = KvRpcClient::new(
      router,
      NodeLocalKv::default(),
      Duration::from_secs(2),
      1,
    );
    let _ = client.add_peer(NodeId(1), rpc);
    let store = RemoteKvStore::new(Rc::new(client)).unwrap();
    let backend = NodeKvBackend::remote(store);
    let fence = ShardFence::new(ShardId(0), NodeId(1), Epoch::new(old_epoch));
    backend
      .write_batch(&[fence], &[WriteItem { key: fenced_key, op: WriteOp::Put(b"nope".to_vec()), cond: WriteCond::None }], None)
      .await
  });
  assert!(old_write_ok.is_err(), "old primary must reject stale writes after drain/fencing");

  // Query Node writes row 3 cleanly after shard 0 moved to Node 3 and reads back all 3 rows!
  rt_sql.block_on(async {
    let mut conn_d = PgClient::connect(&pg_connect_cfg(pg_port_b.port())).await.expect("conn D");
    conn_d.execute("INSERT INTO e2e_items VALUES (3, 'gamma')").await.expect("insert after failover");
    let rows = conn_d.query("SELECT val FROM e2e_items ORDER BY id").await.expect("read after handoff");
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
}

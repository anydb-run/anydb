#![cfg(all(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-consensus",
  feature = "role-sql"
))]

use core::{
  cell::{Cell, RefCell},
  time::Duration,
};
use std::{
  collections::BTreeMap,
  env, fs,
  io::{BufRead, BufReader, Read, Result as IoResult, Write},
  mem,
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, TcpStream, UdpSocket},
  os::unix::net::UnixStream as StdUnixStream,
  path::{Path, PathBuf},
  process,
  rc::Rc,
  thread::{Builder as ThreadBuilder, JoinHandle, sleep as std_sleep},
  time::{Instant, SystemTime, UNIX_EPOCH},
};

use anydb_base::TimeoutCeiling;
use anydb_cli::{
  cfg::SslMode,
  wire::{ClientCfg, PgClient},
};
use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{
  OverrideReason, OwnerOverride, TopoSnapshot, TopoView, encode_endpoint_set, single_endpoint_set,
};
use anydb_kv_rpc::{KvGetReq, KvGetResp, KvRpcClient, M_GET, SVC_KV};
use anydb_kv_shard::lease_rpc::{
  LeaseRpcResp, LeaseViewReq, M_LEASE_VIEW, SVC_LEASE, WireLeaseView,
};
use anydb_net::Shutdown;
use anydb_pg_engine::{AnyDbConfig, EngineCtx};
use anydb_pg_proto::ServerSecret;
use anydb_spi_cluster::{MemberState, NodeRoleMask};
use anydb_spi_kv::{KvErr, KvStore, ShardFence, WriteCond, WriteItem, WriteOp};
use anydb_spi_type::{DeadlineMs, EngineId, Epoch, Locality, NetClass, NodeId, PlaneMask, ShardId};
use anydb_srv::{
  config::{self, DaemonCfg, FileCfg},
  error::Result as SrvResult,
  role::{CompiledRoleMask, NodeRole, validate_node_roles},
  server::{
    admin_uds::{AdminUdsChallenge, AdminUdsRequest, AdminUdsResponse},
    kv_adapter::{NodeKvBackend, NodeLocalKv, RemoteKvStore},
    node_kv::boot_node_kv,
    node_topo::{
      M_SHARD_ACQUIRE, M_SHARD_DRAIN, M_TOPO_ANNOUNCE, M_TOPO_HEARTBEAT, M_TOPO_LIFECYCLE,
      M_TOPO_SNAPSHOT, SVC_TOPO, ShardCtrlReq, ShardCtrlResp, ShardDrainReq, TopoSyncArgs,
      build_remote_kv_client, spawn_topo_sync_loops,
    },
    run_generic_topology_until_unpinned, run_topology_until_unpinned,
  },
};
use clap_args::clap::Command;
use hio::{current_net_core, spawn_local, time::sleep};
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
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-if43-{tag}-{}-{nonce}-{seq}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir).expect("create temp dir");
  dir
}

fn free_tcp_addr() -> SocketAddr {
  TcpListener::bind("127.0.0.1:0")
    .expect("bind tcp")
    .local_addr()
    .expect("tcp addr")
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

const TEST_ADMIN_TOKEN: &str = "anydb-rl10-07-test-admin-token";

fn admin_token() -> String {
  env::var("ANYDB_ADMIN_TOKEN")
    .ok()
    .filter(|v| !v.is_empty())
    .unwrap_or_else(|| String::from(TEST_ADMIN_TOKEN))
}

fn with_admin_token_env(test_name: &str, body: impl FnOnce()) {
  if env::var("ANYDB_ADMIN_TOKEN").is_ok_and(|v| !v.is_empty()) {
    let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(body));
    if let Ok(done_path) = env::var("ANYDB_RL10_07_DONE") {
      let _ = fs::write(&done_path, if res.is_ok() { "ok" } else { "panic" });
    }
    if let Err(payload) = res {
      std::panic::resume_unwind(payload);
    }
    return;
  }

  let exe = env::current_exe().expect("current_exe");
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let safe_tag: String = test_name
    .chars()
    .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
    .collect();
  let done_file = env::temp_dir().join(format!(
    "anydb_rl10_07_{safe_tag}_{}_{nonce}.done",
    process::id()
  ));
  let _ = fs::remove_file(&done_file);
  let rt = hio::Runtime::new().expect("hio runtime");
  rt.block_on(async {
    use hio::proc::{ProcSpawnDriver, SpawnOpt, StdioMode};
    use hio_trait::PathView;

    let arg_li = [
      PathView::new(b"--exact"),
      PathView::new(test_name.as_bytes()),
    ];
    let env_li = [
      (
        PathView::new(b"ANYDB_ADMIN_TOKEN"),
        PathView::new(TEST_ADMIN_TOKEN.as_bytes()),
      ),
      (
        PathView::new(b"ANYDB_RL10_07_DONE"),
        PathView::from(done_file.as_path()),
      ),
    ];
    let opt = SpawnOpt::new()
      .with_arg_li(&arg_li)
      .with_env_li(&env_li)
      .with_stdin(StdioMode::Null)
      .with_stdout(StdioMode::Inherit)
      .with_stderr(StdioMode::Inherit);
    let _child = hio::current_driver()
      .proc_spawn(PathView::from(exe.as_path()), &opt, &[])
      .expect("spawn child test");
  });
  let mut outcome = None;
  for _ in 0..3600 {
    if let Ok(raw) = fs::read_to_string(&done_file) {
      outcome = Some(raw);
      break;
    }
    std_sleep(Duration::from_millis(50));
  }
  let _ = fs::remove_file(&done_file);
  assert_eq!(
    outcome.as_deref(),
    Some("ok"),
    "test {test_name} with ANYDB_ADMIN_TOKEN failed: outcome={outcome:?}"
  );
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
      panic!(
        "storage node 1 exited before admin UDS init: {:?}",
        h1.join()
      );
    }
    if h2.is_finished() {
      panic!(
        "storage node 2 exited before admin UDS init: {:?}",
        h2.join()
      );
    }
    if let Ok(s) = StdUnixStream::connect(sock) {
      conn = Some(s);
      break;
    }
    std_sleep(Duration::from_millis(50));
  }
  let stream = conn.expect("connect admin UDS");
  stream
    .set_read_timeout(Some(Duration::from_secs(5)))
    .expect("timeout");
  let (mut writer, mut reader, mut challenge) = (
    stream.try_clone().expect("clone uds"),
    BufReader::new(stream),
    String::new(),
  );
  reader.read_line(&mut challenge).expect("read challenge");
  let _parsed: AdminUdsChallenge = sonic_rs::from_str(challenge.trim()).expect("challenge json");
  let mut line = sonic_rs::to_string(&AdminUdsRequest::Init {
    admin_user: String::from("admin"),
    password: String::from("TestPassw0rd!"),
    engine_mask: u64::MAX,
  })
  .expect("encode init");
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
  if let Some(pg) = cli_cfg
    .engine_li
    .iter_mut()
    .find(|e| e.kind == EngineId::PG)
  {
    pg.enabled = true;
  }
  let roles = validate_node_roles(&cli_cfg, CompiledRoleMask::current(), &[]).expect("roles");
  hio::Runtime::new().expect("rt seed").block_on(async {
    let stop = Shutdown::new();
    let (kv_opt, hs) = boot_node_kv(&cli_cfg, roles, 99, 0, None, &stop)
      .await
      .expect("remote kv for seeding");
    let engine = Rc::new(
      EngineCtx::from_backend(
        kv_opt.expect("kv backend"),
        &AnyDbConfig {
          node_id: Some(99),
          ..AnyDbConfig::default()
        },
      )
      .expect("engine ctx"),
    );
    let (_org, _db, mut role) = engine
      .seed("default", "anydb", "anydb", TimeoutCeiling::default())
      .await
      .expect("seed default org/db/role");
    role.scram_verifier = Some(
      ServerSecret::from_password(b"secret", b"anydb-salt", 4096)
        .expect("scram")
        .encode()
        .into_bytes(),
    );
    engine.alter_role(&role).await.expect("set scram password");
    stop.trigger();
    for h in hs {
      let _ = h.await;
    }
  });
  let _ = fs::remove_dir_all(&dir);
}

fn shard_ctrl_rpc(target_kv: SocketAddr, method_id: u32, shard_id: u64) -> ShardCtrlResp {
  hio::Runtime::new().expect("rt shard ctrl").block_on(async {
    let ep = PlainEndpoint::bind(
      current_net_core(),
      SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
      PlainCfg::new(DcidRoute::new(0, 12)),
    )
    .expect("ep");
    let rpc = RpcClient::new(ep.connect(target_kv).await.expect("connect target kv"));
    let raw = sonic_rs::to_vec(&ShardCtrlReq { shard_id }).expect("encode ctrl req");
    let resp_raw: Vec<u8> = rpc
      .unary_with_opts(
        SVC_TOPO,
        method_id,
        &raw,
        CallOpts::default().with_timeout(Duration::from_secs(5)),
      )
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
  with_admin_token_env("if43_shortest_real_cluster_e2e_loop", || {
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
      wait_healthz_status(admin1_a, "HTTP/1.1 503", 100),
      "n1 must reject before Init"
    );
    std_sleep(Duration::from_millis(100));
    let h2 = ThreadBuilder::new()
      .spawn(move || run_generic_topology_until_unpinned(s2_cfg_a, s2_rx))
      .unwrap();
    assert!(
      wait_healthz_status(admin2_a, "HTTP/1.1 503", 100),
      "n2 must reject before Init"
    );
    let (h1, h2) = send_uds_init(&uds1, h1, h2);
    assert!(
      wait_healthz_status(admin1_a, "HTTP/1.1 200", 100),
      "n1 must become ready"
    );
    assert!(
      wait_healthz_status(admin2_a, "HTTP/1.1 200", 100),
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
      wait_healthz_status(q_admin_a, "HTTP/1.1 200", 120),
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
      wait_healthz_status(admin1_b, "HTTP/1.1 503", 100),
      "restarted n1 bound admin/obj"
    );
    std_sleep(Duration::from_millis(100));
    let h2_b = ThreadBuilder::new()
      .spawn(move || run_generic_topology_until_unpinned(s2_cfg_b, s2_rx_b))
      .unwrap();
    assert!(
      wait_healthz_status(admin1_b, "HTTP/1.1 200", 120),
      "restarted n1 ready"
    );
    assert!(
      wait_healthz_status(admin2_b, "HTTP/1.1 200", 120),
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
      wait_healthz_status(q_admin_b, "HTTP/1.1 200", 120),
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
      wait_healthz_status(admin3, "HTTP/1.1 200", 120),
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
    for _ in 0..100 {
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
      old_write_ok.is_err(),
      "old primary must reject stale writes after drain/fencing"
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

fn peer_off(base: SocketAddr, off: u16) -> SocketAddr {
  SocketAddr::new(base.ip(), base.port() + off)
}

struct RoleCfgOpts<'a> {
  id: u32,
  dir: &'a Path,
  pb: SocketAddr,
  roles: Vec<NodeRole>,
  peers: Vec<(u32, SocketAddr)>,
  kv_seeds: Vec<SocketAddr>,
  obj_peers: Vec<SocketAddr>,
  uds: Option<PathBuf>,
}

fn role_cfg(opts: RoleCfgOpts<'_>) -> DaemonCfg {
  let mut c = base_daemon_cfg(opts.dir);
  c.engine.node_id = Some(opts.id);
  c.admin_listen = free_tcp_addr();
  c.admin_uds = opts.uds;
  c.node.enabled_role_li = opts.roles;
  c.node.peer_listen = Some(opts.pb);
  c.node.consensus_peer_li = opts.peers;
  c.node.kv_peer_li = opts.kv_seeds;
  c.node.obj_peer_li = opts.obj_peers;
  c.node.shard_count = Some(8);
  if let Some(pg) = c.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  c
}

fn assert_witness_members_unchanged(admins: &[SocketAddr]) {
  let tok = admin_token();
  for &a in admins {
    let st = http_req(
      a,
      &format!(
        "GET /api/v1/witness/status HTTP/1.1\r\nHost: {a}\r\nAuthorization: Bearer {tok}\r\nConnection: close\r\n\r\n"
      ),
    )
    .expect("witness status");
    assert!(
      st.contains("\"member_li\":[1,2,3]"),
      "witness member_li mutated on {a}: {st}"
    );
  }
}

fn send_uds_init_single(sock: &Path) {
  let mut conn = None;
  for _ in 0..200 {
    if let Ok(s) = StdUnixStream::connect(sock) {
      conn = Some(s);
      break;
    }
    std_sleep(Duration::from_millis(50));
  }
  let stream = conn.expect("connect admin UDS");
  stream
    .set_read_timeout(Some(Duration::from_secs(5)))
    .expect("timeout");
  let (mut w, mut r, mut ch) = (
    stream.try_clone().expect("clone"),
    BufReader::new(stream),
    String::new(),
  );
  r.read_line(&mut ch).expect("challenge");
  let mut line = sonic_rs::to_string(&AdminUdsRequest::Init {
    admin_user: String::from("admin"),
    password: String::from("TestPassw0rd!"),
    engine_mask: u64::MAX,
  })
  .expect("enc");
  line.push('\n');
  w.write_all(line.as_bytes()).expect("write");
  w.flush().expect("flush");
  let mut resp = String::new();
  r.read_line(&mut resp).expect("resp");
  let parsed: AdminUdsResponse = sonic_rs::from_str(resp.trim()).expect("resp json");
  assert!(parsed.ok, "init failed: {:?}", parsed.message);
}

async fn wait_shard_fence_retry(kv: &NodeKvBackend, key: &[u8]) -> Option<ShardFence> {
  for _ in 0..40 {
    if let Ok(f) = kv.shard_fence(key) {
      return Some(f);
    }
    let _ = kv.get(key, None, None).await;
    sleep(Duration::from_millis(50)).await;
  }
  None
}

type WireSyncTuple = (u8, u64, u32, Vec<Vec<u8>>, Vec<u8>, String);

struct If37Ready {
  target_sid: u64,
  shards_11: Vec<u64>,
  old_epoch: u64,
}

fn run_if37_drain_or_kill_rejoin(kill_mode: bool) {
  let (dw1, dw2, dw3, d9, d10, d11, uds_dir) = (
    unique_dir("37w1"),
    unique_dir("37w2"),
    unique_dir("37w3"),
    unique_dir("37o9"),
    unique_dir("37d10"),
    unique_dir("37d11"),
    unique_dir("37uds"),
  );
  let (pw1, pw2, pw3, p9, p10, p11) = (
    free_peer_block(),
    free_peer_block(),
    free_peer_block(),
    free_peer_block(),
    free_peer_block(),
    free_peer_block(),
  );
  let (w1, w2, w3, o9) = (
    peer_off(pw1, 2),
    peer_off(pw2, 2),
    peer_off(pw3, 2),
    peer_off(p9, 1),
  );
  let w_peers = vec![(1, w1), (2, w2), (3, w3)];
  let cw1 = role_cfg(RoleCfgOpts {
    id: 1,
    dir: &dw1,
    pb: pw1,
    roles: vec![NodeRole::Consensus],
    peers: w_peers.clone(),
    kv_seeds: Vec::new(),
    obj_peers: Vec::new(),
    uds: None,
  });
  let cw2 = role_cfg(RoleCfgOpts {
    id: 2,
    dir: &dw2,
    pb: pw2,
    roles: vec![NodeRole::Consensus],
    peers: w_peers.clone(),
    kv_seeds: Vec::new(),
    obj_peers: Vec::new(),
    uds: None,
  });
  let cw3 = role_cfg(RoleCfgOpts {
    id: 3,
    dir: &dw3,
    pb: pw3,
    roles: vec![NodeRole::Consensus],
    peers: w_peers.clone(),
    kv_seeds: Vec::new(),
    obj_peers: Vec::new(),
    uds: None,
  });
  let c9 = role_cfg(RoleCfgOpts {
    id: 9,
    dir: &d9,
    pb: p9,
    roles: vec![NodeRole::Obj],
    peers: Vec::new(),
    kv_seeds: Vec::new(),
    obj_peers: Vec::new(),
    uds: None,
  });
  let uds10 = uds_dir.join("admin.sock");
  let c10 = role_cfg(RoleCfgOpts {
    id: 10,
    dir: &d10,
    pb: p10,
    roles: vec![NodeRole::Kv],
    peers: w_peers.clone(),
    kv_seeds: vec![w1, w2, w3],
    obj_peers: vec![o9],
    uds: Some(uds10.clone()),
  });
  let c11 = role_cfg(RoleCfgOpts {
    id: 11,
    dir: &d11,
    pb: p11,
    roles: vec![NodeRole::Kv],
    peers: w_peers.clone(),
    kv_seeds: vec![w1, w2, w3],
    obj_peers: vec![o9],
    uds: None,
  });
  let c11_rejoin = role_cfg(RoleCfgOpts {
    id: 11,
    dir: &d11,
    pb: p11,
    roles: vec![NodeRole::Kv],
    peers: w_peers,
    kv_seeds: vec![w1, w2, w3],
    obj_peers: vec![o9],
    uds: None,
  });
  let (aw_li, a9, a10, a11) = (
    [cw1.admin_listen, cw2.admin_listen, cw3.admin_listen],
    c9.admin_listen,
    c10.admin_listen,
    c11.admin_listen,
  );

  let (
    (sw1_tx, sw1_rx),
    (sw2_tx, sw2_rx),
    (sw3_tx, sw3_rx),
    (s9_tx, s9_rx),
    (s10_tx, s10_rx),
    (s11_tx, s11_rx),
  ) = (
    mpmc::null_async(),
    mpmc::null_async(),
    mpmc::null_async(),
    mpmc::null_async(),
    mpmc::null_async(),
    mpmc::null_async(),
  );
  let hw1 = ThreadBuilder::new()
    .spawn(move || run_generic_topology_until_unpinned(cw1, sw1_rx))
    .unwrap();
  let hw2 = ThreadBuilder::new()
    .spawn(move || run_generic_topology_until_unpinned(cw2, sw2_rx))
    .unwrap();
  let hw3 = ThreadBuilder::new()
    .spawn(move || run_generic_topology_until_unpinned(cw3, sw3_rx))
    .unwrap();
  let tok = admin_token();
  for a in aw_li {
    for _ in 0..200 {
      if http_req(
        a,
        &format!(
          "GET /api/v1/witness/status HTTP/1.1\r\nHost: {a}\r\nAuthorization: Bearer {tok}\r\nConnection: close\r\n\r\n"
        ),
      )
      .is_ok_and(|s| s.contains("\"member_li\":[1,2,3]"))
      {
        break;
      }
      std_sleep(Duration::from_millis(50));
    }
  }
  assert_witness_members_unchanged(&aw_li);
  let h9 = ThreadBuilder::new()
    .spawn(move || run_generic_topology_until_unpinned(c9, s9_rx))
    .unwrap();
  assert!(
    wait_healthz_status(a9, "HTTP/1.1 200", 120),
    "obj node 9 ready"
  );
  let h10 = ThreadBuilder::new()
    .spawn(move || run_generic_topology_until_unpinned(c10, s10_rx))
    .unwrap();
  let h11 = ThreadBuilder::new()
    .spawn(move || run_generic_topology_until_unpinned(c11, s11_rx))
    .unwrap();
  send_uds_init_single(&uds10);
  assert!(
    wait_healthz_status(a10, "HTTP/1.1 200", 120) && wait_healthz_status(a11, "HTTP/1.1 200", 120),
    "kv nodes ready"
  );
  assert_witness_members_unchanged(&aw_li);

  let (
    (ready_tx, ready_rx),
    (takeover_tx, takeover_rx),
    (rejoined_tx, rejoined_rx),
    (done_tx, done_rx),
  ) = (
    mpmc::one_async::<If37Ready>(),
    mpmc::one_async::<u64>(),
    mpmc::one_async::<()>(),
    mpmc::one_async::<()>(),
  );
  let cli_h = ThreadBuilder::new().spawn(move || {
    hio::Runtime::new().expect("rt if37 cli").block_on(async move {
      let stop = Shutdown::new();
      let (client, ep, tracked) = build_remote_kv_client(98, &[w1, w2, w3], 0).await.expect("build client");
      let sync_hs = spawn_topo_sync_loops(TopoSyncArgs { client: Rc::clone(&client), ep, self_node: NodeId(98), seed_addrs: vec![w1, w2, w3], tracked, local_topo: None }, &stop).expect("sync");
      let kv = NodeKvBackend::remote(RemoteKvStore::new(Rc::clone(&client)).expect("remote kv"));

      let (mut keys_by_shard, mut owners) = (BTreeMap::new(), BTreeMap::new());
      for i in 0..512_u32 {
        let k = format!("if37-probe-{i}").into_bytes();
        let _ = kv.get(&k, None, None).await;
        if let Ok(f) = kv.shard_fence(&k) { keys_by_shard.entry(f.shard.0).or_insert(k); owners.insert(f.shard.0, f.owner); }
        if keys_by_shard.len() == 8 { break; }
      }
      assert_eq!(keys_by_shard.len(), 8, "all 8 shards warmed");
      let (&target_sid, _) = owners.iter().find(|&(_, &o)| o == NodeId(11)).expect("shard on 11");
      let (&other_sid, _) = owners.iter().find(|&(_, &o)| o == NodeId(10)).expect("shard on 10");
      let shards_11: Vec<u64> = owners.iter().filter(|&(_, &o)| o == NodeId(11)).map(|(&s, _)| s).collect();
      let k_target = keys_by_shard[&target_sid].clone();
      let old_epoch = kv.shard_fence(&k_target).expect("old fence").epoch.0;
      let old_snap = client.topo_snapshot();
      let old_inc_11 = old_snap.member_li.iter().find(|m| m.id == NodeId(11)).expect("m11").incarnation;
      let inc_10_init = old_snap.member_li.iter().find(|m| m.id == NodeId(10)).expect("m10").incarnation;

      let old_ep = PlainEndpoint::bind(current_net_core(), SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0), PlainCfg::new(DcidRoute::new(0, 13))).expect("old ep");
      let old_conn_11 = RpcClient::new(old_ep.connect(p11).await.expect("old conn 11"));
      let _: KvGetResp = old_conn_11.unary_with_opts(SVC_KV, M_GET, &KvGetReq { shard_id: target_sid, epoch: Some(old_epoch), key: k_target.clone() }, CallOpts::default().with_timeout(Duration::from_secs(2))).await.expect("old conn live pre-exit");

      let (rw_stop, confirmed, uncertain, tk_tx) = (
        Rc::new(Cell::new(false)), Rc::new(RefCell::new(Vec::<(Vec<u8>, Vec<u8>)>::new())),
        Rc::new(RefCell::new(Vec::<(Vec<u8>, Vec<u8>)>::new())), Rc::new(RefCell::new(Some(takeover_tx))),
      );
      let spawn_writer = |sid: u64, tag: &'static str, watch_takeover: bool| {
        let (kv_w, rws, conf, unc, tk) = (kv.clone(), Rc::clone(&rw_stop), Rc::clone(&confirmed), Rc::clone(&uncertain), Rc::clone(&tk_tx));
        let static_router = ClusterRouter::new(NodeId(98), 8, TopoView::default()).unwrap();
        spawn_local(async move {
          let (mut seq, mut probe) = (0_u64, 0_u64);
          while !rws.get() {
            seq += 1;
            let k = loop { probe += 1; let cand = format!("if37-{tag}-{seq}-{probe}").into_bytes(); if static_router.shard_for_key(&cand) == Ok(ShardId(sid)) { break cand; } };
            let v = format!("val-{tag}-{seq}").into_bytes();
            let fence = match kv_w.shard_fence(&k) {
              Ok(f) => f,
              Err(_) => { let _ = kv_w.get(&k, None, None).await; sleep(Duration::from_millis(50)).await; continue; }
            };
            match kv_w.write_batch(&[fence], &[WriteItem { key: k.clone(), op: WriteOp::Put(v.clone()), cond: WriteCond::None }], None).await {
              Ok(_) => {
                if let Ok(Some(got)) = kv_w.get(&k, None, None).await { assert_eq!(got, v); }
                conf.borrow_mut().push((k, v));
                if watch_takeover && fence.owner == NodeId(10) && fence.epoch.0 > old_epoch && let Some(tx) = tk.borrow_mut().take() { let _ = tx.try_send(fence.epoch.0); }
                sleep(Duration::from_millis(120)).await;
              }
              Err(_) => { unc.borrow_mut().push((k, v)); sleep(Duration::from_millis(120)).await; }
            }
          }
        })
      };
      let (wt, wo) = (spawn_writer(target_sid, "t", true), spawn_writer(other_sid, "o", false));
      while confirmed.borrow().len() < 8 { sleep(Duration::from_millis(20)).await; }
      let _ = ready_tx.try_send(If37Ready { target_sid, shards_11, old_epoch });

      let _ = rejoined_rx.recv().await;
      let mut new_inc_11 = 0_u64;
      for _ in 0..120 {
        let s = client.topo_snapshot();
        if let Some(m) = s.member_li.iter().find(|m| m.id == NodeId(11)) && m.incarnation > old_inc_11 && m.state == MemberState::Active && client.has_peer(NodeId(11)) {
          new_inc_11 = m.incarnation; break;
        }
        sleep(Duration::from_millis(50)).await;
      }
      assert!(new_inc_11 > old_inc_11, "node 11 must rejoin with higher incarnation: {new_inc_11} vs {old_inc_11}");
      sleep(Duration::from_millis(200)).await;
      rw_stop.set(true);
      wt.await.expect("writer target panicked");
      wo.await.expect("writer other panicked");

      // 1. Survivor restart count == 0.
      let cur_snap = client.topo_snapshot();
      let m10 = cur_snap.member_li.iter().find(|m| m.id == NodeId(10)).expect("m10");
      assert_eq!((m10.incarnation, m10.state), (inc_10_init, MemberState::Active), "surviving node 10 restarted");

      // 2. Old connection from before exit/kill must fail (0 old connections surviving).
      let old_conn_res = old_conn_11.unary_with_opts::<_, KvGetResp>(SVC_KV, M_GET, &KvGetReq { shard_id: target_sid, epoch: Some(old_epoch), key: k_target.clone() }, CallOpts::default().with_timeout(Duration::from_millis(800))).await;
      assert!(old_conn_res.is_err(), "old connection must fail after exit/kill: {old_conn_res:?}");

      // 3. Delayed old M_TOPO_ANNOUNCE with old_inc_11 must be rejected by witness.
      let w_ep = PlainEndpoint::bind(current_net_core(), SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0), PlainCfg::new(DcidRoute::new(0, 14))).expect("w ep");
      let w_rpc = RpcClient::new(w_ep.connect(w1).await.expect("conn w1"));
      let ep_wire = encode_endpoint_set(&single_endpoint_set(p11, NetClass::Private, PlaneMask::ALL).unwrap());
      let stale_ann = (11_u64, old_inc_11, Locality::default().to_raw_parts(), ep_wire, NodeRoleMask::DATA.raw(), NodeRoleMask::DATA.raw(), true, vec![(target_sid, 11_u64, old_epoch)]);
      let ann_resp: WireSyncTuple = w_rpc.unary_with_opts(SVC_TOPO, M_TOPO_ANNOUNCE, &stale_ann, CallOpts::default().with_timeout(Duration::from_secs(3))).await.expect("stale ann rpc");
      assert!(ann_resp.0 == 0 && !ann_resp.5.is_empty(), "delayed old announce must be rejected: {ann_resp:?}");

      // 4. Delayed stale routing hint must be ignored.
      let mut check_router = ClusterRouter::new(NodeId(97), 8, TopoView::default()).unwrap();
      let _ = check_router.install_snapshot(&cur_snap).unwrap();
      check_router.apply_stale_hint(ShardId(target_sid), NodeId(11), Epoch::new(old_epoch), None).unwrap();
      let rt_after_hint = check_router.route(&k_target, DeadlineMs(1)).unwrap();
      assert!(rt_after_hint.owner == NodeId(10) && rt_after_hint.shard_epoch.is_some_and(|e| e.0 > old_epoch), "stale hint redirected route: {rt_after_hint:?}");

      // 5. All stale writes must return KvErr::StaleEpoch or KvErr::NotOwner (never generic disconnect).
      let stale_f_11 = ShardFence::new(ShardId(target_sid), NodeId(11), Epoch::new(old_epoch));
      let r_not_owner = kv.write_batch(&[stale_f_11], &[WriteItem { key: k_target.clone(), op: WriteOp::Put(b"stale1".to_vec()), cond: WriteCond::None }], None).await;
      assert!(matches!(r_not_owner, Err(KvErr::NotOwner { expected: NodeId(10), actual: NodeId(11) })), "expected NotOwner, got {r_not_owner:?}");
      let stale_f_10 = ShardFence::new(ShardId(target_sid), NodeId(10), Epoch::new(old_epoch));
      let r_stale_ep = kv.write_batch(&[stale_f_10], &[WriteItem { key: k_target.clone(), op: WriteOp::Put(b"stale2".to_vec()), cond: WriteCond::None }], None).await;
      assert!(matches!(r_stale_ep, Err(KvErr::StaleEpoch { expected, actual }) if expected.0 > old_epoch && actual.0 == old_epoch), "expected StaleEpoch, got {r_stale_ep:?}");

      let mut stale_tv = TopoView::default();
      let _ = stale_tv.join_member(NodeId(10), inc_10_init, single_endpoint_set(p10, NetClass::Private, PlaneMask::ALL).unwrap(), NodeRoleMask::DATA, DeadlineMs(1));
      let _ = stale_tv.activate_member(NodeId(10), inc_10_init, NodeRoleMask::DATA, DeadlineMs(2));
      let sv = stale_tv.ver();
      let _ = stale_tv.set_shard_override_at_ver(ShardId(target_sid), OwnerOverride { owner: NodeId(10), epoch: Epoch::new(old_epoch), expire_ms: None, reason: OverrideReason::Failover }, sv);
      let stale_cli = Rc::new(KvRpcClient::new(ClusterRouter::new(NodeId(96), 8, stale_tv).unwrap(), NodeLocalKv::default(), Duration::from_secs(2), 1));
      let _ = stale_cli.add_peer(NodeId(10), RpcClient::new(old_ep.connect(p10).await.expect("conn p10")));
      let stale_kv = NodeKvBackend::remote(RemoteKvStore::new(stale_cli).unwrap());
      let r_srv_stale = stale_kv.write_batch(&[stale_f_10], &[WriteItem { key: k_target.clone(), op: WriteOp::Put(b"stale3".to_vec()), cond: WriteCond::None }], None).await;
      assert!(matches!(r_srv_stale, Err(KvErr::StaleEpoch { expected, actual }) if expected.0 > old_epoch && actual.0 == old_epoch), "server must reject stale epoch with StaleEpoch, got {r_srv_stale:?}");

      // 6. Zero old lease residue on witness.
      for sid in 0..8_u64 {
        let mut last_lv = None;
        for _ in 0..80 {
          let v: Option<WireLeaseView> = match w_rpc.unary_with_opts(SVC_LEASE, M_LEASE_VIEW, &LeaseViewReq { shard: sid, sync: true }, CallOpts::default().with_timeout(Duration::from_secs(3))).await.expect("view") {
            LeaseRpcResp::View(v) => v, other => panic!("unexpected view: {other:?}"),
          };
          last_lv = v;
          if !v.is_some_and(|lv| lv.owner == Some(11) && lv.epoch <= old_epoch) { break; }
          sleep(Duration::from_millis(100)).await;
        }
        if let Some(lv) = last_lv {
          assert!(!(lv.owner == Some(11) && lv.epoch <= old_epoch), "stale lease residue on shard {sid}: {lv:?}");
          if sid == target_sid { assert!(lv.owner == Some(10) && lv.epoch > old_epoch, "target shard lease mismatch: {lv:?}"); }
        }
      }

      // 7. Zero confirmed write loss & every uncertain write converges cleanly.
      assert_eq!(wait_shard_fence_retry(&kv, &k_target).await.expect("final fence").owner, NodeId(10));
      let (confirmed_li, uncertain_li) = (mem::take(&mut *confirmed.borrow_mut()), mem::take(&mut *uncertain.borrow_mut()));
      for (k, v) in &confirmed_li { assert_eq!(kv.get(k, None, None).await.expect("read confirmed"), Some(v.clone()), "confirmed write lost"); }
      for (k, v) in &uncertain_li {
        let got = kv.get(k, None, None).await.expect("reconcile uncertain");
        assert!(got.is_none() || got.as_ref() == Some(v), "uncertain write corrupted: {got:?}");
      }

      stop.trigger(); for h in sync_hs { let _ = h.await; }
      let _ = done_tx.try_send(());
    });
  }).unwrap();

  let info = loop {
    if let Ok(r) = ready_rx.try_recv() {
      break r;
    }
    std_sleep(Duration::from_millis(20));
  };
  assert_witness_members_unchanged(&aw_li);
  if !kill_mode {
    for &sid in &info.shards_11 {
      let raw = sonic_rs::to_vec(&ShardDrainReq {
        shard_id: sid,
        expected_owner: Some(11),
        expected_epoch: None,
      })
      .unwrap();
      let ep: ShardCtrlResp = hio::Runtime::new().unwrap().block_on(async {
        let e = PlainEndpoint::bind(
          current_net_core(),
          SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
          PlainCfg::new(DcidRoute::new(0, 15)),
        )
        .unwrap();
        let resp_raw: Vec<u8> = RpcClient::new(e.connect(p11).await.unwrap())
          .unary_with_opts(
            SVC_TOPO,
            M_SHARD_DRAIN,
            &raw,
            CallOpts::default().with_timeout(Duration::from_secs(5)),
          )
          .await
          .unwrap();
        sonic_rs::from_slice(&resp_raw).unwrap()
      });
      assert!(ep.ok, "drain shard {sid} failed: {ep:?}");
    }
    let acq = shard_ctrl_rpc(p10, M_SHARD_ACQUIRE, info.target_sid);
    assert!(
      acq.ok && acq.epoch > info.old_epoch,
      "acquire target shard on 10 failed: {acq:?}"
    );
    drop(s11_tx);
    h11.join().unwrap().unwrap();
  } else {
    drop(s11_tx);
    h11.join().unwrap().unwrap();
    let deadline = Instant::now() + Duration::from_secs(45);
    let mut took_over = false;
    while Instant::now() < deadline {
      if takeover_rx.try_recv().is_ok() {
        took_over = true;
        break;
      }
      std_sleep(Duration::from_millis(50));
    }
    let (_, _, _, _, snap_bytes, _): WireSyncTuple = hio::Runtime::new().unwrap().block_on(async {
      let e = PlainEndpoint::bind(
        current_net_core(),
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        PlainCfg::new(DcidRoute::new(0, 15)),
      )
      .unwrap();
      RpcClient::new(e.connect(w1).await.unwrap())
        .unary_with_opts(
          SVC_TOPO,
          M_TOPO_SNAPSHOT,
          &(0_u64, 0_u64),
          CallOpts::default().with_timeout(Duration::from_secs(3)),
        )
        .await
        .unwrap()
    });
    let snap = TopoSnapshot::decode(&snap_bytes).expect("decode w1 snap");
    assert!(
      took_over,
      "target shard {} not taken over within 45s; snap={:?}",
      info.target_sid, snap
    );
    assert!(
      snap
        .member_li
        .iter()
        .any(|m| m.id == NodeId(11) && m.state == MemberState::Down),
      "node 11 must be marked Down before rejoin"
    );
  }
  assert_witness_members_unchanged(&aw_li);
  let a11_b = c11_rejoin.admin_listen;
  let (s11b_tx, s11b_rx) = mpmc::null_async();
  let h11b = ThreadBuilder::new()
    .spawn(move || run_generic_topology_until_unpinned(c11_rejoin, s11b_rx))
    .unwrap();
  assert!(
    wait_healthz_status(a11_b, "HTTP/1.1 200", 120),
    "rejoined node 11 ready"
  );
  assert_witness_members_unchanged(&aw_li);
  let _ = rejoined_tx.try_send(());
  while done_rx.try_recv().is_err() {
    assert!(!cli_h.is_finished(), "client thread panicked early");
    std_sleep(Duration::from_millis(30));
  }
  cli_h.join().unwrap();
  assert_witness_members_unchanged(&aw_li);
  drop((s11b_tx, s10_tx, s9_tx, sw1_tx, sw2_tx, sw3_tx));
  h11b.join().unwrap().unwrap();
  h10.join().unwrap().unwrap();
  h9.join().unwrap().unwrap();
  hw1.join().unwrap().unwrap();
  hw2.join().unwrap().unwrap();
  hw3.join().unwrap().unwrap();
  for d in [dw1, dw2, dw3, d9, d10, d11, uds_dir] {
    let _ = fs::remove_dir_all(d);
  }
}

#[test]
fn if37_a_graceful_drain_exit_and_same_node_rejoin() {
  with_admin_token_env("if37_a_graceful_drain_exit_and_same_node_rejoin", || {
    run_if37_drain_or_kill_rejoin(false);
  });
}
#[test]
fn if37_b_kill_timeout_evict_takeover_and_same_node_rejoin() {
  with_admin_token_env(
    "if37_b_kill_timeout_evict_takeover_and_same_node_rejoin",
    || {
      run_if37_drain_or_kill_rejoin(true);
    },
  );
}

#[test]
fn if37_c_three_kv_nodes_heartbeat_timeout_and_isolation() {
  with_admin_token_env(
    "if37_c_three_kv_nodes_heartbeat_timeout_and_isolation",
    || {
      let (dw1, dw2, dw3, d9, d10, d11, d12, uds_dir) = (
        unique_dir("37cw1"),
        unique_dir("37cw2"),
        unique_dir("37cw3"),
        unique_dir("37co9"),
        unique_dir("37cd10"),
        unique_dir("37cd11"),
        unique_dir("37cd12"),
        unique_dir("37cuds"),
      );
      let (pw1, pw2, pw3, p9, p10, p11, p12) = (
        free_peer_block(),
        free_peer_block(),
        free_peer_block(),
        free_peer_block(),
        free_peer_block(),
        free_peer_block(),
        free_peer_block(),
      );
      let (w1, w2, w3, o9) = (
        peer_off(pw1, 2),
        peer_off(pw2, 2),
        peer_off(pw3, 2),
        peer_off(p9, 1),
      );
      let w_peers = vec![(1, w1), (2, w2), (3, w3)];
      let cw1 = role_cfg(RoleCfgOpts {
        id: 1,
        dir: &dw1,
        pb: pw1,
        roles: vec![NodeRole::Consensus],
        peers: w_peers.clone(),
        kv_seeds: Vec::new(),
        obj_peers: Vec::new(),
        uds: None,
      });
      let cw2 = role_cfg(RoleCfgOpts {
        id: 2,
        dir: &dw2,
        pb: pw2,
        roles: vec![NodeRole::Consensus],
        peers: w_peers.clone(),
        kv_seeds: Vec::new(),
        obj_peers: Vec::new(),
        uds: None,
      });
      let cw3 = role_cfg(RoleCfgOpts {
        id: 3,
        dir: &dw3,
        pb: pw3,
        roles: vec![NodeRole::Consensus],
        peers: w_peers.clone(),
        kv_seeds: Vec::new(),
        obj_peers: Vec::new(),
        uds: None,
      });
      let c9 = role_cfg(RoleCfgOpts {
        id: 9,
        dir: &d9,
        pb: p9,
        roles: vec![NodeRole::Obj],
        peers: Vec::new(),
        kv_seeds: Vec::new(),
        obj_peers: Vec::new(),
        uds: None,
      });
      let uds10 = uds_dir.join("admin.sock");
      let c10 = role_cfg(RoleCfgOpts {
        id: 10,
        dir: &d10,
        pb: p10,
        roles: vec![NodeRole::Kv],
        peers: w_peers.clone(),
        kv_seeds: vec![w1, w2, w3],
        obj_peers: vec![o9],
        uds: Some(uds10.clone()),
      });
      let c11 = role_cfg(RoleCfgOpts {
        id: 11,
        dir: &d11,
        pb: p11,
        roles: vec![NodeRole::Kv],
        peers: w_peers.clone(),
        kv_seeds: vec![w1, w2, w3],
        obj_peers: vec![o9],
        uds: None,
      });
      let c12 = role_cfg(RoleCfgOpts {
        id: 12,
        dir: &d12,
        pb: p12,
        roles: vec![NodeRole::Kv],
        peers: w_peers.clone(),
        kv_seeds: vec![w1, w2, w3],
        obj_peers: vec![o9],
        uds: None,
      });
      let c11_rejoin = role_cfg(RoleCfgOpts {
        id: 11,
        dir: &d11,
        pb: p11,
        roles: vec![NodeRole::Kv],
        peers: w_peers,
        kv_seeds: vec![w1, w2, w3],
        obj_peers: vec![o9],
        uds: None,
      });
      let (aw_li, a9, a10, a11, a12) = (
        [cw1.admin_listen, cw2.admin_listen, cw3.admin_listen],
        c9.admin_listen,
        c10.admin_listen,
        c11.admin_listen,
        c12.admin_listen,
      );

      let (
        (sw1_tx, sw1_rx),
        (sw2_tx, sw2_rx),
        (sw3_tx, sw3_rx),
        (s9_tx, s9_rx),
        (s10_tx, s10_rx),
        (s11_tx, s11_rx),
        (s12_tx, s12_rx),
      ) = (
        mpmc::null_async(),
        mpmc::null_async(),
        mpmc::null_async(),
        mpmc::null_async(),
        mpmc::null_async(),
        mpmc::null_async(),
        mpmc::null_async(),
      );
      let hw1 = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(cw1, sw1_rx))
        .unwrap();
      let hw2 = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(cw2, sw2_rx))
        .unwrap();
      let hw3 = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(cw3, sw3_rx))
        .unwrap();
      let tok = admin_token();
      for a in aw_li {
        for _ in 0..240 {
          if http_req(
        a,
        &format!(
          "GET /api/v1/witness/status HTTP/1.1\r\nHost: {a}\r\nAuthorization: Bearer {tok}\r\nConnection: close\r\n\r\n"
        ),
      )
      .is_ok_and(|s| s.contains("\"member_li\":[1,2,3]"))
      {
        break;
      }
          std_sleep(Duration::from_millis(50));
        }
      }
      assert_witness_members_unchanged(&aw_li);
      let h9 = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(c9, s9_rx))
        .unwrap();
      assert!(
        wait_healthz_status(a9, "HTTP/1.1 200", 240),
        "obj node 9 ready"
      );
      let h10 = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(c10, s10_rx))
        .unwrap();
      let h11 = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(c11, s11_rx))
        .unwrap();
      let h12 = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(c12, s12_rx))
        .unwrap();
      send_uds_init_single(&uds10);
      assert!(
        wait_healthz_status(a10, "HTTP/1.1 200", 240)
          && wait_healthz_status(a11, "HTTP/1.1 200", 240)
          && wait_healthz_status(a12, "HTTP/1.1 200", 240),
        "all 3 pure KV nodes ready"
      );
      assert_witness_members_unchanged(&aw_li);

      struct Ready3 {
        target_sid: u64,
        old_inc_11: u64,
      }
      let (
        (ready_tx, ready_rx),
        (takeover_tx, takeover_rx),
        (rejoined_tx, rejoined_rx),
        (done_tx, done_rx),
      ) = (
        mpmc::one_async::<Ready3>(),
        mpmc::one_async::<(NodeId, u64)>(),
        mpmc::one_async::<()>(),
        mpmc::one_async::<()>(),
      );

      let cli_h = ThreadBuilder::new().spawn(move || {
    hio::Runtime::new().expect("rt if37c cli").block_on(async move {
      let stop = Shutdown::new();
      let (client, ep, tracked) = build_remote_kv_client(95, &[w1, w2, w3], 0).await.expect("build client");
      let sync_hs = spawn_topo_sync_loops(TopoSyncArgs { client: Rc::clone(&client), ep, self_node: NodeId(95), seed_addrs: vec![w1, w2, w3], tracked, local_topo: None }, &stop).expect("sync");
      let kv = NodeKvBackend::remote(RemoteKvStore::new(Rc::clone(&client)).expect("remote kv"));

      let (mut keys_by_shard, mut owners) = (BTreeMap::new(), BTreeMap::new());
      for i in 0..1024_u32 {
        let k = format!("if37c-probe-{i}").into_bytes();
        let _ = kv.get(&k, None, None).await;
        if let Ok(f) = kv.shard_fence(&k) {
          keys_by_shard.entry(f.shard.0).or_insert(k);
          owners.insert(f.shard.0, f.owner);
        }
        if keys_by_shard.len() == 8 { break; }
      }
      assert_eq!(keys_by_shard.len(), 8);
      let (&target_sid, _) = owners.iter().find(|&(_, &o)| o == NodeId(11)).expect("shard on 11");
      let (&survivor_sid, _) = owners.iter().find(|&(_, &o)| o == NodeId(10) || o == NodeId(12)).expect("shard on survivor");
      let k_target = keys_by_shard[&target_sid].clone();
      let old_epoch = kv.shard_fence(&k_target).expect("old fence").epoch.0;
      let snap0 = client.topo_snapshot();
      let old_inc_11 = snap0.member_li.iter().find(|m| m.id == NodeId(11)).expect("m11").incarnation;
      let inc_10_init = snap0.member_li.iter().find(|m| m.id == NodeId(10)).expect("m10").incarnation;
      let inc_12_init = snap0.member_li.iter().find(|m| m.id == NodeId(12)).expect("m12").incarnation;

      // Establish old connection to p11 BEFORE node 11 disconnects.
      let old_ep = PlainEndpoint::bind(current_net_core(), SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0), PlainCfg::new(DcidRoute::new(0, 21))).expect("old ep");
      let old_conn_11 = RpcClient::new(old_ep.connect(p11).await.expect("old conn 11"));
      let _: KvGetResp = old_conn_11.unary_with_opts(SVC_KV, M_GET, &KvGetReq { shard_id: target_sid, epoch: Some(old_epoch), key: k_target.clone() }, CallOpts::default().with_timeout(Duration::from_secs(2))).await.expect("old conn pre-kill");

      let (rw_stop, confirmed, uncertain, tk_tx) = (
        Rc::new(Cell::new(false)), Rc::new(RefCell::new(Vec::<(Vec<u8>, Vec<u8>)>::new())),
        Rc::new(RefCell::new(Vec::<(Vec<u8>, Vec<u8>)>::new())), Rc::new(RefCell::new(Some(takeover_tx))),
      );
      let spawn_writer = |sid: u64, tag: &'static str, watch_takeover: bool| {
        let (kv_w, rws, conf, unc, tk) = (kv.clone(), Rc::clone(&rw_stop), Rc::clone(&confirmed), Rc::clone(&uncertain), Rc::clone(&tk_tx));
        let static_router = ClusterRouter::new(NodeId(95), 8, TopoView::default()).unwrap();
        spawn_local(async move {
          let (mut seq, mut probe) = (0_u64, 0_u64);
          while !rws.get() {
            seq += 1;
            let k = loop { probe += 1; let cand = format!("if37c-{tag}-{seq}-{probe}").into_bytes(); if static_router.shard_for_key(&cand) == Ok(ShardId(sid)) { break cand; } };
            let v = format!("val-{tag}-{seq}").into_bytes();
            let fence = match kv_w.shard_fence(&k) {
              Ok(f) => f,
              Err(_) => { let _ = kv_w.get(&k, None, None).await; sleep(Duration::from_millis(50)).await; continue; }
            };
            match kv_w.write_batch(&[fence], &[WriteItem { key: k.clone(), op: WriteOp::Put(v.clone()), cond: WriteCond::None }], None).await {
              Ok(_) => {
                if let Ok(Some(got)) = kv_w.get(&k, None, None).await { assert_eq!(got, v); }
                conf.borrow_mut().push((k, v));
                if watch_takeover && fence.owner != NodeId(11) && fence.epoch.0 > old_epoch && let Some(tx) = tk.borrow_mut().take() {
                  let _ = tx.try_send((fence.owner, fence.epoch.0));
                }
                sleep(Duration::from_millis(200)).await;
              }
              Err(_) => { unc.borrow_mut().push((k, v)); sleep(Duration::from_millis(200)).await; }
            }
          }
        })
      };
      let (wt, wo) = (spawn_writer(target_sid, "t", true), spawn_writer(survivor_sid, "s", false));
      while confirmed.borrow().len() < 8 { sleep(Duration::from_millis(20)).await; }
      let _ = ready_tx.try_send(Ready3 { target_sid, old_inc_11 });

      let _ = rejoined_rx.recv().await;
      let mut new_inc_11 = 0_u64;
      for _ in 0..160 {
        let s = client.topo_snapshot();
        if let Some(m) = s.member_li.iter().find(|m| m.id == NodeId(11)) && m.incarnation > old_inc_11 && m.state == MemberState::Active && client.has_peer(NodeId(11)) {
          new_inc_11 = m.incarnation;
          break;
        }
        sleep(Duration::from_millis(50)).await;
      }
      assert!(new_inc_11 > old_inc_11, "node 11 must rejoin with higher incarnation");
      sleep(Duration::from_millis(200)).await;
      rw_stop.set(true);
      wt.await.expect("writer target panicked");
      wo.await.expect("writer survivor panicked");

      // Surviving KV nodes 10 and 12 never restarted.
      let cur_snap = client.topo_snapshot();
      let m10 = cur_snap.member_li.iter().find(|m| m.id == NodeId(10)).expect("m10");
      let m12 = cur_snap.member_li.iter().find(|m| m.id == NodeId(12)).expect("m12");
      assert_eq!((m10.incarnation, m10.state), (inc_10_init, MemberState::Active));
      assert_eq!((m12.incarnation, m12.state), (inc_12_init, MemberState::Active));

      // Delayed old-incarnation heartbeat, announce, and MarkDown lifecycle must all be rejected by witness.
      let w_ep = PlainEndpoint::bind(current_net_core(), SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0), PlainCfg::new(DcidRoute::new(0, 22))).expect("w ep");
      let w_rpc = RpcClient::new(w_ep.connect(w1).await.expect("conn w1"));
      let (hb_ok, hb_err): (bool, String) = w_rpc.unary_with_opts(SVC_TOPO, M_TOPO_HEARTBEAT, &(11_u64, old_inc_11), CallOpts::default().with_timeout(Duration::from_secs(2))).await.expect("stale hb rpc");
      assert!(!hb_ok && !hb_err.is_empty(), "stale heartbeat must be rejected: {hb_ok} {hb_err}");

      let ep_wire = encode_endpoint_set(&single_endpoint_set(p11, NetClass::Private, PlaneMask::ALL).unwrap());
      let stale_ann = (11_u64, old_inc_11, Locality::default().to_raw_parts(), ep_wire, NodeRoleMask::DATA.raw(), NodeRoleMask::DATA.raw(), true, vec![(target_sid, 11_u64, old_epoch)]);
      let ann_resp: WireSyncTuple = w_rpc.unary_with_opts(SVC_TOPO, M_TOPO_ANNOUNCE, &stale_ann, CallOpts::default().with_timeout(Duration::from_secs(3))).await.expect("stale ann rpc");
      assert!(ann_resp.0 == 0 && !ann_resp.5.is_empty(), "stale announce must be rejected: {ann_resp:?}");

      let stale_md_req: (u8, u64, u64, u64, u64, u32) = (2_u8, 11_u64, old_inc_11, 0, 1, 0);
      let md_resp: WireSyncTuple = w_rpc.unary_with_opts(SVC_TOPO, M_TOPO_LIFECYCLE, &stale_md_req, CallOpts::default().with_timeout(Duration::from_secs(3))).await.expect("stale markdown rpc");
      assert!(md_resp.0 == 0 && !md_resp.5.is_empty(), "stale MarkDown lifecycle must be rejected: {md_resp:?}");

      // Connection isolation on same NodeId(11) + same socket p11: old_conn_11 fails, new_conn_11 works.
      let old_conn_get = old_conn_11.unary_with_opts::<_, KvGetResp>(SVC_KV, M_GET, &KvGetReq { shard_id: target_sid, epoch: Some(old_epoch), key: k_target.clone() }, CallOpts::default().with_timeout(Duration::from_millis(800))).await;
      assert!(old_conn_get.is_err(), "old connection must fail after rejoin: {old_conn_get:?}");
      let old_conn_topo = old_conn_11.unary_with_opts::<_, WireSyncTuple>(SVC_TOPO, M_TOPO_SNAPSHOT, &(0_u64, 0_u64), CallOpts::default().with_timeout(Duration::from_millis(800))).await;
      assert!(old_conn_topo.is_err(), "old topo connection must fail after rejoin: {old_conn_topo:?}");

      let new_ep = PlainEndpoint::bind(current_net_core(), SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0), PlainCfg::new(DcidRoute::new(0, 23))).expect("new ep");
      let new_conn_11 = RpcClient::new(new_ep.connect(p11).await.expect("new conn 11"));
      let new_snap_resp: WireSyncTuple = new_conn_11.unary_with_opts(SVC_TOPO, M_TOPO_SNAPSHOT, &(0_u64, 0_u64), CallOpts::default().with_timeout(Duration::from_secs(2))).await.expect("new conn topo works");
      assert_eq!(new_snap_resp.0, 3);

      // Stale writes strictly return NotOwner or StaleEpoch.
      let cur_fence = wait_shard_fence_retry(&kv, &k_target).await.expect("cur fence");
      assert!(cur_fence.owner != NodeId(11) && cur_fence.epoch.0 > old_epoch, "unexpected owner/epoch: {cur_fence:?}");
      let r_not_owner = kv.write_batch(&[ShardFence::new(ShardId(target_sid), NodeId(11), Epoch::new(old_epoch))], &[WriteItem { key: k_target.clone(), op: WriteOp::Put(b"stale1".to_vec()), cond: WriteCond::None }], None).await;
      assert!(matches!(r_not_owner, Err(KvErr::NotOwner { expected, actual: NodeId(11) }) if expected == cur_fence.owner), "expected NotOwner, got {r_not_owner:?}");
      let r_stale_ep = kv.write_batch(&[ShardFence::new(ShardId(target_sid), cur_fence.owner, Epoch::new(old_epoch))], &[WriteItem { key: k_target.clone(), op: WriteOp::Put(b"stale2".to_vec()), cond: WriteCond::None }], None).await;
      assert!(matches!(r_stale_ep, Err(KvErr::StaleEpoch { expected, actual }) if expected == cur_fence.epoch && actual.0 == old_epoch), "expected StaleEpoch, got {r_stale_ep:?}");

      // Zero confirmed write loss & uncertain writes converged cleanly.
      let (confirmed_li, uncertain_li) = (mem::take(&mut *confirmed.borrow_mut()), mem::take(&mut *uncertain.borrow_mut()));
      for (k, v) in &confirmed_li { assert_eq!(kv.get(k, None, None).await.expect("read confirmed"), Some(v.clone()), "confirmed write lost"); }
      for (k, v) in &uncertain_li {
        let got = kv.get(k, None, None).await.expect("reconcile uncertain");
        assert!(got.is_none() || got.as_ref() == Some(v), "uncertain write corrupted: {got:?}");
      }

      stop.trigger();
      for h in sync_hs { let _ = h.await; }
      let _ = done_tx.try_send(());
    });
  }).unwrap();

      let info = loop {
        if let Ok(r) = ready_rx.try_recv() {
          break r;
        }
        std_sleep(Duration::from_millis(20));
      };
      assert_witness_members_unchanged(&aw_li);

      // Stop node 11 without drain -> heartbeat timeout auto MarkDown + proactive survivor takeover (< 20s, zero 30s QUIC hang).
      drop(s11_tx);
      h11.join().unwrap().unwrap();
      let deadline = Instant::now() + Duration::from_secs(20);
      let mut took_over = false;
      while Instant::now() < deadline {
        if takeover_rx.try_recv().is_ok() {
          took_over = true;
          break;
        }
        std_sleep(Duration::from_millis(50));
      }
      if !took_over {
        let (_, _, _, _, snap_bytes, _): WireSyncTuple =
          hio::Runtime::new().unwrap().block_on(async {
            let e = PlainEndpoint::bind(
              current_net_core(),
              SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
              PlainCfg::new(DcidRoute::new(0, 25)),
            )
            .unwrap();
            RpcClient::new(e.connect(w1).await.unwrap())
              .unary_with_opts(
                SVC_TOPO,
                M_TOPO_SNAPSHOT,
                &(0_u64, 0_u64),
                CallOpts::default().with_timeout(Duration::from_secs(3)),
              )
              .await
              .unwrap()
          });
        let snap = TopoSnapshot::decode(&snap_bytes).expect("decode w1 snap");
        panic!(
          "target shard {} not taken over within 20s; snap={snap:?}",
          info.target_sid
        );
      }

      // While node 11 is Down, delayed old heartbeat + old announce must both be rejected, witness member_li unchanged,
      // and all 8 shards must be owned by surviving nodes (zero stranded tombstones / orphaned shard 0).
      hio::Runtime::new().unwrap().block_on(async {
    let e = PlainEndpoint::bind(current_net_core(), SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0), PlainCfg::new(DcidRoute::new(0, 24))).unwrap();
    let wrpc = RpcClient::new(e.connect(w1).await.unwrap());
    let mut snap = TopoView::default().snapshot();
    let wait_all = Instant::now() + Duration::from_secs(10);
    while Instant::now() < wait_all {
      let snap_wire: WireSyncTuple = wrpc.unary_with_opts(SVC_TOPO, M_TOPO_SNAPSHOT, &(0_u64, 0_u64), CallOpts::default().with_timeout(Duration::from_secs(3))).await.unwrap();
      snap = TopoSnapshot::decode(&snap_wire.4).expect("decode w1 snap");
      let all_recovered = (0..8_u64).all(|sid| {
        snap.shard_override_li.iter().any(|(s, ov, _)| s.0 == sid && ov.owner != NodeId(11))
      });
      if all_recovered { break; }
      hio_exec::sleep(Duration::from_millis(100)).await;
    }
    assert!(snap.member_li.iter().any(|m| m.id == NodeId(11) && m.state == MemberState::Down), "node 11 must be Down: {snap:?}");
    for sid in 0..8_u64 {
      assert!(
        snap.shard_override_li.iter().any(|(s, ov, _)| s.0 == sid && ov.owner != NodeId(11)),
        "orphan shard {sid} must be proactively taken over by survivor without poisoned conn: {snap:?}"
      );
    }
    let (hb_ok, _): (bool, String) = wrpc.unary_with_opts(SVC_TOPO, M_TOPO_HEARTBEAT, &(11_u64, info.old_inc_11), CallOpts::default().with_timeout(Duration::from_secs(2))).await.unwrap();
    assert!(!hb_ok, "heartbeat for Down member must be rejected");
  });
      assert_witness_members_unchanged(&aw_li);

      let a11_b = c11_rejoin.admin_listen;
      let (s11b_tx, s11b_rx) = mpmc::null_async();
      let h11b = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(c11_rejoin, s11b_rx))
        .unwrap();
      assert!(
        wait_healthz_status(a11_b, "HTTP/1.1 200", 240),
        "rejoined node 11 ready"
      );
      assert_witness_members_unchanged(&aw_li);
      let _ = rejoined_tx.try_send(());
      while done_rx.try_recv().is_err() {
        assert!(!cli_h.is_finished(), "client thread panicked early");
        std_sleep(Duration::from_millis(30));
      }
      cli_h.join().unwrap();
      assert_witness_members_unchanged(&aw_li);

      drop((s11b_tx, s12_tx, s10_tx, s9_tx, sw1_tx, sw2_tx, sw3_tx));
      h11b.join().unwrap().unwrap();
      h12.join().unwrap().unwrap();
      h10.join().unwrap().unwrap();
      h9.join().unwrap().unwrap();
      hw1.join().unwrap().unwrap();
      hw2.join().unwrap().unwrap();
      hw3.join().unwrap().unwrap();
      for d in [dw1, dw2, dw3, d9, d10, d11, d12, uds_dir] {
        let _ = fs::remove_dir_all(d);
      }
    },
  );
}

use core::{cell::Cell, future::Future, pin::Pin, time::Duration};
use std::{
  env, fs,
  io::{Read, Result as IoResult, Write},
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, TcpStream, UdpSocket},
  os::unix::net::UnixStream as StdUnixStream,
  panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
  path::{Path, PathBuf},
  process,
  rc::Rc,
  thread::{JoinHandle, sleep as std_sleep},
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_base::{
  TimeoutCeiling,
  admin_uds::{
    UDS_FRAME_LEN_PREFIX_BYTE, decode_uds_frame_len, decode_uds_payload, encode_uds_frame,
  },
};
use anydb_cli::{cfg::SslMode, wire::ClientCfg};
use anydb_net::Shutdown;
use anydb_pg_engine::{AnyDbConfig, EngineCtx};
use anydb_pg_proto::ServerSecret;
use anydb_spi_kv::{KvStore, ShardFence};
use anydb_spi_type::EngineId;
use anydb_srv::{
  config::{self, DaemonCfg, FileCfg},
  error::Result as SrvResult,
  role::{CompiledRoleMask, NodeRole, validate_node_roles},
  server::{
    admin_uds::{AdminUdsChallenge, AdminUdsRequest, AdminUdsResponse},
    kv_adapter::NodeKvBackend,
    node_kv::boot_node_kv,
    node_topo::{M_SHARD_DRAIN, SVC_TOPO, ShardCtrlReq, ShardCtrlResp, ShardDrainReq},
  },
};
use clap_args::clap::Command;
use hio::{current_net_core, time::sleep};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint};
use hio_rpc::{CallOpts, RpcClient};

thread_local! {
  static E2E_SEQ: Cell<u64> = const { Cell::new(0) };
}

pub(super) fn unique_dir(tag: &str) -> PathBuf {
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

pub(super) fn free_tcp_addr() -> SocketAddr {
  TcpListener::bind("127.0.0.1:0")
    .expect("bind tcp")
    .local_addr()
    .expect("tcp addr")
}

pub(super) fn free_peer_block() -> SocketAddr {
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

pub(super) fn base_daemon_cfg(dir: &Path) -> DaemonCfg {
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

pub(super) struct StorageCfgOpts<'a> {
  pub(super) node_id: u32,
  pub(super) dir: &'a Path,
  pub(super) peer_base: SocketAddr,
  pub(super) peers: Vec<(u32, SocketAddr)>,
  pub(super) learner: bool,
  pub(super) init_shards: Option<Vec<u64>>,
  pub(super) kv_seeds: Vec<SocketAddr>,
  pub(super) obj_peers: Vec<SocketAddr>,
  pub(super) uds_path: Option<PathBuf>,
}

pub(super) fn storage_cfg(opts: StorageCfgOpts<'_>) -> DaemonCfg {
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

pub(super) fn query_only_sql_cfg(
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

pub(super) fn admin_token() -> String {
  env::var("ANYDB_ADMIN_TOKEN")
    .ok()
    .filter(|v| !v.is_empty())
    .unwrap_or_else(|| String::from(TEST_ADMIN_TOKEN))
}

pub(super) fn with_admin_token_env(test_name: &str, body: impl FnOnce()) {
  if env::var("ANYDB_ADMIN_TOKEN").is_ok_and(|v| !v.is_empty()) {
    let res = catch_unwind(AssertUnwindSafe(body));
    if let Ok(done_path) = env::var("ANYDB_RL10_07_DONE") {
      let _ = fs::write(&done_path, if res.is_ok() { "ok" } else { "panic" });
    }
    if let Err(payload) = res {
      resume_unwind(payload);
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

pub(super) fn http_req(addr: SocketAddr, req: &str) -> IoResult<String> {
  let mut s = TcpStream::connect(addr)?;
  s.set_read_timeout(Some(Duration::from_secs(10)))?;
  s.write_all(req.as_bytes())?;
  let mut out = String::new();
  s.read_to_string(&mut out)?;
  Ok(out)
}

pub(super) fn wait_healthz_status(addr: SocketAddr, want_prefix: &str, tries: usize) -> bool {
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

pub(super) type NodeJoin = JoinHandle<SrvResult<()>>;

pub(super) fn send_uds_init(sock: &Path, h1: NodeJoin, h2: NodeJoin) -> (NodeJoin, NodeJoin) {
  let mut conn = None;
  for _ in 0..480 {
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
  let mut stream = conn.expect("connect admin UDS");
  stream
    .set_read_timeout(Some(Duration::from_secs(12)))
    .expect("timeout");
  let mut hdr = [0u8; UDS_FRAME_LEN_PREFIX_BYTE];
  stream.read_exact(&mut hdr).expect("read challenge hdr");
  let ch_len = decode_uds_frame_len(hdr).expect("decode challenge len");
  let mut ch_buf = vec![0u8; ch_len];
  stream.read_exact(&mut ch_buf).expect("read challenge");
  let _parsed: AdminUdsChallenge = decode_uds_payload(&ch_buf).expect("decode challenge");
  let frame = encode_uds_frame(&AdminUdsRequest::Init {
    admin_user: String::from("admin"),
    password: String::from("TestPassw0rd!"),
    engine_mask: u64::MAX,
  })
  .expect("encode init");
  stream.write_all(&frame).expect("write init");
  stream.flush().expect("flush init");
  stream.read_exact(&mut hdr).expect("read resp hdr");
  let resp_len = decode_uds_frame_len(hdr).expect("decode resp len");
  let mut resp_buf = vec![0u8; resp_len];
  stream.read_exact(&mut resp_buf).expect("read resp");
  let parsed: AdminUdsResponse = decode_uds_payload(&resp_buf).expect("decode resp");
  assert!(parsed.ok, "init failed: {:?}", parsed.message);
  (h1, h2)
}

pub(super) fn seed_default_pg_org_via_remote_kv(kv_seeds: Vec<SocketAddr>) {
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
    let boot_fut: Pin<Box<dyn Future<Output = _>>> =
      Box::pin(boot_node_kv(&cli_cfg, roles, 99, 0, None, &stop));
    let (kv_opt, hs) = boot_fut.await.expect("remote kv for seeding");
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
    let seed_fut: Pin<Box<dyn Future<Output = _>>> =
      Box::pin(engine.seed("default", "anydb", "anydb", TimeoutCeiling::default()));
    let (_org, _db, mut role) = seed_fut.await.expect("seed default org/db/role");
    role.scram_verifier = Some(
      ServerSecret::from_password(b"secret", b"anydb-salt", 4096)
        .expect("scram")
        .encode()
        .into_bytes(),
    );
    let alter_fut: Pin<Box<dyn Future<Output = _>>> = Box::pin(engine.alter_role(&role));
    alter_fut.await.expect("set scram password");
    stop.trigger();
    for h in hs {
      let _ = h.await;
    }
  });
  let _ = fs::remove_dir_all(&dir);
}

pub(super) fn shard_ctrl_rpc(
  target_kv: SocketAddr,
  method_id: u32,
  shard_id: u64,
) -> ShardCtrlResp {
  hio::Runtime::new().expect("rt shard ctrl").block_on(async {
    let ep = PlainEndpoint::bind(
      current_net_core(),
      SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
      PlainCfg::new(DcidRoute::new(0, 12)),
    )
    .expect("ep");
    let rpc = RpcClient::new(ep.connect(target_kv).await.expect("connect target kv"));
    if method_id == M_SHARD_DRAIN {
      rpc
        .unary_with_opts(
          SVC_TOPO,
          method_id,
          &ShardDrainReq {
            shard_id,
            expected_owner: None,
            expected_epoch: None,
          },
          CallOpts::default().with_timeout(Duration::from_secs(12)),
        )
        .await
        .expect("shard drain rpc")
    } else {
      rpc
        .unary_with_opts(
          SVC_TOPO,
          method_id,
          &ShardCtrlReq { shard_id },
          CallOpts::default().with_timeout(Duration::from_secs(12)),
        )
        .await
        .expect("shard ctrl rpc")
    }
  })
}

pub(super) fn pg_connect_cfg(port: u16) -> ClientCfg {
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

pub(super) fn peer_off(base: SocketAddr, off: u16) -> SocketAddr {
  SocketAddr::new(base.ip(), base.port() + off)
}

pub(super) struct RoleCfgOpts<'a> {
  pub(super) id: u32,
  pub(super) dir: &'a Path,
  pub(super) pb: SocketAddr,
  pub(super) roles: Vec<NodeRole>,
  pub(super) peers: Vec<(u32, SocketAddr)>,
  pub(super) kv_seeds: Vec<SocketAddr>,
  pub(super) obj_peers: Vec<SocketAddr>,
  pub(super) uds: Option<PathBuf>,
}

pub(super) fn role_cfg(opts: RoleCfgOpts<'_>) -> DaemonCfg {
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

pub(super) fn assert_witness_members_unchanged(admins: &[SocketAddr]) {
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

pub(super) fn send_uds_init_single(sock: &Path) {
  let mut conn = None;
  for _ in 0..480 {
    if let Ok(s) = StdUnixStream::connect(sock) {
      conn = Some(s);
      break;
    }
    std_sleep(Duration::from_millis(50));
  }
  let mut stream = conn.expect("connect admin UDS");
  stream
    .set_read_timeout(Some(Duration::from_secs(12)))
    .expect("timeout");
  let mut hdr = [0u8; UDS_FRAME_LEN_PREFIX_BYTE];
  stream.read_exact(&mut hdr).expect("challenge hdr");
  let ch_len = decode_uds_frame_len(hdr).expect("challenge len");
  let mut ch_buf = vec![0u8; ch_len];
  stream.read_exact(&mut ch_buf).expect("challenge");
  let _parsed: AdminUdsChallenge = decode_uds_payload(&ch_buf).expect("decode challenge");
  let frame = encode_uds_frame(&AdminUdsRequest::Init {
    admin_user: String::from("admin"),
    password: String::from("TestPassw0rd!"),
    engine_mask: u64::MAX,
  })
  .expect("enc");
  stream.write_all(&frame).expect("write");
  stream.flush().expect("flush");
  stream.read_exact(&mut hdr).expect("resp hdr");
  let resp_len = decode_uds_frame_len(hdr).expect("resp len");
  let mut resp_buf = vec![0u8; resp_len];
  stream.read_exact(&mut resp_buf).expect("resp");
  let parsed: AdminUdsResponse = decode_uds_payload(&resp_buf).expect("decode resp");
  assert!(parsed.ok, "init failed: {:?}", parsed.message);
}

pub(super) async fn wait_shard_fence_retry(kv: &NodeKvBackend, key: &[u8]) -> Option<ShardFence> {
  for _ in 0..40 {
    if let Ok(f) = kv.shard_fence(key) {
      return Some(f);
    }
    let _ = kv.get(key, None, None).await;
    sleep(Duration::from_millis(50)).await;
  }
  None
}

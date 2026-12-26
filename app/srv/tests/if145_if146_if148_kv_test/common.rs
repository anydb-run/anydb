use core::{cell::Cell, future::Future, time::Duration};
use std::{
  env, fs,
  io::{Read, Result as IoResult, Write},
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, TcpStream, UdpSocket},
  os::unix::net::UnixStream as StdUnixStream,
  panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
  path::{Path, PathBuf},
  process,
  thread::sleep as std_sleep,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_base::admin_uds::{
  UDS_FRAME_LEN_PREFIX_BYTE, decode_uds_frame_len, decode_uds_payload, encode_uds_frame,
};
use anydb_kv_shard::lease_rpc::{
  LeaseRpcResp, LeaseViewReq, M_LEASE_VIEW, SVC_LEASE, WireLeaseView,
};
use anydb_spi_type::EngineId;
use anydb_srv::{
  config::{self, DaemonCfg, FileCfg},
  role::NodeRole,
  server::{
    admin_uds::{AdminUdsChallenge, AdminUdsRequest, AdminUdsResponse},
    node_topo::{SVC_TOPO, ShardCtrlResp},
  },
};
use clap_args::clap::Command;
use hio::current_net_core;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint};
use hio_rpc::{CallOpts, RpcClient};

thread_local! {
  static KV_TEST_SEQ: Cell<u64> = const { Cell::new(0) };
}

pub(super) fn unique_dir(tag: &str) -> PathBuf {
  let seq = KV_TEST_SEQ.with(|c| {
    let n = c.get() + 1;
    c.set(n);
    n
  });
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-kv-{tag}-{}-{nonce}-{seq}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir).expect("create temp dir");
  dir
}

pub(super) fn free_tcp_addr() -> SocketAddr {
  let l = TcpListener::bind("127.0.0.1:0").expect("bind tcp");
  l.local_addr().expect("tcp addr")
}

pub(super) fn free_peer_block() -> SocketAddr {
  for _ in 0..48 {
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

pub(super) fn peer_offset(base: SocketAddr, off: u16) -> SocketAddr {
  SocketAddr::new(base.ip(), base.port() + off)
}

pub(super) fn base_cfg(dir: &Path) -> DaemonCfg {
  let matches = config::configure_cmd(Command::new("anydbd"))
    .try_get_matches_from(["anydbd"])
    .expect("default matches");
  let mut cfg = config::build_cfg(&matches, FileCfg::default()).expect("default daemon cfg");
  cfg.conf_dir = dir.to_path_buf();
  cfg.engine.data_dir = Some(dir.to_path_buf());
  cfg.engine.worker_core_cnt = 1;
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  cfg
}

pub(super) fn witness_cfg(
  id: u32,
  dir: &Path,
  peer_base: SocketAddr,
  peers: Vec<(u32, SocketAddr)>,
  learner: bool,
  shard_count: u32,
) -> DaemonCfg {
  let mut c = base_cfg(dir);
  c.engine.node_id = Some(id);
  c.admin_listen = free_tcp_addr();
  c.node.enabled_role_li = vec![NodeRole::Consensus];
  c.node.peer_listen = Some(peer_base);
  c.node.consensus_peer_li = peers;
  c.node.consensus_learner = learner;
  c.node.shard_count = Some(shard_count);
  c
}

pub(super) struct DataNodeSpec {
  pub(super) witness_peers: Vec<(u32, SocketAddr)>,
  pub(super) kv_seeds: Vec<SocketAddr>,
  pub(super) obj_peers: Vec<SocketAddr>,
  pub(super) shard_count: u32,
  pub(super) uds_path: Option<PathBuf>,
}

pub(super) fn data_cfg(
  id: u32,
  dir: &Path,
  peer_base: SocketAddr,
  spec: DataNodeSpec,
) -> DaemonCfg {
  let mut c = base_cfg(dir);
  c.engine.node_id = Some(id);
  c.admin_listen = free_tcp_addr();
  c.admin_uds = spec.uds_path;
  c.node.enabled_role_li = if spec.obj_peers.is_empty() {
    vec![NodeRole::Obj, NodeRole::Kv]
  } else {
    vec![NodeRole::Kv]
  };
  c.node.peer_listen = Some(peer_base);
  c.node.consensus_peer_li = spec.witness_peers;
  c.node.kv_peer_li = spec.kv_seeds;
  c.node.obj_peer_li = spec.obj_peers;
  c.node.shard_count = Some(spec.shard_count);
  c.node.init_shard_li = None;
  c
}

pub(super) fn compact_cfg(
  dir: &Path,
  kv_peers: Vec<SocketAddr>,
  obj_peers: Vec<SocketAddr>,
) -> DaemonCfg {
  let mut c = base_cfg(dir);
  c.engine.node_id = Some(99);
  c.engine.data_dir = None;
  c.admin_listen = free_tcp_addr();
  c.node.enabled_role_li = vec![NodeRole::Compact];
  c.node.kv_peer_li = kv_peers;
  c.node.obj_peer_li = obj_peers;
  c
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
  let mut buf = String::new();
  s.read_to_string(&mut buf)?;
  Ok(buf)
}

pub(super) fn http_post_json(addr: SocketAddr, path: &str, body: &str) -> String {
  let tok = admin_token();
  let req = format!(
    "POST {path} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer {tok}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
    body.len()
  );
  http_req(addr, &req).expect("http post")
}

pub(super) fn wait_http_200(addr: SocketAddr, path: &str) -> String {
  let auth = if path.starts_with("/api/v1/") {
    format!("Authorization: Bearer {}\r\n", admin_token())
  } else {
    String::new()
  };
  let req = format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\n{auth}Connection: close\r\n\r\n");
  let mut last = String::new();
  for _ in 0..480 {
    match http_req(addr, &req) {
      Ok(resp) if resp.starts_with("HTTP/1.1 200") => return resp,
      Ok(resp) => last = resp,
      Err(err) => last = err.to_string(),
    }
    std_sleep(Duration::from_millis(50));
  }
  panic!("timed out waiting for HTTP 200 on {addr}{path}: {last}")
}

pub(super) fn wait_healthz(addr: SocketAddr) {
  let _ = wait_http_200(addr, "/healthz");
}

pub(super) fn send_uds_init(sock: &Path) {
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
    .set_read_timeout(Some(Duration::from_secs(15)))
    .expect("timeout");
  let mut hdr = [0u8; UDS_FRAME_LEN_PREFIX_BYTE];
  stream.read_exact(&mut hdr).expect("read challenge hdr");
  let ch_len = decode_uds_frame_len(hdr).expect("decode challenge len");
  let mut ch_buf = vec![0u8; ch_len];
  stream.read_exact(&mut ch_buf).expect("read challenge");
  let _parsed: AdminUdsChallenge = decode_uds_payload(&ch_buf).expect("decode challenge");
  let req = AdminUdsRequest::Init {
    admin_user: String::from("admin"),
    password: String::from("TestPassw0rd!"),
    engine_mask: u64::MAX,
  };
  let frame = encode_uds_frame(&req).expect("encode init");
  stream.write_all(&frame).expect("write init");
  stream.flush().expect("flush init");
  stream.read_exact(&mut hdr).expect("read resp hdr");
  let resp_len = decode_uds_frame_len(hdr).expect("decode resp len");
  let mut resp_buf = vec![0u8; resp_len];
  stream.read_exact(&mut resp_buf).expect("read resp");
  let parsed: AdminUdsResponse = decode_uds_payload(&resp_buf).expect("decode resp");
  assert!(parsed.ok, "init failed: {:?}", parsed.message);
}

pub(super) fn rpc_connect_block<F, Fut, T>(addr: SocketAddr, f: F) -> T
where
  F: FnOnce(RpcClient<hio::PlatDriver>) -> Fut,
  Fut: Future<Output = T>,
{
  hio::Runtime::new().expect("rt rpc").block_on(async {
    let ep = PlainEndpoint::bind(
      current_net_core(),
      SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
      PlainCfg::new(DcidRoute::new(0, 12)),
    )
    .expect("ep");
    f(RpcClient::new(ep.connect(addr).await.expect("connect rpc"))).await
  })
}

pub(super) fn shard_ctrl_rpc<Req: icode::Encode>(
  target_kv: SocketAddr,
  method_id: u32,
  req: &Req,
) -> ShardCtrlResp {
  rpc_connect_block(target_kv, |rpc| async move {
    rpc
      .unary_with_opts(
        SVC_TOPO,
        method_id,
        req,
        CallOpts::default().with_timeout(Duration::from_secs(12)),
      )
      .await
      .expect("shard ctrl rpc")
  })
}

pub(super) async fn view_lease(
  rpc: &RpcClient<hio::PlatDriver>,
  shard: u64,
) -> Option<WireLeaseView> {
  match rpc
    .unary_with_opts(
      SVC_LEASE,
      M_LEASE_VIEW,
      &LeaseViewReq { shard, sync: true },
      CallOpts::default().with_timeout(Duration::from_secs(3)),
    )
    .await
    .expect("view rpc")
  {
    LeaseRpcResp::View(v) => v,
    other => panic!("unexpected lease view resp: {other:?}"),
  }
}

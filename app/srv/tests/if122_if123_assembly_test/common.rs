#[cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-consensus"))]
use core::time::Duration;
use std::net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, UdpSocket};
#[cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-consensus"))]
use std::{
  env, fs,
  io::{Error as IoError, Read, Write},
  net::{Shutdown as StdShutdown, TcpStream},
  os::unix::net::UnixStream,
  path::{Path, PathBuf},
  process,
  thread::{Builder as ThreadBuilder, JoinHandle, sleep as std_sleep},
  time::{SystemTime, UNIX_EPOCH},
};

#[cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-consensus"))]
use anydb_base::admin_uds::{
  UDS_FRAME_LEN_PREFIX_BYTE, decode_uds_frame_len, decode_uds_payload, encode_uds_frame,
};
use anydb_spi_type::EngineId;
use anydb_srv::{
  config::{self, DaemonCfg, FileCfg},
  role::NodeRole,
};
#[cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-consensus"))]
use anydb_srv::{
  error::Result as SrvResult,
  server::{
    admin_uds::{AdminUdsChallenge, AdminUdsRequest, AdminUdsResponse},
    run_generic_topology_until_unpinned,
  },
};
use clap_args::clap::Command;
#[cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-consensus"))]
use hio_chan::{CloseHandle, mpmc};

pub(super) fn free_tcp_port() -> u16 {
  TcpListener::bind("127.0.0.1:0")
    .expect("bind tcp")
    .local_addr()
    .expect("tcp addr")
    .port()
}

pub(super) fn free_peer_block() -> SocketAddr {
  for _ in 0..32 {
    if let Ok(u0) = UdpSocket::bind("127.0.0.1:0") {
      let base = u0.local_addr().expect("u0").port();
      if base < 65000
        && UdpSocket::bind(("127.0.0.1", base + 1)).is_ok()
        && UdpSocket::bind(("127.0.0.1", base + 2)).is_ok()
      {
        return SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), base);
      }
    }
  }
  panic!("failed to reserve peer block");
}

pub(super) fn base_cfg_without_dir(roles: Vec<NodeRole>) -> DaemonCfg {
  let matches = config::configure_cmd(Command::new("anydbd"))
    .try_get_matches_from(["anydbd"])
    .expect("default matches");
  let mut cfg = config::build_cfg(&matches, FileCfg::default()).expect("default daemon cfg");
  cfg.engine.worker_core_cnt = 1;
  cfg.engine.node_id = Some(1);
  cfg.admin_listen = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), free_tcp_port());
  cfg.node.enabled_role_li = roles;
  cfg.node.nvme_li.clear();
  cfg.node.shard_count = Some(1);
  cfg.node.init_shard_li = Some(vec![0]);
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  cfg
}

#[cfg(feature = "role-consensus")]
const TEST_ADMIN_TOKEN: &str = "anydb-rl10-07-test-admin-token";

#[cfg(feature = "role-consensus")]
pub(super) fn admin_token() -> String {
  use std::env;

  env::var("ANYDB_ADMIN_TOKEN")
    .ok()
    .filter(|v| !v.is_empty())
    .unwrap_or_else(|| String::from(TEST_ADMIN_TOKEN))
}

#[cfg(feature = "role-consensus")]
pub(super) fn with_admin_token_env(test_name: &str, body: impl FnOnce()) {
  use core::time::Duration;
  use std::{
    env, fs,
    panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
    process,
    thread::sleep,
    time::{SystemTime, UNIX_EPOCH},
  };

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
    sleep(Duration::from_millis(50));
  }
  let _ = fs::remove_file(&done_file);
  assert_eq!(
    outcome.as_deref(),
    Some("ok"),
    "test {test_name} with ANYDB_ADMIN_TOKEN failed: outcome={outcome:?}"
  );
}

#[cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-consensus"))]
pub(super) fn unique_dir(tag: &str) -> PathBuf {
  let seq = free_tcp_port();
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!(
    "anydb-if122-123-{tag}-{}-{nonce}-{seq}",
    process::id()
  ));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir).expect("create temp dir");
  dir
}

#[cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-consensus"))]
pub(super) fn node_cfg(dir: &Path, roles: Vec<NodeRole>) -> DaemonCfg {
  let mut cfg = base_cfg_without_dir(roles);
  cfg.conf_dir = dir.to_path_buf();
  cfg.engine.data_dir = Some(dir.to_path_buf());
  cfg.node.peer_listen = Some(free_peer_block());
  cfg
}

#[cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-consensus"))]
fn send_uds_init(sock: &Path, h: &JoinHandle<SrvResult<()>>) {
  let mut stream = None;
  for _ in 0..200 {
    assert!(
      !h.is_finished(),
      "node thread exited early before creating admin UDS {}",
      sock.display()
    );
    if let Ok(conn) = UnixStream::connect(sock) {
      stream = Some(conn);
      break;
    }
    std_sleep(Duration::from_millis(25));
  }
  let mut conn = stream.unwrap_or_else(|| panic!("failed to connect admin UDS {}", sock.display()));
  conn
    .set_read_timeout(Some(Duration::from_secs(3)))
    .expect("uds timeout");
  let mut hdr = [0u8; UDS_FRAME_LEN_PREFIX_BYTE];
  conn.read_exact(&mut hdr).expect("read challenge hdr");
  let ch_len = decode_uds_frame_len(hdr).expect("decode challenge len");
  let mut ch_buf = vec![0u8; ch_len];
  conn.read_exact(&mut ch_buf).expect("read challenge");
  let _challenge: AdminUdsChallenge = decode_uds_payload(&ch_buf).expect("decode challenge");
  let req = AdminUdsRequest::Init {
    admin_user: String::from("admin"),
    password: String::from("TestPassw0rd!"),
    engine_mask: u64::MAX,
  };
  let frame = encode_uds_frame(&req).expect("encode init");
  conn.write_all(&frame).expect("write init");
  conn.flush().expect("flush init");
  conn.read_exact(&mut hdr).expect("read resp hdr");
  let resp_len = decode_uds_frame_len(hdr).expect("decode resp len");
  let mut resp_buf = vec![0u8; resp_len];
  conn.read_exact(&mut resp_buf).expect("read init resp");
  let resp: AdminUdsResponse = decode_uds_payload(&resp_buf).expect("decode init resp");
  assert!(resp.ok, "UDS Init failed: {resp:?}");
}

#[cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-consensus"))]
pub(super) fn http_req(addr: SocketAddr, raw: &str) -> Result<String, IoError> {
  let mut s = TcpStream::connect(addr)?;
  s.set_read_timeout(Some(Duration::from_secs(5)))?;
  s.write_all(raw.as_bytes())?;
  let _ = s.shutdown(StdShutdown::Write);
  let mut out = String::new();
  let _ = s.read_to_string(&mut out);
  Ok(out)
}

#[cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-consensus"))]
pub(super) fn wait_healthz(admin: SocketAddr) {
  for _ in 0..120 {
    if let Ok(out) = http_req(
      admin,
      &format!("GET /healthz HTTP/1.1\r\nHost: {admin}\r\nConnection: close\r\n\r\n"),
    ) && out.starts_with("HTTP/1.1 200")
    {
      return;
    }
    std_sleep(Duration::from_millis(40));
  }
  panic!("admin /healthz on {admin} did not become ready");
}

#[cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-consensus"))]
pub(super) type StorageNodeHandle = (
  SocketAddr,
  SocketAddr,
  SocketAddr,
  CloseHandle<mpmc::Null>,
  JoinHandle<SrvResult<()>>,
);

#[cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-consensus"))]
pub(super) fn start_storage_node(dir: &Path) -> StorageNodeHandle {
  let mut cfg = node_cfg(dir, vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus]);
  let peer_base = cfg.node.peer_listen.expect("peer_listen");
  let obj_addr = SocketAddr::new(peer_base.ip(), peer_base.port() + 1);
  let admin = cfg.admin_listen;
  let sock_path = PathBuf::from(format!(
    "/tmp/anydb-if122-{}-{}.sock",
    process::id(),
    admin.port()
  ));
  let _ = fs::remove_file(&sock_path);
  cfg.admin_uds = Some(sock_path.clone());
  let (stop_tx, stop_rx) = mpmc::null_async();
  let h = ThreadBuilder::new()
    .spawn(move || run_generic_topology_until_unpinned(cfg, stop_rx))
    .expect("spawn storage");
  send_uds_init(&sock_path, &h);
  let _ = fs::remove_file(&sock_path);
  wait_healthz(admin);
  (peer_base, obj_addr, admin, stop_tx, h)
}

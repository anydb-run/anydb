use core::fmt::Display;
#[cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-consensus"))]
use core::time::Duration;
#[cfg(feature = "role-consensus")]
use std::{env, fs, panic::resume_unwind, path::PathBuf, process, thread::JoinHandle};
use std::{
  error::Error as StdError,
  io::Error as IoError,
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener},
};
#[cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-consensus"))]
use std::{
  io::{Read, Write},
  net::{Shutdown as StdShutdown, TcpStream},
  os::unix::net::UnixStream,
  path::Path,
  thread::{Builder as ThreadBuilder, sleep as std_sleep},
};

#[cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-consensus"))]
use anydb_admin_proto::{
  UDS_FRAME_LEN_PREFIX_BYTE, decode_uds_frame_len, decode_uds_payload, encode_uds_frame,
};
use anydb_spi_type::EngineId;
use anydb_srv::{
  config::{self, DaemonCfg, FileCfg},
  role::NodeRole,
};
#[cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-consensus"))]
use anydb_srv::{
  error::{Error as SrvError, Result as SrvResult},
  role::NvmeDeviceCfg,
  server::{
    admin_uds::{AdminUdsChallenge, AdminUdsRequest, AdminUdsResponse},
    run_generic_topology_until_unpinned,
  },
};
use clap_args::clap::Command;
#[cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-consensus"))]
use hio_chan::{CloseHandle, mpmc};

#[path = "../support/port_window.rs"]
mod port_window;

use port_window::{cursor_for, port_free};

pub(super) type TestResult<T = ()> = Result<T, Box<dyn StdError>>;

pub(super) fn test_err(what: &str, err: impl Display) -> Box<dyn StdError> {
  Box::new(IoError::other(format!("{what}: {err}")))
}

pub(super) fn test_ctx<T, E: Display>(res: Result<T, E>, what: &str) -> TestResult<T> {
  res.map_err(|err| test_err(what, err))
}

#[cfg(feature = "role-kv")]
pub(super) fn test_reject<T, E: Display>(res: Result<T, E>, what: &str) -> TestResult<String> {
  match res {
    Ok(_) => Err(test_err(what, "expected rejection")),
    Err(err) => Ok(err.to_string()),
  }
}

#[cfg(all(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-consensus",
  any(
    feature = "worker_workerd",
    all(feature = "role-sql", feature = "role-cron")
  )
))]
pub(super) fn test_some<T>(opt: Option<T>, what: &str) -> TestResult<T> {
  opt.ok_or_else(|| test_err(what, "expected value"))
}

#[cfg(feature = "role-consensus")]
pub(super) fn join_thread<T>(handle: JoinHandle<T>, what: &str) -> TestResult<T> {
  handle.join().map_err(|_| test_err(what, "thread panicked"))
}

fn alloc_port_block(width: u16) -> TestResult<SocketAddr> {
  let cursor = cursor_for(true);
  let (start, end) = cursor.window();
  let span = u32::from(end - start) + 1;
  for _ in 0..span / u32::from(width) {
    let base = cursor.next_port(width);
    if base <= end.saturating_sub(width - 1) && (0..width).all(|off| port_free(base + off)) {
      return Ok(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), base));
    }
  }
  for _ in 0..48 {
    let Ok(probe) = TcpListener::bind("127.0.0.1:0") else {
      break;
    };
    let base = probe
      .local_addr()
      .map_err(|err| test_err("tcp addr", err))?
      .port();
    drop(probe);
    if base > 0 && base < 65_000 && (0..width).all(|off| port_free(base + off)) {
      return Ok(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), base));
    }
  }
  Err(test_err("reserve port block", "no free port block"))
}

pub(super) fn free_tcp_port() -> TestResult<u16> {
  Ok(alloc_port_block(1)?.port())
}

pub(super) fn free_peer_block() -> TestResult<SocketAddr> {
  alloc_port_block(3)
}

pub(super) fn base_cfg_without_dir(roles: Vec<NodeRole>) -> TestResult<DaemonCfg> {
  let matches = config::configure_cmd(Command::new("anydbd"))
    .try_get_matches_from(["anydbd"])
    .map_err(|err| test_err("default matches", err))?;
  let mut cfg = config::build_cfg(&matches, FileCfg::default())
    .map_err(|err| test_err("default daemon cfg", err))?;
  // Only storage fixtures bind an admin socket, in their own temporary directory.
  cfg.admin_uds = None;
  cfg.node_key = None;
  cfg.engine.shared.worker_core_cnt = 1;
  cfg.engine.shared.node_id = Some(1);
  cfg.admin_listen = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), free_tcp_port()?);
  cfg.node.cluster_id = roles.contains(&NodeRole::Consensus).then_some(1);
  cfg.node.enabled_role_li = roles;
  cfg.node.nvme_li.clear();
  cfg.node.shard_count = Some(1);
  cfg.node.init_shard_li = Some(vec![0]);
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  Ok(cfg)
}

#[cfg(feature = "role-consensus")]
pub(super) fn with_isolated_test_env<F>(test_name: &str, body: F) -> TestResult
where
  F: FnOnce() -> TestResult,
{
  use core::time::Duration;
  use std::{
    panic::{AssertUnwindSafe, catch_unwind},
    thread::sleep,
  };

  // Only exchange status in a fresh fixture directory.
  const CHILD: &str = "ANYDB_IF226_CHILD";
  if let Ok(name) = env::var(CHILD) {
    assert!(
      env::args().skip(1).eq(["--exact", test_name]),
      "unexpected child invocation"
    );
    let Some(id) = name.strip_prefix("anydb-if122-123-child-") else {
      return Err(test_err("child marker", name));
    };
    assert!(!id.is_empty() && id.bytes().all(|c| c.is_ascii_digit() || c == b'-'));
    let dir = env::temp_dir().join(name);
    fs::create_dir(dir.join("running"))
      .map_err(|err| test_err("claim test child directory", err))?;
    let res = catch_unwind(AssertUnwindSafe(body));
    let marker = match &res {
      Ok(Ok(())) => "ok",
      Ok(Err(err)) => {
        fs::write(dir.join("error"), err.to_string())
          .map_err(|ioerr| test_err("report test error", ioerr))?;
        "fail"
      }
      Err(_) => "panic",
    };
    fs::create_dir(dir.join(marker)).map_err(|err| test_err("report test result", err))?;
    return match res {
      Ok(Ok(())) => Ok(()),
      Ok(Err(err)) => Err(err),
      Err(payload) => resume_unwind(payload),
    };
  }

  let exe = env::current_exe().map_err(|err| test_err("current_exe", err))?;
  let dir = child_marker_dir()?;
  let Some(name) = dir.file_name().map(|name| name.as_encoded_bytes()) else {
    return Err(test_err("child directory", "missing file name"));
  };
  let rt = hio::Runtime::new().map_err(|err| test_err("hio runtime", err))?;
  rt.block_on(Box::pin(async {
    use hio::proc::{ProcSpawnDriver, SpawnOpt, StdioMode};
    use hio_trait::PathView;

    let arg_li = [
      PathView::new(b"--exact"),
      PathView::new(test_name.as_bytes()),
    ];
    // Nonempty, unused fixture paths exercise the configuration reset, even on clean hosts.
    let unused_socket = dir.join("unused.sock");
    let unused_key = dir.join("unused.key");
    let env_li = [
      (
        PathView::new(b"ANYDB_ADMIN_UDS"),
        PathView::from(unused_socket.as_path()),
      ),
      (
        PathView::new(b"ANYDB_NODE_KEY"),
        PathView::from(unused_key.as_path()),
      ),
      (PathView::new(CHILD.as_bytes()), PathView::new(name)),
    ];
    let opt = SpawnOpt::new()
      .with_arg_li(&arg_li)
      .with_env_li(&env_li)
      .with_stdin(StdioMode::Null)
      .with_stdout(StdioMode::Inherit)
      .with_stderr(StdioMode::Inherit);
    hio::current_driver()
      .proc_spawn(PathView::from(exe.as_path()), &opt, &[])
      .map_err(|err| test_err("spawn child test", err))?;
    Ok::<(), Box<dyn StdError>>(())
  }))?;
  let ok = dir.join("ok");
  let failed = dir.join("fail");
  let panicked = dir.join("panic");
  for _ in 0..3600 {
    if ok.is_dir() || failed.is_dir() || panicked.is_dir() {
      break;
    }
    sleep(Duration::from_millis(50));
  }
  let passed = ok.is_dir();
  let failed_flag = failed.is_dir();
  let panicked_flag = panicked.is_dir();
  let detail = if failed_flag {
    fs::read_to_string(dir.join("error")).unwrap_or_default()
  } else {
    String::new()
  };
  fs::remove_dir_all(dir).map_err(|err| test_err("clean child directory", err))?;
  assert!(!panicked_flag, "child test {test_name} panicked");
  assert!(!failed_flag, "child test {test_name} failed: {detail}");
  assert!(passed, "child test {test_name} did not report completion");
  Ok(())
}

#[cfg(feature = "role-consensus")]
fn child_marker_dir() -> TestResult<PathBuf> {
  use std::time::{SystemTime, UNIX_EPOCH};

  let seq = free_tcp_port()?;
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!(
    "anydb-if122-123-child-{}-{nonce}-{seq}",
    process::id()
  ));
  fs::create_dir(&dir).map_err(|err| test_err("create child temp dir", err))?;
  Ok(dir)
}

#[cfg(feature = "role-consensus")]
pub(super) fn unique_dir(_tag: &str) -> TestResult<PathBuf> {
  use core::sync::atomic::{AtomicU64, Ordering};
  use std::io::ErrorKind;

  static NEXT_DIR_IDX: AtomicU64 = AtomicU64::new(0);
  let pid = process::id();
  let tmp = env::temp_dir();
  // Keep Unix socket paths (`<dir>/admin.sock`) <= 96 bytes across macOS and Linux.
  #[cfg(unix)]
  let root = if tmp.as_os_str().len() > 24
    || tmp
      .join(format!("ad122-{pid}-999999/admin.sock"))
      .as_os_str()
      .len()
      > 96
  {
    PathBuf::from("/tmp")
  } else {
    tmp
  };
  #[cfg(not(unix))]
  let root = tmp;

  loop {
    let idx = NEXT_DIR_IDX.fetch_add(1, Ordering::Relaxed);
    let dir = root.join(format!("ad122-{pid}-{idx}"));
    #[cfg(unix)]
    let created = {
      use std::{fs::DirBuilder, os::unix::fs::DirBuilderExt};
      DirBuilder::new().mode(0o700).create(&dir)
    };
    #[cfg(not(unix))]
    let created = fs::create_dir(&dir);
    match created {
      Ok(()) => return Ok(dir),
      Err(err) if err.kind() == ErrorKind::AlreadyExists => continue,
      Err(err) => return Err(test_err("create fresh temp dir", err)),
    }
  }
}

#[cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-consensus"))]
pub(super) fn node_cfg(dir: &Path, roles: Vec<NodeRole>) -> TestResult<DaemonCfg> {
  let mut cfg = base_cfg_without_dir(roles)?;
  cfg.conf_dir = dir.to_path_buf();
  cfg.engine.shared.data_dir = Some(dir.to_path_buf());
  // node_cfg creates an explicit object drive directory when NodeRole::Obj is enabled.
  if cfg.node.enabled_role_li.contains(&NodeRole::Obj) {
    let path = dir.join("disk");
    fs::create_dir(&path).map_err(|err| test_err("create test object drive", err))?;
    cfg.node.nvme_li.push(NvmeDeviceCfg {
      path,
      ..NvmeDeviceCfg::default()
    });
  }
  cfg.node.peer_listen = Some(free_peer_block()?);
  Ok(cfg)
}

#[cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-consensus"))]
pub(super) fn send_uds_init(sock: &Path, h: &JoinHandle<SrvResult<()>>) -> SrvResult<String> {
  let mut stream = None;
  for _ in 0..400 {
    if h.is_finished() {
      break;
    }
    if let Ok(conn) = UnixStream::connect(sock) {
      stream = Some(conn);
      break;
    }
    std_sleep(Duration::from_millis(25));
  }
  let mut conn = stream
    .ok_or_else(|| SrvError::Server(format!("failed to connect admin UDS {}", sock.display())))?;
  conn.set_read_timeout(Some(Duration::from_secs(3)))?;
  let mut hdr = [0u8; UDS_FRAME_LEN_PREFIX_BYTE];
  conn.read_exact(&mut hdr)?;
  let protocol_error = |err: anydb_base::Error| SrvError::Server(err.to_string());
  let ch_len = decode_uds_frame_len(hdr).map_err(protocol_error)?;
  let mut ch_buf = vec![0u8; ch_len];
  conn.read_exact(&mut ch_buf)?;
  let _challenge: AdminUdsChallenge = decode_uds_payload(&ch_buf).map_err(protocol_error)?;
  let req = AdminUdsRequest::Init {
    admin_user: String::from("admin"),
    password: String::from("TestPassw0rd!"),
    engine_mask: u64::MAX,
  };
  let frame = encode_uds_frame(&req).map_err(protocol_error)?;
  conn.write_all(&frame)?;
  conn.flush()?;
  conn.read_exact(&mut hdr)?;
  let resp_len = decode_uds_frame_len(hdr).map_err(protocol_error)?;
  let mut resp_buf = vec![0u8; resp_len];
  conn.read_exact(&mut resp_buf)?;
  let resp: AdminUdsResponse = decode_uds_payload(&resp_buf).map_err(protocol_error)?;
  if !resp.ok {
    return Err(SrvError::Server(format!("UDS Init failed: {resp:?}")));
  }
  resp
    .api_token
    .ok_or_else(|| SrvError::Server(String::from("UDS Init returned no api_token")))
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
type RunningNode = (CloseHandle<mpmc::Null>, JoinHandle<SrvResult<()>>);

#[cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-consensus"))]
pub(super) fn startup_error((stop, h): RunningNode, fallback: SrvError) -> SrvError {
  // Prefer the node's error to a secondary socket or readiness failure.
  drop(stop);
  match h.join() {
    Ok(Err(err)) => err,
    Ok(Ok(())) => fallback,
    Err(payload) => resume_unwind(payload),
  }
}

#[cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-consensus"))]
pub(super) fn wait_healthz(admin: SocketAddr, node: RunningNode) -> SrvResult<RunningNode> {
  for _ in 0..250 {
    if node.1.is_finished() {
      break;
    }
    if let Ok(out) = http_req(
      admin,
      &format!("GET /healthz HTTP/1.1\r\nHost: {admin}\r\nConnection: close\r\n\r\n"),
    ) && out.starts_with("HTTP/1.1 200")
    {
      return Ok(node);
    }
    std_sleep(Duration::from_millis(40));
  }
  Err(startup_error(
    node,
    SrvError::Server(format!("admin /healthz on {admin} did not become ready")),
  ))
}

#[cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-consensus"))]
pub(super) type StorageNodeHandle = (
  SocketAddr,
  SocketAddr,
  SocketAddr,
  CloseHandle<mpmc::Null>,
  JoinHandle<SrvResult<()>>,
  String,
);

#[cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-consensus"))]
pub(super) fn start_storage_node(dir: &Path) -> TestResult<StorageNodeHandle> {
  let cfg = node_cfg(dir, vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus])?;
  try_start_node(cfg).map_err(|err| test_err("storage node startup", err))
}

#[cfg(all(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-consensus",
  feature = "worker_workerd"
))]
pub(super) fn start_node_no_uds(cfg: DaemonCfg) -> SrvResult<StorageNodeHandle> {
  let Some(peer_base) = cfg.node.peer_listen else {
    return Err(SrvError::Invalid(String::from("peer_listen missing")));
  };
  let obj_addr = SocketAddr::new(peer_base.ip(), peer_base.port() + 1);
  let admin = cfg.admin_listen;
  let (stop_tx, stop_rx) = mpmc::null_async();
  let h = ThreadBuilder::new()
    .stack_size(8 * 1024 * 1024)
    .spawn(move || run_generic_topology_until_unpinned(cfg, stop_rx))?;
  let (stop_tx, h) = wait_healthz(admin, (stop_tx, h))?;
  Ok((peer_base, obj_addr, admin, stop_tx, h, String::new()))
}

#[cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-consensus"))]
pub(super) fn try_start_node(mut cfg: DaemonCfg) -> SrvResult<StorageNodeHandle> {
  let Some(peer_base) = cfg.node.peer_listen else {
    return Err(SrvError::Invalid(String::from("peer_listen missing")));
  };
  let obj_addr = SocketAddr::new(peer_base.ip(), peer_base.port() + 1);
  let admin = cfg.admin_listen;
  // Keep the Unix socket path short without unlinking an existing test's files.
  let sock_dir = unique_dir("if122").map_err(|err| SrvError::Server(err.to_string()))?;
  let sock_path = sock_dir.join("admin.sock");
  cfg.admin_uds = Some(sock_path.clone());
  let (stop_tx, stop_rx) = mpmc::null_async();
  let h = ThreadBuilder::new()
    .stack_size(8 * 1024 * 1024)
    .spawn(move || run_generic_topology_until_unpinned(cfg, stop_rx))
    .inspect_err(|_| {
      let _ = fs::remove_dir(&sock_dir);
    })?;
  let init = send_uds_init(&sock_path, &h);
  let _ = fs::remove_file(&sock_path);
  let _ = fs::remove_dir(&sock_dir);
  let token = match init {
    Ok(token) => token,
    Err(err) => return Err(startup_error((stop_tx, h), err)),
  };
  let (stop_tx, h) = wait_healthz(admin, (stop_tx, h))?;
  Ok((peer_base, obj_addr, admin, stop_tx, h, token))
}

#[cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-consensus"))]
#[test]
fn if226_missing_object_drive_preserves_startup_error() -> TestResult {
  with_isolated_test_env(
    "common::if226_missing_object_drive_preserves_startup_error",
    || -> TestResult {
      let dir = unique_dir("missing_drive")?;
      let cfg = node_cfg(&dir, vec![NodeRole::Consensus])?;
      assert!(cfg.node.nvme_li.is_empty());
      assert!(cfg.admin_uds.is_none() && cfg.node_key.is_none());
      let mut entries = fs::read_dir(&dir).map_err(|err| test_err("test directory", err))?;
      assert!(entries.next().is_none());

      let cfg = node_cfg(&dir, vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus])?;
      let [disk] = cfg.node.nvme_li.as_slice() else {
        return Err(test_err(
          "object drive",
          "expected one explicit object drive",
        ));
      };
      let path = dir.join("disk");
      assert_eq!(disk.path, path);
      fs::remove_dir(&path).map_err(|err| test_err("simulate missing object drive", err))?;
      let err = match try_start_node(cfg) {
        Err(err) => err,
        Ok((_, _, _, stop, h, _)) => {
          drop(stop);
          join_thread(h, "join storage")??;
          return Err(test_err(
            "storage startup",
            "became ready with a missing object drive",
          ));
        }
      };
      let cause = format!(
        "configured storage target `{}` unavailable:",
        path.display()
      );
      assert!(err.to_string().contains(&cause), "{err}");
      assert!(!path.exists());
      assert!(!dir.join("obj-core-0").exists());
      fs::remove_dir_all(&dir).map_err(|err| test_err("clean test directory", err))?;
      Ok(())
    },
  )
}

use core::time::Duration;
#[cfg(target_os = "linux")]
use std::{
  env,
  os::fd::{FromRawFd, OwnedFd, RawFd},
  thread::JoinHandle as ThreadJoinHandle,
};
use std::{
  error, fs,
  io::{Error as IoError, ErrorKind, Read, Write},
  net::{Shutdown as StdShutdown, SocketAddr, TcpListener, TcpStream, UdpSocket},
  os::unix::net::UnixStream as StdUnixStream,
  path::{Path, PathBuf},
  process,
  thread::{Builder as ThreadBuilder, sleep as thread_sleep},
  time::Instant,
};

use anydb_admin_proto::{
  UDS_FRAME_LEN_PREFIX_BYTE, decode_uds_frame_len, decode_uds_payload, encode_uds_frame,
};
use anydb_spi_type::EngineId;
use anydb_srv::{
  config::{self, DaemonCfg, FileCfg},
  role::NodeRole,
  server::{
    admin_uds::{AdminUdsChallenge, AdminUdsRequest, AdminUdsResponse},
    run_generic_topology_until_unpinned,
  },
};
use clap_args::clap::Command;
#[cfg(target_os = "linux")]
use hio::{Runtime, spawn_blocking};
use hio_chan::mpmc;
#[cfg(target_os = "linux")]
use hio_exec::sleep;
#[cfg(target_os = "linux")]
use libc::{
  SIGKILL, WEXITSTATUS, WIFEXITED, WIFSIGNALED, WNOHANG, WTERMSIG, c_int, kill, pid_t, waitpid,
};

use crate::common::{TestResult, unique_dir};

type TestError = Box<dyn error::Error>;

fn free_tcp_addr() -> Result<SocketAddr, TestError> {
  let listener = TcpListener::bind("127.0.0.1:0")?;
  Ok(listener.local_addr()?)
}

fn base_kv_s3_cfg(
  dir: &Path,
  worker_cnt: usize,
  admin_uds: Option<PathBuf>,
) -> Result<DaemonCfg, TestError> {
  let matches = config::configure_cmd(Command::new("anydbd")).try_get_matches_from(["anydbd"])?;
  let mut cfg = config::build_cfg(&matches, FileCfg::default())?;
  cfg.conf_dir = dir.to_path_buf();
  cfg.admin_listen = free_tcp_addr()?;
  cfg.admin_uds = admin_uds;
  cfg.engine.shared.data_dir = Some(dir.to_path_buf());
  cfg.engine.shared.worker_core_cnt = worker_cnt;
  cfg.engine.shared.node_id = Some(1);
  cfg.shutdown_grace_ms = 2_000;
  let shard_cnt = worker_cnt.clamp(1, 64) as u32;
  cfg.node.shard_count = Some(shard_cnt);
  cfg.node.init_shard_li = Some((0..u64::from(shard_cnt)).collect());
  cfg.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv, NodeRole::S3, NodeRole::Compact];
  let mut kv_port = None;
  for _ in 0..32 {
    if let Ok(u0) = UdpSocket::bind("127.0.0.1:0") {
      let base = u0.local_addr()?.port();
      if base < 65000
        && let Ok(u1) = UdpSocket::bind(SocketAddr::from(([127, 0, 0, 1], base + 1)))
        && let Ok(u2) = UdpSocket::bind(SocketAddr::from(([127, 0, 0, 1], base + 2)))
      {
        drop((u0, u1, u2));
        kv_port = Some(base);
        break;
      }
    }
  }
  let Some(kv_port) = kv_port else {
    return Err("no 3 consecutive v4 UDP ports available".into());
  };
  cfg.node.peer_listen = Some(SocketAddr::from(([127, 0, 0, 1], kv_port)));
  cfg.node.s3_listen = Some(free_tcp_addr()?);
  cfg.node.s3_enabled = true;
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  Ok(cfg)
}

fn http_roundtrip(addr: SocketAddr, raw_req: &str) -> Result<String, IoError> {
  let mut stream = TcpStream::connect(addr)?;
  stream.set_read_timeout(Some(Duration::from_secs(3)))?;
  stream.write_all(raw_req.as_bytes())?;
  let _ = stream.shutdown(StdShutdown::Write);
  let mut out = String::new();
  let _ = stream.read_to_string(&mut out);
  Ok(out)
}

fn send_uds_init(sock: &Path, mut is_alive: impl FnMut() -> bool) -> Result<(), TestError> {
  let mut stream = None;
  for _ in 0..400 {
    if !is_alive() {
      return Err(
        format!(
          "node exited before admin UDS {} accepted connections",
          sock.display()
        )
        .into(),
      );
    }
    if let Ok(conn) = StdUnixStream::connect(sock) {
      stream = Some(conn);
      break;
    }
    thread_sleep(Duration::from_millis(25));
  }
  let Some(mut conn) = stream else {
    return Err(format!("failed to connect admin UDS {}", sock.display()).into());
  };
  conn.set_read_timeout(Some(Duration::from_secs(3)))?;
  let mut hdr = [0u8; UDS_FRAME_LEN_PREFIX_BYTE];
  conn.read_exact(&mut hdr)?;
  let ch_len = decode_uds_frame_len(hdr)?;
  let mut ch_buf = vec![0u8; ch_len];
  conn.read_exact(&mut ch_buf)?;
  let _challenge: AdminUdsChallenge = decode_uds_payload(&ch_buf)?;
  let req = AdminUdsRequest::Init {
    admin_user: String::from("admin"),
    password: String::from("If125InitPass!"),
    engine_mask: u64::MAX,
  };
  let frame = encode_uds_frame(&req)?;
  conn.write_all(&frame)?;
  conn.flush()?;
  conn.read_exact(&mut hdr)?;
  let resp_len = decode_uds_frame_len(hdr)?;
  let mut resp_buf = vec![0u8; resp_len];
  conn.read_exact(&mut resp_buf)?;
  let resp: AdminUdsResponse = decode_uds_payload(&resp_buf)?;
  if !resp.ok {
    return Err(format!("admin uds init failed: {:?}", resp.message).into());
  }
  Ok(())
}

#[test]
fn startup_gate_blocks_uninitialized_traffic_without_uds_and_converges_dual_core_after_init()
-> TestResult {
  // Phase 0: Dual-core role-s3 stays gated behind boot_gate before Init and exits cleanly on stop.
  let dir_s3 = unique_dir("gate_s3_uninit");
  let cfg_s3 = base_kv_s3_cfg(&dir_s3, 2, None)?;
  let admin_s3 = cfg_s3.admin_listen;
  let kv_s3 = cfg_s3.node.peer_listen.ok_or("kv peer addr missing")?;
  let s3_listen_ref = cfg_s3.node.s3_listen.ok_or("s3 addr missing")?;
  let (s3_stop_tx, s3_stop_rx) = mpmc::null_async();
  let h0 = ThreadBuilder::new()
    .name(String::from("if125_s3_no_uds"))
    .stack_size(8 * 1024 * 1024)
    .spawn(move || run_generic_topology_until_unpinned(cfg_s3, s3_stop_rx))?;

  let mut s3_saw_503 = false;
  for _ in 0..400 {
    if h0.is_finished() {
      h0.join()
        .map_err(|_| "role-s3 uninit thread join failed")??;
      return Err("role-s3 uninit topology exited before stop".into());
    }
    if UdpSocket::bind(kv_s3).is_err()
      && let Ok(resp) = http_roundtrip(
        admin_s3,
        &format!("GET /healthz HTTP/1.1\r\nHost: {admin_s3}\r\nConnection: close\r\n\r\n"),
      )
    {
      assert!(
        resp.starts_with("HTTP/1.1 503"),
        "uninitialized role-s3 node without admin_uds must return 503, got: {resp}"
      );
      s3_saw_503 = true;
      break;
    }
    thread_sleep(Duration::from_millis(25));
  }
  assert!(
    s3_saw_503,
    "role-s3 admin endpoint never answered /healthz 503 after peer bind"
  );
  for _ in 0..8 {
    let err = match TcpStream::connect(s3_listen_ref) {
      Ok(_) => return Err("S3 gateway listener must stay closed prior to boot_gate Init".into()),
      Err(err) => err,
    };
    assert_eq!(err.kind(), ErrorKind::ConnectionRefused);
    thread_sleep(Duration::from_millis(25));
  }
  let s3_stop_start = Instant::now();
  drop(s3_stop_tx);
  h0.join()
    .map_err(|_| "role-s3 uninit thread join failed")??;
  assert!(
    s3_stop_start.elapsed() < Duration::from_secs(5),
    "dual-core role-s3 uninit shutdown took too long: {:?}",
    s3_stop_start.elapsed()
  );
  let _ = fs::remove_dir_all(&dir_s3);

  // Phase 1: Dual-core uninitialized node with admin_uds=None stays 503.
  let dir_uninit = unique_dir("gate_no_uds");
  let mut cfg_uninit = base_kv_s3_cfg(&dir_uninit, 2, None)?;
  cfg_uninit.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Compact];
  cfg_uninit.node.s3_enabled = false;
  cfg_uninit.node.s3_listen = None;
  let admin_uninit = cfg_uninit.admin_listen;
  let kv_uninit = cfg_uninit.node.peer_listen.ok_or("kv peer addr missing")?;
  let (stop_tx1, stop_rx1) = mpmc::null_async();
  let h1 = ThreadBuilder::new()
    .name(String::from("if125_uninit_no_uds"))
    .stack_size(8 * 1024 * 1024)
    .spawn(move || run_generic_topology_until_unpinned(cfg_uninit, stop_rx1))?;

  let mut saw_503 = false;
  for _ in 0..400 {
    if h1.is_finished() {
      h1.join().map_err(|_| "uninit thread join failed")??;
      return Err("uninit topology exited before stop".into());
    }
    if UdpSocket::bind(kv_uninit).is_err()
      && let Ok(resp) = http_roundtrip(
        admin_uninit,
        &format!("GET /healthz HTTP/1.1\r\nHost: {admin_uninit}\r\nConnection: close\r\n\r\n"),
      )
    {
      assert!(
        resp.starts_with("HTTP/1.1 503"),
        "uninitialized node without admin_uds must return 503, got: {resp}"
      );
      saw_503 = true;
      break;
    }
    thread_sleep(Duration::from_millis(25));
  }
  assert!(saw_503, "admin endpoint never answered /healthz 503");
  drop(stop_tx1);
  h1.join().map_err(|_| "uninit thread join failed")??;
  let _ = fs::remove_dir_all(&dir_uninit);

  // Phase 2: Dual-core with admin_uds rejects traffic before Init, converges after Init, and drains cleanly.
  let dir = unique_dir("gate_dual_init");
  let sock = PathBuf::from(format!("/tmp/anydb_if125_gate_{}.sock", process::id()));
  let _ = fs::remove_file(&sock);
  let cfg = base_kv_s3_cfg(&dir, 2, Some(sock.clone()))?;
  let admin_addr = cfg.admin_listen;
  let s3_addr2 = cfg.node.s3_listen.ok_or("s3 addr phase 2 missing")?;

  let (stop_tx2, stop_rx2) = mpmc::null_async();
  let h2 = ThreadBuilder::new()
    .name(String::from("if125_dual_init"))
    .stack_size(8 * 1024 * 1024)
    .spawn(move || run_generic_topology_until_unpinned(cfg, stop_rx2))?;

  let mut saw_pre_init_503 = false;
  for _ in 0..400 {
    if h2.is_finished() {
      h2.join().map_err(|_| "dual init thread join failed")??;
      return Err("dual init topology exited before pre-init 503".into());
    }
    if let Ok(resp) = http_roundtrip(
      admin_addr,
      &format!("GET /healthz HTTP/1.1\r\nHost: {admin_addr}\r\nConnection: close\r\n\r\n"),
    ) && resp.starts_with("HTTP/1.1 503")
    {
      saw_pre_init_503 = true;
      break;
    }
    thread_sleep(Duration::from_millis(25));
  }
  assert!(saw_pre_init_503, "admin must report 503 prior to Init");
  let err = match TcpStream::connect(s3_addr2) {
    Ok(_) => return Err("S3 gateway listener must stay closed prior to Init".into()),
    Err(err) => err,
  };
  assert_eq!(err.kind(), ErrorKind::ConnectionRefused);

  send_uds_init(&sock, || !h2.is_finished())?;

  let mut converged = false;
  for _ in 0..400 {
    if h2.is_finished() {
      h2.join().map_err(|_| "dual init thread join failed")??;
      return Err("dual init topology exited before convergence".into());
    }
    if let Ok(resp) = http_roundtrip(
      admin_addr,
      &format!("GET /healthz HTTP/1.1\r\nHost: {admin_addr}\r\nConnection: close\r\n\r\n"),
    ) && resp.starts_with("HTTP/1.1 200")
      && TcpStream::connect(s3_addr2).is_ok()
    {
      converged = true;
      break;
    }
    thread_sleep(Duration::from_millis(25));
  }
  assert!(
    converged,
    "admin /healthz and S3 listener must converge after dual-core Init"
  );

  let stop_start = Instant::now();
  drop(stop_tx2);
  h2.join().map_err(|_| "dual init thread join failed")??;
  assert!(
    stop_start.elapsed() < Duration::from_secs(5),
    "dual-core KvRpcServer/ObjRpcServer/S3 drain took too long: {:?}",
    stop_start.elapsed()
  );
  let _ = fs::remove_file(&sock);

  // Phase 3: Restart dual-core with admin_uds=None on persisted store converges directly to 200.
  let cfg_restart = base_kv_s3_cfg(&dir, 2, None)?;
  let restart_admin = cfg_restart.admin_listen;
  let restart_s3 = cfg_restart
    .node
    .s3_listen
    .ok_or("s3 addr phase 3 missing")?;
  let (stop_tx3, stop_rx3) = mpmc::null_async();
  let h3 = ThreadBuilder::new()
    .name(String::from("if125_dual_restart"))
    .stack_size(8 * 1024 * 1024)
    .spawn(move || run_generic_topology_until_unpinned(cfg_restart, stop_rx3))?;

  let mut restart_ok = false;
  for _ in 0..400 {
    if h3.is_finished() {
      h3.join().map_err(|_| "restart thread join failed")??;
      return Err("restart topology exited before convergence".into());
    }
    if let Ok(resp) = http_roundtrip(
      restart_admin,
      &format!("GET /healthz HTTP/1.1\r\nHost: {restart_admin}\r\nConnection: close\r\n\r\n"),
    ) && resp.starts_with("HTTP/1.1 200")
      && TcpStream::connect(restart_s3).is_ok()
    {
      restart_ok = true;
      break;
    }
    thread_sleep(Duration::from_millis(25));
  }
  assert!(
    restart_ok,
    "persisted dual-core restart must converge directly to 200 and open S3"
  );

  drop(stop_tx3);
  h3.join().map_err(|_| "restart thread join failed")??;
  let _ = fs::remove_dir_all(&dir);
  Ok(())
}

#[test]
fn startup_gate_s3_port_conflict_fails_closed_and_releases_listeners() -> TestResult {
  // An occupied S3 port must fail the whole dual-core topology instead of
  // broadcasting readiness, must never park a sibling core, and must release
  // every listener it already created before the failure.
  let dir = unique_dir("gate_s3_conflict");
  let sock = PathBuf::from(format!("/tmp/anydb_if125_conflict_{}.sock", process::id()));
  let _ = fs::remove_file(&sock);
  let cfg = base_kv_s3_cfg(&dir, 2, Some(sock.clone()))?;
  let admin_addr = cfg.admin_listen;
  let kv_addr = cfg.node.peer_listen.ok_or("kv peer addr missing")?;
  let s3_addr = cfg.node.s3_listen.ok_or("s3 addr missing")?;
  let squatter = TcpListener::bind(s3_addr)?;

  let (stop_tx, stop_rx) = mpmc::null_async();
  let h = ThreadBuilder::new()
    .name(String::from("if125_s3_conflict"))
    .stack_size(8 * 1024 * 1024)
    .spawn(move || run_generic_topology_until_unpinned(cfg, stop_rx))?;

  let mut pre_init_503 = false;
  for _ in 0..400 {
    if h.is_finished() {
      h.join().map_err(|_| "s3 conflict thread join failed")??;
      return Err("s3 conflict topology exited before pre-init 503".into());
    }
    if let Ok(resp) = http_roundtrip(
      admin_addr,
      &format!("GET /healthz HTTP/1.1\r\nHost: {admin_addr}\r\nConnection: close\r\n\r\n"),
    ) && resp.starts_with("HTTP/1.1 503")
    {
      pre_init_503 = true;
      break;
    }
    thread_sleep(Duration::from_millis(25));
  }
  assert!(pre_init_503, "admin must report 503 prior to Init");
  assert!(
    TcpStream::connect(s3_addr).is_ok(),
    "the test listener owns the S3 port until startup fails"
  );
  send_uds_init(&sock, || !h.is_finished())?;

  let conflict_start = Instant::now();
  let mut exited = false;
  for _ in 0..400 {
    if h.is_finished() {
      exited = true;
      break;
    }
    thread_sleep(Duration::from_millis(25));
  }
  assert!(
    exited,
    "dual-core node with an occupied S3 port must exit instead of parking its sibling core"
  );
  let outcome = h.join().map_err(|_| "s3 conflict thread join failed")?;
  assert!(
    outcome.is_err(),
    "an occupied S3 port must fail the topology instead of reporting a clean exit"
  );
  assert!(
    conflict_start.elapsed() < Duration::from_secs(10),
    "dual-core bind failure teardown took too long: {:?}",
    conflict_start.elapsed()
  );
  drop(stop_tx);
  drop(squatter);
  assert!(
    TcpListener::bind(s3_addr).is_ok(),
    "S3 address stayed occupied after failed startup"
  );
  assert!(
    TcpListener::bind(admin_addr).is_ok(),
    "admin listener descriptor leaked after failed startup"
  );
  assert!(
    UdpSocket::bind(kv_addr).is_ok(),
    "kv peer socket stayed bound after failed startup"
  );
  let _ = fs::remove_file(&sock);
  let _ = fs::remove_dir_all(&dir);
  Ok(())
}

#[cfg(target_os = "linux")]
fn drain_pipe_tail(name: &str, fd: Option<RawFd>) -> Option<ThreadJoinHandle<String>> {
  let raw_fd = fd?;
  // SAFETY: `raw_fd` was returned by `proc_spawn` with `StdioMode::Pipe` and has no other owner.
  let mut file = fs::File::from(unsafe { OwnedFd::from_raw_fd(raw_fd) });
  ThreadBuilder::new()
    .name(String::from(name))
    .spawn(move || {
      let (mut tail, mut buf) = (Vec::new(), [0_u8; 4096]);
      loop {
        match file.read(&mut buf) {
          Ok(0) => break,
          Ok(n) => {
            tail.extend_from_slice(&buf[..n]);
            if tail.len() > 4096 {
              tail.drain(..tail.len() - 4096);
            }
          }
          Err(err) if err.kind() == ErrorKind::Interrupted => continue,
          Err(_) => break,
        }
      }
      String::from_utf8_lossy(&tail).into_owned()
    })
    .ok()
}

#[cfg(target_os = "linux")]
fn take_pipe_tail(handle: Option<ThreadJoinHandle<String>>) -> String {
  handle.and_then(|h| h.join().ok()).unwrap_or_default()
}

#[cfg(target_os = "linux")]
fn try_wait_child(pid: u32, block: bool) -> Option<String> {
  let raw_pid = pid_t::try_from(pid).ok()?;
  let mut status: c_int = 0;
  let flags = if block { 0 } else { WNOHANG };
  loop {
    // SAFETY: `raw_pid` is a live child pid of this process and `status` is writable.
    let rc = unsafe { waitpid(raw_pid, &raw mut status, flags) };
    if rc == 0 {
      return None;
    }
    if rc == raw_pid {
      return Some(if WIFSIGNALED(status) {
        format!("signaled({})", WTERMSIG(status))
      } else if WIFEXITED(status) {
        format!("exited({})", WEXITSTATUS(status))
      } else {
        format!("status({status})")
      });
    }
    let err = IoError::last_os_error();
    if err.kind() != ErrorKind::Interrupted {
      return Some(format!("waitpid_err({err})"));
    }
  }
}

#[cfg(target_os = "linux")]
struct ChildReapGuard(Option<u32>);

#[cfg(target_os = "linux")]
impl Drop for ChildReapGuard {
  fn drop(&mut self) {
    if let Some(pid) = self.0.take()
      && let Ok(raw_pid) = pid_t::try_from(pid)
    {
      // SAFETY: `raw_pid` is an unreaped child pid owned by this guard.
      unsafe { kill(raw_pid, SIGKILL) };
      let _ = try_wait_child(pid, true);
    }
  }
}

#[cfg(target_os = "linux")]
fn spawn_notify_child_if_requested() -> Result<Option<TestResult>, TestError> {
  let (Some(dir_raw), Some(sock_raw), Some(done_raw)) = (
    env::var_os("ANYDB_IF125_NOTIFY_DIR"),
    env::var_os("ANYDB_IF125_NOTIFY_ADMIN_SOCK"),
    env::var_os("ANYDB_IF125_NOTIFY_DONE"),
  ) else {
    return Ok(None);
  };
  let (Ok(admin_raw), Ok(s3_raw), Ok(peer_raw)) = (
    env::var("ANYDB_IF125_NOTIFY_ADMIN_ADDR"),
    env::var("ANYDB_IF125_NOTIFY_S3_ADDR"),
    env::var("ANYDB_IF125_NOTIFY_PEER_ADDR"),
  ) else {
    return Ok(None);
  };
  log_init::init();
  let dir = PathBuf::from(dir_raw);
  let sock = PathBuf::from(sock_raw);
  let done = PathBuf::from(done_raw);
  let mut cfg = base_kv_s3_cfg(&dir, 2, Some(sock))?;
  cfg.admin_listen = admin_raw.parse()?;
  cfg.node.s3_listen = Some(s3_raw.parse()?);
  cfg.node.peer_listen = Some(peer_raw.parse()?);
  let (_stop_tx, stop_rx) = mpmc::null_async();
  let res = match ThreadBuilder::new()
    .name(String::from("if125_notify_child"))
    .stack_size(8 * 1024 * 1024)
    .spawn(move || run_generic_topology_until_unpinned(cfg, stop_rx))?
    .join()
  {
    Ok(inner) => inner.map_err(|e| -> TestError { e.into() }),
    Err(_) => Err("notify child topology thread panicked".into()),
  };
  let status = res
    .as_ref()
    .map_or_else(|err| err.to_string(), |()| String::from("ok"));
  let _ = fs::write(done, status);
  Ok(Some(res))
}

#[cfg(target_os = "linux")]
#[test]
fn uninit_node_with_admin_uds_emits_ready_once_before_init_and_opens_business_after_init()
-> TestResult {
  if let Some(child_res) = spawn_notify_child_if_requested()? {
    return child_res;
  }

  use std::os::unix::net::UnixDatagram;

  use hio::proc::{ProcSignal, ProcSpawnDriver, SpawnOpt, StdioMode};
  use hio_trait::PathView;

  let dir = unique_dir("ready_before_init");
  let sock = PathBuf::from(format!("/tmp/anydb_if125_ready_{}.sock", process::id()));
  let notify_sock = PathBuf::from(format!("/tmp/anydb_if125_sd_{}.sock", process::id()));
  let done_file = dir.join("child_done");
  let _ = fs::remove_file(&sock);
  let _ = fs::remove_file(&notify_sock);
  let notify_rx = UnixDatagram::bind(&notify_sock)?;
  notify_rx.set_nonblocking(true)?;

  let probe_cfg = base_kv_s3_cfg(&dir, 2, Some(sock.clone()))?;
  let admin_addr = probe_cfg.admin_listen;
  let s3_addr = probe_cfg.node.s3_listen.ok_or("s3 addr missing")?;
  let peer_addr = probe_cfg.node.peer_listen.ok_or("peer addr missing")?;
  let admin_addr_str = admin_addr.to_string();
  let s3_addr_str = s3_addr.to_string();
  let peer_addr_str = peer_addr.to_string();
  drop(probe_cfg);

  let exe = env::current_exe()?;
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let arg_li = [
      PathView::new(b"--exact"),
      PathView::new(
        b"startup_gate::uninit_node_with_admin_uds_emits_ready_once_before_init_and_opens_business_after_init",
      ),
    ];
    let env_li = [
      (PathView::new(b"NOTIFY_SOCKET"), PathView::from(notify_sock.as_path())),
      (PathView::new(b"ANYDB_IF125_NOTIFY_DIR"), PathView::from(dir.as_path())),
      (PathView::new(b"ANYDB_IF125_NOTIFY_ADMIN_SOCK"), PathView::from(sock.as_path())),
      (PathView::new(b"ANYDB_IF125_NOTIFY_DONE"), PathView::from(done_file.as_path())),
      (PathView::new(b"ANYDB_IF125_NOTIFY_ADMIN_ADDR"), PathView::new(admin_addr_str.as_bytes())),
      (PathView::new(b"ANYDB_IF125_NOTIFY_S3_ADDR"), PathView::new(s3_addr_str.as_bytes())),
      (PathView::new(b"ANYDB_IF125_NOTIFY_PEER_ADDR"), PathView::new(peer_addr_str.as_bytes())),
    ];
    let opt = SpawnOpt::new()
      .with_arg_li(&arg_li)
      .with_env_li(&env_li)
      .with_stdin(StdioMode::Null)
      .with_stdout(StdioMode::Pipe)
      .with_stderr(StdioMode::Pipe);
    let driver = hio::current_driver();
    let child = driver.proc_spawn(PathView::from(exe.as_path()), &opt, &[])?;
    let mut child_guard = ChildReapGuard(Some(child.pid));
    let stdout_task = drain_pipe_tail("if125_child_stdout", child.stdout);
    let stderr_task = drain_pipe_tail("if125_child_stderr", child.stderr);

    let mut ready_cnt = 0_u32;
    let mut status_li = Vec::new();
    let mut buf = [0_u8; 4096];
    let mut drain_notify = |ready_cnt: &mut u32, status_li: &mut Vec<String>| {
      while let Ok(n) = notify_rx.recv(&mut buf) {
        let msg = String::from_utf8_lossy(&buf[..n]);
        for line in msg.lines() {
          if line == "READY=1" {
            *ready_cnt += 1;
          } else if let Some(st) = line.strip_prefix("STATUS=") {
            status_li.push(st.to_owned());
          }
        }
      }
    };

    let mut pre_init_ready = false;
    for _ in 0..400 {
      if let Ok(raw) = fs::read_to_string(&done_file) {
        return Err(format!("notify child exited before pre-init ready: {raw}").into());
      }
      drain_notify(&mut ready_cnt, &mut status_li);
      if ready_cnt == 1
        && sock.exists()
        && let Ok(resp) = http_roundtrip(
          admin_addr,
          &format!("GET /healthz HTTP/1.1\r\nHost: {admin_addr}\r\nConnection: close\r\n\r\n"),
        )
      {
        assert!(
          resp.starts_with("HTTP/1.1 503"),
          "/healthz must answer 503 before init, got: {resp}"
        );
        pre_init_ready = true;
        break;
      }
      sleep(Duration::from_millis(25)).await;
    }
    assert!(
      pre_init_ready,
      "real NOTIFY_SOCKET READY=1 (ready_cnt == 1), admin.sock, and /healthz 503 are required before init; ready_cnt={ready_cnt}, status_li={status_li:?}"
    );
    assert_eq!(status_li, ["awaiting-init"]);
    let err = match TcpStream::connect(s3_addr) {
      Ok(_) => return Err("S3 listener must stay closed prior to admin UDS init".into()),
      Err(err) => err,
    };
    assert_eq!(err.kind(), ErrorKind::ConnectionRefused);

    send_uds_init(&sock, || !done_file.exists())?;

    let mut post_init_ok = false;
    let mut last_healthz: Option<String> = None;
    let mut last_s3_err: Option<String> = None;
    let post_init_deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < post_init_deadline {
      if let Ok(raw) = fs::read_to_string(&done_file) {
        return Err(format!("notify child exited before post-init convergence: {raw}").into());
      }
      drain_notify(&mut ready_cnt, &mut status_li);
      let (healthz_res, s3_res) = spawn_blocking(move || {
        let req = format!("GET /healthz HTTP/1.1\r\nHost: {admin_addr}\r\nConnection: close\r\n\r\n");
        let healthz = http_roundtrip(admin_addr, &req).map_err(|err| err.to_string());
        let s3 = TcpStream::connect_timeout(&s3_addr, Duration::from_secs(3))
          .map(|_| ())
          .map_err(|err| err.to_string());
        (healthz, s3)
      })
      .await?;
      drain_notify(&mut ready_cnt, &mut status_li);
      let healthz_ok = match healthz_res {
        Ok(resp) => {
          let ok = resp.starts_with("HTTP/1.1 200");
          last_healthz = Some(resp);
          ok
        }
        Err(err) => {
          last_healthz = Some(format!("err: {err}"));
          false
        }
      };
      let s3_ok = match s3_res {
        Ok(()) => {
          last_s3_err = None;
          true
        }
        Err(err) => {
          last_s3_err = Some(err);
          false
        }
      };
      if healthz_ok && s3_ok && status_li.iter().any(|s| s == "ready") {
        post_init_ok = true;
        break;
      }
      sleep(Duration::from_millis(25)).await;
    }
    assert!(
      post_init_ok,
      "/healthz 200, S3 business port, and STATUS=ready must converge after admin UDS init; status_li={status_li:?}, last_healthz={last_healthz:?}, last_s3_err={last_s3_err:?}"
    );
    sleep(Duration::from_millis(50)).await;
    drain_notify(&mut ready_cnt, &mut status_li);
    assert_eq!(
      ready_cnt, 1,
      "READY=1 must be emitted exactly once across pre-init and post-init convergence"
    );
    assert_eq!(status_li, ["awaiting-init", "ready"]);

    driver.proc_kill(child.pid, ProcSignal::Terminate)?;
    let mut exit_status = None;
    let mut exited_without_done = false;
    let mut wait_detail = None;
    let exit_deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < exit_deadline {
      if let Ok(raw) = fs::read_to_string(&done_file) {
        exit_status = Some(raw);
        break;
      }
      if let Some(detail) = try_wait_child(child.pid, false) {
        child_guard.0 = None;
        wait_detail = Some(detail);
        if let Ok(raw) = fs::read_to_string(&done_file) {
          exit_status = Some(raw);
        } else {
          exited_without_done = true;
        }
        break;
      }
      sleep(Duration::from_millis(25)).await;
    }
    if exit_status.is_none() && !exited_without_done {
      let _ = driver.proc_kill(child.pid, ProcSignal::Kill);
    }
    if wait_detail.is_none() {
      child_guard.0 = None;
      wait_detail = try_wait_child(child.pid, true);
    }
    let (child_stdout, child_stderr) = (take_pipe_tail(stdout_task), take_pipe_tail(stderr_task));
    assert_eq!(
      exit_status.as_deref(),
      Some("ok"),
      "notify child must exit cleanly on SIGTERM (exited_without_done={exited_without_done}, wait={wait_detail:?}, stdout={child_stdout:?}, stderr={child_stderr:?})"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  let _ = fs::remove_file(&sock);
  let _ = fs::remove_file(&notify_sock);
  let _ = fs::remove_dir_all(&dir);
  Ok(())
}

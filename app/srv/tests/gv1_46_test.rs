//! Regression coverage for GV1_46: `s3_accept` transient accept retries,
//! managed `kv_gate` admin UDS handles, and deterministic shutdown socket cleanup.

#![cfg(all(feature = "role-kv", feature = "role-obj", feature = "role-consensus"))]

use core::time::Duration;
use std::{
  env,
  error::Error as StdError,
  fs,
  io::{Error as IoError, Read, Write},
  net::{Shutdown as StdShutdown, SocketAddr, TcpListener, TcpStream, UdpSocket},
  os::unix::net::UnixStream as StdUnixStream,
  path::{Path, PathBuf},
  process,
  sync::atomic::{AtomicU64, Ordering},
  thread::{Builder as ThreadBuilder, JoinHandle, sleep as thread_sleep},
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_admin_proto::{
  ADMIN_CHALLENGE_NONCE_LEN, UDS_FRAME_LEN_PREFIX_BYTE, decode_uds_frame_len, decode_uds_payload,
  encode_uds_frame,
};
use anydb_spi_type::EngineId;
use anydb_srv::{
  config::{self, DaemonCfg, FileCfg},
  error::Result as SrvResult,
  role::NodeRole,
  server::{
    admin_uds::{AdminUdsChallenge, AdminUdsRequest, AdminUdsResponse},
    run_generic_topology_until_unpinned,
  },
};
use clap_args::clap::Command;
use hio_chan::mpmc;

type TestResult = Result<(), Box<dyn StdError>>;

static DIR_SEQ: AtomicU64 = AtomicU64::new(0);

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

fn unique_dir(tag: &str) -> PathBuf {
  let seq = DIR_SEQ.fetch_add(1, Ordering::Relaxed);
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!(
    "anydb-gv1-46-{tag}-{}-{seq}-{nanos}",
    process::id()
  ));
  let _ = fs::create_dir_all(&dir);
  dir
}

fn free_tcp_addr() -> Result<SocketAddr, Box<dyn StdError>> {
  let listener = TcpListener::bind("127.0.0.1:0")?;
  Ok(listener.local_addr()?)
}

fn free_udp_peer() -> Result<SocketAddr, Box<dyn StdError>> {
  for _ in 0..64 {
    if let Ok(u0) = UdpSocket::bind("127.0.0.1:0") {
      let base = u0.local_addr()?.port();
      if base < 65_000
        && UdpSocket::bind(SocketAddr::from(([127, 0, 0, 1], base + 1))).is_ok()
        && UdpSocket::bind(SocketAddr::from(([127, 0, 0, 1], base + 2))).is_ok()
      {
        return Ok(SocketAddr::from(([127, 0, 0, 1], base)));
      }
    }
  }
  Err("failed to reserve 3 consecutive UDP ports".into())
}

fn generic_cfg(
  dir: &Path,
  workers: usize,
  roles: Vec<NodeRole>,
  s3_listen: Option<SocketAddr>,
  admin_uds: PathBuf,
) -> Result<DaemonCfg, Box<dyn StdError>> {
  let matches = config::configure_cmd(Command::new("anydbd")).try_get_matches_from(["anydbd"])?;
  let mut cfg = config::build_cfg(&matches, FileCfg::default())?;
  cfg.conf_dir = dir.to_path_buf();
  cfg.admin_listen = free_tcp_addr()?;
  cfg.admin_uds = Some(admin_uds);
  cfg.node_key = None;
  cfg.engine.shared.data_dir = Some(dir.to_path_buf());
  cfg.engine.shared.worker_core_cnt = workers;
  cfg.engine.shared.node_id = Some(1);
  cfg.node.cluster_id = Some(1);
  cfg.node.shard_count = Some(1);
  cfg.node.init_shard_li = Some(vec![0]);
  cfg.node.enabled_role_li = roles;
  cfg.node.peer_listen = Some(free_udp_peer()?);
  cfg.node.s3_listen = s3_listen;
  cfg.node.s3_enabled = s3_listen.is_some();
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

fn wait_healthz_status(
  addr: SocketAddr,
  expected_prefix: &str,
  handle: &JoinHandle<SrvResult<()>>,
) -> TestResult {
  let req = format!("GET /healthz HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
  for _ in 0..400 {
    assert!(
      !handle.is_finished(),
      "node exited before {expected_prefix}"
    );
    if let Ok(resp) = http_roundtrip(addr, &req)
      && resp.starts_with(expected_prefix)
    {
      return Ok(());
    }
    thread_sleep(Duration::from_millis(25));
  }
  Err(format!("timed out waiting for {expected_prefix} on {addr}").into())
}

fn uds_roundtrip_wait(
  sock: &Path,
  req: &AdminUdsRequest,
  handle: &JoinHandle<SrvResult<()>>,
) -> Result<(AdminUdsChallenge, AdminUdsResponse), Box<dyn StdError>> {
  let mut conn = None;
  for _ in 0..400 {
    assert!(!handle.is_finished(), "node exited before admin uds ready");
    if let Ok(stream) = StdUnixStream::connect(sock) {
      conn = Some(stream);
      break;
    }
    thread_sleep(Duration::from_millis(25));
  }
  let mut stream = conn.ok_or_else(|| format!("timed out connecting to {}", sock.display()))?;
  stream.set_read_timeout(Some(Duration::from_secs(3)))?;
  let mut hdr = [0u8; UDS_FRAME_LEN_PREFIX_BYTE];
  stream.read_exact(&mut hdr)?;
  let ch_len = decode_uds_frame_len(hdr)?;
  let mut ch_buf = vec![0u8; ch_len];
  stream.read_exact(&mut ch_buf)?;
  let challenge: AdminUdsChallenge = decode_uds_payload(&ch_buf)?;

  let frame = encode_uds_frame(req)?;
  stream.write_all(&frame)?;
  stream.flush()?;

  stream.read_exact(&mut hdr)?;
  let resp_len = decode_uds_frame_len(hdr)?;
  let mut resp_buf = vec![0u8; resp_len];
  stream.read_exact(&mut resp_buf)?;
  let resp: AdminUdsResponse = decode_uds_payload(&resp_buf)?;
  Ok((challenge, resp))
}

#[cfg(any(
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-cron",
  feature = "dns",
  feature = "mail_send"
))]
fn wait_uds_challenge_only(sock: &Path, handle: &JoinHandle<SrvResult<()>>) -> TestResult {
  let mut conn = None;
  for _ in 0..400 {
    assert!(!handle.is_finished(), "node exited before admin uds ready");
    if let Ok(stream) = StdUnixStream::connect(sock) {
      conn = Some(stream);
      break;
    }
    thread_sleep(Duration::from_millis(25));
  }
  let mut stream = conn.ok_or_else(|| format!("timed out connecting to {}", sock.display()))?;
  stream.set_read_timeout(Some(Duration::from_secs(3)))?;
  let mut hdr = [0u8; UDS_FRAME_LEN_PREFIX_BYTE];
  stream.read_exact(&mut hdr)?;
  let ch_len = decode_uds_frame_len(hdr)?;
  let mut ch_buf = vec![0u8; ch_len];
  stream.read_exact(&mut ch_buf)?;
  let challenge: AdminUdsChallenge = decode_uds_payload(&ch_buf)?;
  assert_ne!(challenge.nonce, [0u8; ADMIN_CHALLENGE_NONCE_LEN]);
  Ok(())
}

#[test]
fn gv1_46_kv_gate_initialized_admin_uds_joins_and_unlinks_socket_on_stop() -> TestResult {
  let dir = CleanDir(unique_dir("kv-uds-init"));
  let sock = dir.0.join("admin.sock");
  let cfg = generic_cfg(
    &dir.0,
    1,
    vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus],
    None,
    sock.clone(),
  )?;
  let admin_addr = cfg.admin_listen;
  let (stop_tx, stop_rx) = mpmc::null_async();
  let handle = ThreadBuilder::new()
    .name(String::from("gv1_46_kv_uds"))
    .stack_size(8 * 1024 * 1024)
    .spawn(move || run_generic_topology_until_unpinned(cfg, stop_rx))?;

  #[cfg(any(
    feature = "role-sql",
    feature = "role-s3",
    feature = "role-worker",
    feature = "role-cron",
    feature = "dns",
    feature = "mail_send"
  ))]
  let req = AdminUdsRequest::Init {
    admin_user: String::from("admin"),
    password: String::from("Gv146Passw0rd!"),
    engine_mask: u64::MAX,
  };
  #[cfg(not(any(
    feature = "role-sql",
    feature = "role-s3",
    feature = "role-worker",
    feature = "role-cron",
    feature = "dns",
    feature = "mail_send"
  )))]
  let req = AdminUdsRequest::CacheStats;

  let (challenge, resp) = uds_roundtrip_wait(&sock, &req, &handle)?;
  assert_ne!(challenge.nonce, [0u8; ADMIN_CHALLENGE_NONCE_LEN]);
  assert!(resp.ok, "admin uds request failed: {}", resp.message);
  wait_healthz_status(admin_addr, "HTTP/1.1 200", &handle)?;
  assert!(sock.exists(), "admin socket must exist while node runs");

  drop(stop_tx);
  handle.join().map_err(|_| "kv_uds thread panicked")??;
  assert!(
    !sock.exists(),
    "admin socket must be removed before generic topology returns"
  );
  assert!(StdUnixStream::connect(&sock).is_err());
  Ok(())
}

#[cfg(any(
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-cron",
  feature = "dns",
  feature = "mail_send"
))]
#[test]
fn gv1_46_kv_gate_uninit_stop_joins_admin_uds_and_unlinks_socket() -> TestResult {
  let dir = CleanDir(unique_dir("kv-uds-uninit"));
  let sock = dir.0.join("admin.sock");
  let cfg = generic_cfg(
    &dir.0,
    1,
    vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus],
    None,
    sock.clone(),
  )?;
  let admin_addr = cfg.admin_listen;
  let (stop_tx, stop_rx) = mpmc::null_async();
  let handle = ThreadBuilder::new()
    .name(String::from("gv1_46_kv_uninit"))
    .stack_size(8 * 1024 * 1024)
    .spawn(move || run_generic_topology_until_unpinned(cfg, stop_rx))?;

  wait_uds_challenge_only(&sock, &handle)?;
  wait_healthz_status(admin_addr, "HTTP/1.1 503", &handle)?;
  assert!(sock.exists(), "admin socket must exist while waiting init");

  drop(stop_tx);
  handle.join().map_err(|_| "kv_uninit thread panicked")??;
  assert!(
    !sock.exists(),
    "uninitialized early stop must join admin uds and unlink socket"
  );
  Ok(())
}

#[cfg(feature = "role-s3")]
#[test]
fn gv1_46_s3_multicore_survives_aborted_accepts_and_drains_uds() -> TestResult {
  use hio::net::retry_accept_with;
  use hio_net::AcceptBackoff;
  use hio_trait::{ErrorKind, IoError};

  hio::Runtime::new()?.block_on(Box::pin(async {
    let backoff = AcceptBackoff::new();
    retry_accept_with(IoError::from(ErrorKind::ConnectionAborted), &backoff)
      .await
      .map_err(|err| format!("ConnectionAborted must retry: {err}"))?;
    retry_accept_with(IoError::from(ErrorKind::ConnectionReset), &backoff)
      .await
      .map_err(|err| format!("ConnectionReset must retry: {err}"))?;
    let fatal = retry_accept_with(IoError::from(ErrorKind::PermissionDenied), &backoff)
      .await
      .expect_err("PermissionDenied must fail closed");
    assert_eq!(fatal.kind(), ErrorKind::PermissionDenied);
    Ok::<(), Box<dyn StdError>>(())
  }))?;

  let dir = CleanDir(unique_dir("s3-retry"));
  let sock = dir.0.join("admin.sock");
  let s3_addr = free_tcp_addr()?;
  let cfg = generic_cfg(
    &dir.0,
    2,
    vec![
      NodeRole::Obj,
      NodeRole::Kv,
      NodeRole::Consensus,
      NodeRole::S3,
    ],
    Some(s3_addr),
    sock.clone(),
  )?;
  let admin_addr = cfg.admin_listen;
  let (stop_tx, stop_rx) = mpmc::null_async();
  let handle = ThreadBuilder::new()
    .name(String::from("gv1_46_s3_retry"))
    .stack_size(8 * 1024 * 1024)
    .spawn(move || run_generic_topology_until_unpinned(cfg, stop_rx))?;

  let init_req = AdminUdsRequest::Init {
    admin_user: String::from("admin"),
    password: String::from("Gv146Passw0rd!"),
    engine_mask: u64::MAX,
  };
  let (_, resp) = uds_roundtrip_wait(&sock, &init_req, &handle)?;
  assert!(resp.ok, "s3 init failed: {}", resp.message);
  wait_healthz_status(admin_addr, "HTTP/1.1 200", &handle)?;

  // Drop connections immediately before HTTP framing to exercise listener resilience.
  for _ in 0..16 {
    let conn = TcpStream::connect(s3_addr)?;
    let _ = conn.shutdown(StdShutdown::Both);
    drop(conn);
  }

  let raw_req = format!("GET / HTTP/1.1\r\nHost: {s3_addr}\r\nConnection: close\r\n\r\n");
  for idx in 0..32 {
    let resp = http_roundtrip(s3_addr, &raw_req)?;
    assert!(
      resp.starts_with("HTTP/1.1 403"),
      "request {idx} expected 403 after aborted accepts, got: {resp}"
    );
    assert!(
      resp.contains("x-amz-request-id: req-"),
      "request {idx} missing x-amz-request-id header: {resp}"
    );
  }

  drop(stop_tx);
  handle.join().map_err(|_| "s3_retry thread panicked")??;
  assert!(
    !sock.exists(),
    "S3 topology shutdown must join admin uds and unlink socket"
  );
  assert!(TcpStream::connect(s3_addr).is_err());
  Ok(())
}

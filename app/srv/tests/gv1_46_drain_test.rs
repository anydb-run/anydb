//! Regression coverage for GV1_46 post-bootstrap early-exit admin UDS drain.

#![cfg(all(
  feature = "role-kv",
  feature = "role-obj",
  feature = "role-consensus",
  feature = "role-s3"
))]

use core::time::Duration;
use std::{
  env,
  error::Error as StdError,
  fs,
  io::{Read, Write},
  net::{SocketAddr, TcpListener, UdpSocket},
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
type DrainBootHandle = (TempDirGuard, PathBuf, TcpListener, SrvResult<()>);

static DRAIN_DIR_SEQ: AtomicU64 = AtomicU64::new(0);

struct TempDirGuard(PathBuf);

impl Drop for TempDirGuard {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

fn unique_drain_dir(tag: &str) -> PathBuf {
  let seq = DRAIN_DIR_SEQ.fetch_add(1, Ordering::Relaxed);
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!(
    "anydb-gv1-46-drain-{tag}-{}-{seq}-{nanos}",
    process::id()
  ));
  let _ = fs::create_dir_all(&dir);
  dir
}

fn reserve_tcp_addr() -> Result<SocketAddr, Box<dyn StdError>> {
  let listener = TcpListener::bind("127.0.0.1:0")?;
  Ok(listener.local_addr()?)
}

fn reserve_udp_peer() -> Result<SocketAddr, Box<dyn StdError>> {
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

fn build_s3_cfg(
  dir: &Path,
  workers: usize,
  s3_listen: SocketAddr,
  admin_uds: PathBuf,
) -> Result<DaemonCfg, Box<dyn StdError>> {
  let matches = config::configure_cmd(Command::new("anydbd")).try_get_matches_from(["anydbd"])?;
  let mut cfg = config::build_cfg(&matches, FileCfg::default())?;
  cfg.conf_dir = dir.to_path_buf();
  cfg.admin_listen = reserve_tcp_addr()?;
  cfg.admin_uds = Some(admin_uds);
  cfg.node_key = None;
  cfg.engine.shared.data_dir = Some(dir.to_path_buf());
  cfg.engine.shared.worker_core_cnt = workers;
  cfg.engine.shared.node_id = Some(1);
  cfg.node.cluster_id = Some(1);
  cfg.node.shard_count = Some(1);
  cfg.node.init_shard_li = Some(vec![0]);
  cfg.node.enabled_role_li = vec![
    NodeRole::Obj,
    NodeRole::Kv,
    NodeRole::Consensus,
    NodeRole::S3,
  ];
  cfg.node.peer_listen = Some(reserve_udp_peer()?);
  cfg.node.s3_listen = Some(s3_listen);
  cfg.node.s3_enabled = true;
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  Ok(cfg)
}

fn send_init_over_uds(
  sock: &Path,
  handle: &JoinHandle<SrvResult<()>>,
) -> Result<AdminUdsResponse, Box<dyn StdError>> {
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

  let req = AdminUdsRequest::Init {
    admin_user: String::from("admin"),
    password: String::from("Gv146DrainPass!"),
    engine_mask: u64::MAX,
  };
  let frame = encode_uds_frame(&req)?;
  stream.write_all(&frame)?;
  stream.flush()?;

  stream.read_exact(&mut hdr)?;
  let resp_len = decode_uds_frame_len(hdr)?;
  let mut resp_buf = vec![0u8; resp_len];
  stream.read_exact(&mut resp_buf)?;
  Ok(decode_uds_payload(&resp_buf)?)
}

fn run_post_init_s3_bind_failure(
  tag: &str,
  workers: usize,
) -> Result<DrainBootHandle, Box<dyn StdError>> {
  let dir = TempDirGuard(unique_drain_dir(tag));
  let sock = dir.0.join("admin.sock");
  // Hold the S3 port open so `wait_bootstrap` completes and stores `admin_uds`,
  // then `spawn_s3` fails before normal listener steady-state.
  let occupied_s3 = TcpListener::bind("127.0.0.1:0")?;
  let occupied_addr = occupied_s3.local_addr()?;
  let cfg = build_s3_cfg(&dir.0, workers, occupied_addr, sock.clone())?;
  let (_stop_tx, stop_rx) = mpmc::null_async();
  let handle = ThreadBuilder::new()
    .name(format!("gv1_46_drain_{tag}"))
    .stack_size(8 * 1024 * 1024)
    .spawn(move || run_generic_topology_until_unpinned(cfg, stop_rx))?;

  let resp = send_init_over_uds(&sock, &handle)?;
  assert!(resp.ok, "admin uds init failed: {}", resp.message);

  let outcome = handle.join().map_err(|_| "drain test thread panicked")?;
  Ok((dir, sock, occupied_s3, outcome))
}

#[test]
fn gv1_46_single_core_post_init_spawn_failure_drains_admin_uds() -> TestResult {
  let (_dir, sock, occupied_s3, outcome) = run_post_init_s3_bind_failure("single", 1)?;
  let err = outcome
    .err()
    .ok_or("expected post-init spawn_s3 bind failure")?;
  assert!(
    !err.to_string().is_empty(),
    "post-init failure must surface a descriptive error"
  );
  assert!(
    !sock.exists(),
    "admin socket must be unlinked after post-init spawn failure"
  );
  assert!(
    StdUnixStream::connect(&sock).is_err(),
    "admin socket must reject connections after post-init spawn failure"
  );
  drop(occupied_s3);
  Ok(())
}

#[test]
fn gv1_46_multicore_post_init_spawn_failure_drains_admin_uds() -> TestResult {
  let (_dir, sock, occupied_s3, outcome) = run_post_init_s3_bind_failure("multi", 2)?;
  let err = outcome
    .err()
    .ok_or("expected post-init spawn_s3 bind failure")?;
  assert!(
    !err.to_string().is_empty(),
    "post-init failure must surface a descriptive error"
  );
  assert!(
    !sock.exists(),
    "admin socket must be unlinked after post-init spawn failure"
  );
  assert!(
    StdUnixStream::connect(&sock).is_err(),
    "admin socket must reject connections after post-init spawn failure"
  );
  drop(occupied_s3);
  Ok(())
}

//! Integration tests for wave-2 idle CPU / witness WAL NOCOW defaults.

#![cfg(feature = "role-consensus")]

use core::{cell::Cell, error::Error as CoreError, time::Duration};
#[cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-consensus"))]
use std::os::unix::net::UnixStream as StdUnixStream;
use std::{
  env, fs,
  io::{Read, Write},
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, TcpStream, UdpSocket},
  path::{Path, PathBuf},
  process,
  thread::{Builder as ThreadBuilder, sleep as std_sleep},
  time::{SystemTime, UNIX_EPOCH},
};

#[cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-consensus"))]
use anydb_admin_proto::{
  UDS_FRAME_LEN_PREFIX_BYTE, decode_uds_frame_len, decode_uds_payload, encode_uds_frame,
};
use anydb_net::Shutdown;
use anydb_spi_type::EngineId;
#[cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-consensus"))]
use anydb_srv::server::admin_uds::{AdminUdsChallenge, AdminUdsRequest, AdminUdsResponse};
use anydb_srv::{
  config::{DaemonCfg, FileCfg, build_cfg, configure_cmd},
  error::Error as SrvError,
  role::{CompiledRoleMask, NodeRole, validate_node_roles},
  server::{
    node_witness::{
      WitnessBootOpts, WitnessCtrlCmd, WitnessRelayMesh,
      boot_node_witness_with_relay_and_cluster_identity,
    },
    run_generic_topology_until_unpinned,
  },
};
use clap_args::clap::Command;
use hio::{Runtime, fs::nocow_non_ignorable_err_count, time::timeout};
use hio_chan::mpmc;

type TestResult = Result<(), Box<dyn CoreError>>;

thread_local! {
  static DIR_SEQ: Cell<u64> = const { Cell::new(0) };
}

struct TempDir(PathBuf);

impl TempDir {
  fn new(tag: &str) -> Result<Self, Box<dyn CoreError>> {
    let seq = DIR_SEQ.with(|c| {
      let next = c.get() + 1;
      c.set(next);
      next
    });
    let nonce = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map_or(0, |d| d.as_nanos());
    let path = env::temp_dir().join(format!(
      "anydb-wave2-idle-{tag}-{}-{seq}-{nonce}",
      process::id()
    ));
    let _ = fs::remove_dir_all(&path);
    fs::create_dir_all(&path)?;
    Ok(Self(path))
  }

  fn path(&self) -> &Path {
    &self.0
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

fn free_tcp_addr() -> Result<SocketAddr, Box<dyn CoreError>> {
  Ok(TcpListener::bind("127.0.0.1:0")?.local_addr()?)
}

fn free_peer_block() -> Result<SocketAddr, Box<dyn CoreError>> {
  for _ in 0..48 {
    if let Ok(u0) = UdpSocket::bind("127.0.0.1:0") {
      let base = u0.local_addr()?.port();
      if base < 65_000
        && let Ok(u1) = UdpSocket::bind(("127.0.0.1", base + 1))
        && let Ok(u2) = UdpSocket::bind(("127.0.0.1", base + 2))
      {
        drop((u0, u1, u2));
        return Ok(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), base));
      }
    }
  }
  Err("failed to allocate 3 consecutive UDP ports".into())
}

fn witness_cfg(
  dir: &Path,
  node_id: u32,
  peer_base: SocketAddr,
) -> Result<DaemonCfg, Box<dyn CoreError>> {
  let matches = configure_cmd(Command::new("anydbd")).try_get_matches_from(["anydbd"])?;
  let mut cfg = build_cfg(&matches, FileCfg::default())?;
  cfg.conf_dir = dir.to_path_buf();
  cfg.engine.shared.data_dir = Some(dir.to_path_buf());
  cfg.engine.shared.worker_core_cnt = 1;
  cfg.engine.shared.node_id = Some(node_id);
  cfg.admin_listen = free_tcp_addr()?;
  cfg.node.enabled_role_li = vec![NodeRole::Consensus];
  cfg.node.peer_listen = Some(peer_base);
  let listen = SocketAddr::new(peer_base.ip(), peer_base.port() + 2);
  cfg.node.consensus_peer_li = vec![(node_id, listen)];
  cfg.node.cluster_id = Some(902);
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  Ok(cfg)
}

#[test]
fn witness_boots_with_quiet_default_timing_and_best_effort_nocow_wal() -> TestResult {
  let dir = TempDir::new("witness_nocow")?;
  let peer_base = free_peer_block()?;
  let cfg = witness_cfg(dir.path(), 1, peer_base)?;
  assert_eq!(cfg.dir_services.heartbeat_ms, None);
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[])?;

  let nocow_errs_before = nocow_non_ignorable_err_count();
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let relay = WitnessRelayMesh::new(1);
    let handle = boot_node_witness_with_relay_and_cluster_identity(
      &cfg,
      roles,
      WitnessBootOpts {
        node_id: 1,
        core_idx: 0,
        relay: Some(relay.clone()),
        cluster_identity: None,
      },
      &stop,
    )
    .await?
    .ok_or("missing witness listener handle")?;

    let wal_path = dir.path().join("witness-node-1").join("wal.log");
    assert!(wal_path.exists(), "witness wal.log must exist after boot");

    let (st_tx, st_rx) = mpmc::one_async();
    relay
      .ctrl_tx()
      .send(WitnessCtrlCmd::Status { reply: st_tx })
      .await
      .map_err(|_| "failed to send witness status command")?;
    let st = timeout(Duration::from_secs(5), st_rx.recv())
      .await
      .map_err(|_| "timed out waiting for witness status")?
      .map_err(|_| "status channel closed")??;
    assert_eq!(st.self_id, 1);

    stop.trigger();
    let res = timeout(Duration::from_secs(5), handle)
      .await
      .map_err(|_| "witness shutdown timed out")??;
    res?;
    Ok::<(), Box<dyn CoreError>>(())
  }))?;

  assert_eq!(nocow_non_ignorable_err_count(), nocow_errs_before);
  Ok(())
}

#[test]
fn witness_rejects_zero_heartbeat_ms_in_config_and_boot() -> TestResult {
  let dir = TempDir::new("witness_zero_hb")?;
  let peer_base = free_peer_block()?;
  let mut cfg = witness_cfg(dir.path(), 1, peer_base)?;
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[])?;
  cfg.dir_services.heartbeat_ms = Some(0);
  assert!(matches!(
    validate_node_roles(&cfg, CompiledRoleMask::current(), &[]),
    Err(SrvError::Invalid(_))
  ));

  let rt = Runtime::new()?;
  let res = rt.block_on(Box::pin(async {
    let stop = Shutdown::new();
    boot_node_witness_with_relay_and_cluster_identity(
      &cfg,
      roles,
      WitnessBootOpts {
        node_id: 1,
        core_idx: 0,
        relay: None,
        cluster_identity: None,
      },
      &stop,
    )
    .await
  }));
  assert!(matches!(res, Err(SrvError::Invalid(_))));
  Ok(())
}

#[cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-consensus"))]
fn send_uds_init(sock: &Path) -> TestResult {
  let mut stream = None;
  for _ in 0..160 {
    if let Ok(conn) = StdUnixStream::connect(sock) {
      stream = Some(conn);
      break;
    }
    std_sleep(Duration::from_millis(25));
  }
  let mut conn = stream.ok_or("admin UDS never became connectable")?;
  conn.set_read_timeout(Some(Duration::from_secs(5)))?;
  let mut hdr = [0_u8; UDS_FRAME_LEN_PREFIX_BYTE];
  conn.read_exact(&mut hdr)?;
  let ch_len = decode_uds_frame_len(hdr)?;
  let mut ch_buf = vec![0_u8; ch_len];
  conn.read_exact(&mut ch_buf)?;
  let _challenge: AdminUdsChallenge = decode_uds_payload(&ch_buf)?;
  let frame = encode_uds_frame(&AdminUdsRequest::Init {
    admin_user: String::from("admin"),
    password: String::from("Wave2IdleInit!"),
    engine_mask: u64::MAX,
  })?;
  conn.write_all(&frame)?;
  conn.flush()?;
  conn.read_exact(&mut hdr)?;
  let resp_len = decode_uds_frame_len(hdr)?;
  let mut resp_buf = vec![0_u8; resp_len];
  conn.read_exact(&mut resp_buf)?;
  let resp: AdminUdsResponse = decode_uds_payload(&resp_buf)?;
  if !resp.ok {
    return Err(format!("admin UDS init failed: {}", resp.message).into());
  }
  Ok(())
}

#[cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-consensus"))]
#[test]
fn single_node_idle_topology_survives_reclaim_decay_and_shuts_down_cleanly() -> TestResult {
  let dir = TempDir::new("idle_topo")?;
  let peer_base = free_peer_block()?;
  let mut cfg = witness_cfg(dir.path(), 1, peer_base)?;
  let sock = dir.path().join("admin.sock");
  cfg.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus];
  cfg.node.shard_count = Some(2);
  cfg.node.init_shard_li = Some(vec![0, 1]);
  cfg.admin_uds = Some(sock.clone());
  let admin = cfg.admin_listen;

  let (stop_tx, stop_rx) = mpmc::null_async();
  let handle = ThreadBuilder::new()
    .stack_size(8 * 1024 * 1024)
    .spawn(move || run_generic_topology_until_unpinned(cfg, stop_rx))?;

  if let Err(err) = send_uds_init(&sock) {
    drop(stop_tx);
    let _ = handle.join();
    return Err(err);
  }
  let _ = fs::remove_file(&sock);

  let req = format!("GET /healthz HTTP/1.1\r\nHost: {admin}\r\nConnection: close\r\n\r\n");
  let mut ready = false;
  for _ in 0..160 {
    if handle.is_finished() {
      break;
    }
    if let Ok(mut s) = TcpStream::connect(admin) {
      let _ = s.set_read_timeout(Some(Duration::from_secs(2)));
      let _ = s.write_all(req.as_bytes());
      let mut resp = String::new();
      if s.read_to_string(&mut resp).is_ok() && resp.starts_with("HTTP/1.1 200") {
        ready = true;
        break;
      }
    }
    std_sleep(Duration::from_millis(50));
  }
  if !ready {
    drop(stop_tx);
    let _ = handle.join();
    return Err("idle node /healthz never became ready".into());
  }

  // Let the idle core traverse the 1s+2s AllocReclaimGuard decay window into tickless sleep.
  std_sleep(Duration::from_millis(2_500));
  assert!(!handle.is_finished(), "idle node exited prematurely");

  drop(stop_tx);
  let outcome = handle
    .join()
    .map_err(|_| "idle node thread panicked".to_owned())?;
  outcome?;
  Ok(())
}

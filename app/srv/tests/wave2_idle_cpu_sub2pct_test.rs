//! Integration tests for wave-2 idle CPU / witness WAL NOCOW defaults.

#![cfg(feature = "role-consensus")]

use core::{cell::Cell, error::Error as CoreError, time::Duration};
use std::{
  env, fs,
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, UdpSocket},
  path::{Path, PathBuf},
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_net::Shutdown;
use anydb_spi_type::EngineId;
use anydb_srv::{
  config::{DaemonCfg, FileCfg, build_cfg, configure_cmd},
  role::{CompiledRoleMask, NodeRole, validate_node_roles},
  server::node_witness::{WitnessCtrlCmd, WitnessRelayMesh, boot_node_witness_with_relay},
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
    let handle = boot_node_witness_with_relay(&cfg, roles, 1, 0, Some(relay.clone()), &stop)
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
    timeout(Duration::from_secs(5), handle.join())
      .await
      .map_err(|_| "witness shutdown timed out")??;
    Ok::<(), Box<dyn CoreError>>(())
  }))?;

  assert_eq!(nocow_non_ignorable_err_count(), nocow_errs_before);
  Ok(())
}

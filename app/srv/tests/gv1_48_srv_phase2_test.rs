//! Regression tests for `GV1_48` Phase 2 splits and service config / witness wiring.

#[cfg(any(
  feature = "role-kv",
  feature = "role-s3",
  feature = "dns",
  feature = "mail_send",
  feature = "worker_workerd",
  feature = "role-consensus"
))]
use std::{
  env, fs,
  path::{Path, PathBuf},
  process,
  sync::atomic::{AtomicU64, Ordering},
};

#[cfg(any(
  feature = "role-kv",
  feature = "role-s3",
  feature = "dns",
  feature = "mail_send",
  feature = "worker_workerd",
  feature = "role-consensus"
))]
static DIR_SEQ: AtomicU64 = AtomicU64::new(0);

#[cfg(any(
  feature = "role-kv",
  feature = "role-s3",
  feature = "dns",
  feature = "mail_send",
  feature = "worker_workerd",
  feature = "role-consensus"
))]
struct TempDir(PathBuf);

#[cfg(any(
  feature = "role-kv",
  feature = "role-s3",
  feature = "dns",
  feature = "mail_send",
  feature = "worker_workerd",
  feature = "role-consensus"
))]
impl TempDir {
  fn new(tag: &str) -> Self {
    let seq = DIR_SEQ.fetch_add(1, Ordering::Relaxed);
    let path = env::temp_dir().join(format!("gv1_48_p2_{tag}_{}_{seq}", process::id()));
    let _ = fs::remove_dir_all(&path);
    fs::create_dir_all(&path).expect("create temp dir");
    Self(path)
  }

  fn path(&self) -> &Path {
    &self.0
  }
}

#[cfg(any(
  feature = "role-kv",
  feature = "role-s3",
  feature = "dns",
  feature = "mail_send",
  feature = "worker_workerd",
  feature = "role-consensus"
))]
impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

#[cfg(any(
  feature = "role-kv",
  feature = "role-s3",
  feature = "dns",
  feature = "mail_send",
  feature = "worker_workerd"
))]
#[test]
fn gv1_48_phase2_dir_types_and_preloaded_services_contracts() {
  use anydb_srv::{
    config::{
      CompactDirCfg, ConfDirCfg, ConfDirServicesCfg, CronDirCfg, ProtocolDirCfg, WorkerDirCfg,
    },
    service::PreloadedServices,
  };
  let tmp = TempDir::new("preloaded");
  let dir = tmp.path();

  let empty = PreloadedServices::load(dir, true, true).expect("empty dir must succeed");
  assert!(empty.is_empty());
  assert!(!empty.has_any);
  assert!(!empty.local_send_enabled);

  let proto: ProtocolDirCfg =
    serde_nt::from_str("enabled: false\nplain_listen: 127.0.0.1:3306\n").expect("protocol cfg");
  assert_eq!(proto.enabled, Some(false));
  assert_eq!(proto.plain_listen.as_deref(), Some("127.0.0.1:3306"));

  let compact: CompactDirCfg =
    serde_nt::from_str("poll_ms: 250\nbottommost_level: 6\n").expect("compact cfg");
  assert_eq!(compact.poll_ms, Some(250));
  assert_eq!(compact.bottommost_level, Some(6));

  let worker: WorkerDirCfg =
    serde_nt::from_str("max_workers: 4\nmem_limit_mb: 128\n").expect("worker cfg");
  assert_eq!(worker.max_workers, Some(4));
  assert_eq!(worker.mem_limit_mb, Some(128));

  let cron: CronDirCfg = serde_nt::from_str("tick_ms: 500\nmax_concurrent: 3\n").expect("cron");
  assert_eq!(cron.tick_ms, Some(500));
  assert_eq!(cron.max_concurrent, Some(3));

  let conf_dir = ConfDirCfg {
    conf_dir: dir.to_path_buf(),
    compact: Some(compact),
    worker: Some(worker),
    cron: Some(cron),
    ..ConfDirCfg::default()
  };
  assert!(!conf_dir.has_dns);
  assert!(!conf_dir.has_mail);
  let svc = ConfDirServicesCfg::default();
  assert!(svc.pool_li.is_empty());

  #[cfg(feature = "dns")]
  {
    fs::write(dir.join("dns.nt"), "listen_port: 5305\n").expect("write dns.nt");
    let loaded = PreloadedServices::load(dir, true, false).expect("load static dns.nt");
    assert!(!loaded.is_empty());
    assert!(loaded.has_any);
    let dns = loaded.dns.as_ref().expect("dns cfg present");
    assert_eq!(dns.listen_port, 5305);
    fs::remove_file(dir.join("dns.nt")).expect("remove dns.nt");
  }

  #[cfg(feature = "mail_send")]
  {
    fs::write(
      dir.join("mail.nt"),
      "hostname: mx.gv1.test\nports: 2525\nbucket_resource_id: 0\n",
    )
    .expect("write zero-bucket mail.nt");
    let err =
      PreloadedServices::load(dir, false, true).expect_err("zero bucket_resource_id must fail");
    assert!(
      err.to_string().contains("bucket_resource_id"),
      "unexpected mail error: {err}"
    );
  }
}

#[cfg(feature = "role-consensus")]
mod witness_boot {
  use core::time::Duration;
  use std::{
    net::{IpAddr, Ipv4Addr, SocketAddr, UdpSocket},
    path::Path,
  };

  use anydb_net::Shutdown;
  use anydb_spi_type::EngineId;
  use anydb_srv::{
    config::{self, DaemonCfg, FileCfg},
    role::{CompiledRoleMask, NodeRole, validate_node_roles},
    server::node_witness::{
      WitnessBootOpts, WitnessCtrlCmd, WitnessRelayMesh,
      boot_node_witness_with_relay_and_cluster_identity,
    },
  };
  use clap_args::clap::Command;
  use hio::{Runtime, time::timeout};
  use hio_chan::mpmc;

  use super::TempDir;

  fn reserve_peer_base_3() -> SocketAddr {
    for _ in 0..32 {
      let s0 = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).expect("bind base udp");
      let port = s0.local_addr().expect("base addr").port();
      if port <= u16::MAX - 3
        && let Ok(s1) = UdpSocket::bind((Ipv4Addr::LOCALHOST, port + 1))
        && let Ok(s2) = UdpSocket::bind((Ipv4Addr::LOCALHOST, port + 2))
      {
        drop((s2, s1, s0));
        return SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port);
      }
    }
    panic!("failed to allocate 3 consecutive UDP ports");
  }

  fn mk_cfg(dir: &Path, peer_base: SocketAddr) -> DaemonCfg {
    let matches = config::configure_cmd(Command::new("anydbd"))
      .try_get_matches_from(["anydbd"])
      .expect("matches");
    let mut cfg = config::build_cfg(&matches, FileCfg::default()).expect("build cfg");
    cfg.conf_dir = dir.to_path_buf();
    cfg.engine.shared.data_dir = Some(dir.to_path_buf());
    cfg.engine.shared.worker_core_cnt = 1;
    cfg.engine.shared.node_id = Some(1);
    cfg.node.enabled_role_li = vec![NodeRole::Consensus];
    cfg.node.cluster_id = Some(1);
    cfg.node.peer_listen = Some(peer_base);
    cfg.node.shard_count = Some(8);
    cfg.node.dns_enabled = Some(false);
    cfg.node.mail_enabled = Some(false);
    if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
      pg.enabled = false;
    }
    cfg
  }

  #[test]
  fn gv1_48_witness_hb_module_boots_and_shuts_down_cleanly() {
    let tmp = TempDir::new("witness_hb");
    let cfg = mk_cfg(tmp.path(), reserve_peer_base_3());
    let roles =
      validate_node_roles(&cfg, CompiledRoleMask::current(), &[]).expect("validate roles");

    let rt = Runtime::new().expect("rt");
    rt.block_on(Box::pin(async move {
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
      .await
      .expect("boot witness")
      .expect("witness handle");

      let (reply, rx) = mpmc::one_async();
      relay
        .ctrl_tx()
        .send(WitnessCtrlCmd::Status { reply })
        .await
        .expect("send status");
      let status = timeout(Duration::from_secs(5), rx.recv())
        .await
        .expect("status timeout")
        .expect("status recv")
        .expect("status ok");
      assert_eq!(status.self_id, 1);
      assert!(!status.fenced);

      stop.trigger();
      let join = timeout(Duration::from_secs(5), handle)
        .await
        .expect("witness stop timeout");
      assert!(!status.local_addr.is_empty());
      if let Err(err) = join {
        panic!("witness stop failed: {err}");
      }
    }));
  }
}

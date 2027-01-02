//! Integration checks for `IF110` shard-takeover resource recovery and `P03` S3 gateway config forwarding.

use anydb_spi_tenant::EngineHub;
use anydb_spi_type::EngineId;
use anydb_srv::server::engine_hub::node_engine_hub;

#[cfg(all(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-consensus",
  any(feature = "role-sql", feature = "role-s3")
))]
mod shared {
  use std::{
    env, fs,
    net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, UdpSocket},
    path::{Path, PathBuf},
    process,
    time::{SystemTime, UNIX_EPOCH},
  };

  #[cfg(feature = "role-s3")]
  use anydb_net::Shutdown;
  use anydb_spi_type::EngineId;
  #[cfg(feature = "role-s3")]
  use anydb_srv::role::ResolvedRoles;
  #[cfg(feature = "role-s3")]
  use anydb_srv::server::{
    ListenerHandle,
    bootstrap::await_listener_li,
    kv_adapter::NodeKvBackend,
    node::boot_node_obj,
    node_kv::{KvNodeMesh, NodeKvBootOpts, boot_node_kv_with_mesh},
    node_witness::{WitnessBootOpts, boot_node_witness_with_relay_and_cluster_identity},
    obj_adapter::NodeObjStore,
  };
  use anydb_srv::{
    config::{self, DaemonCfg, FileCfg},
    role::NvmeDeviceCfg,
  };
  use clap_args::clap::Command;
  #[cfg(feature = "role-s3")]
  use hio::Runtime;

  #[cfg(feature = "role-s3")]
  pub(super) struct TestNode {
    pub(super) rt: Runtime,
    pub(super) stop: Shutdown,
    pub(super) mesh: KvNodeMesh,
    pub(super) handle_li: Vec<ListenerHandle>,
    pub(super) kv: NodeKvBackend,
    pub(super) obj: Option<NodeObjStore>,
  }

  #[cfg(feature = "role-s3")]
  impl TestNode {
    // Poll each boot future separately on the same driver as the test and shutdown.
    pub(super) fn boot(cfg: &DaemonCfg, roles: ResolvedRoles) -> Self {
      let rt = Runtime::new().expect("node runtime");
      let stop = Shutdown::new();
      let mesh = KvNodeMesh::new(1, cfg.node.shard_count.unwrap_or(1));
      if let Some(dir) = cfg.engine.shared.data_dir.as_deref() {
        let _ = mesh.plan_cache_budget_for_dir(dir);
      }
      let (obj, mut handle_li) = rt
        .block_on(Box::pin(boot_node_obj(cfg, roles, 0, &stop)))
        .expect("obj");
      let witness = rt
        .block_on(Box::pin(boot_node_witness_with_relay_and_cluster_identity(
          cfg,
          roles,
          WitnessBootOpts {
            node_id: 1,
            core_idx: 0,
            relay: Some(mesh.witness().clone()),
            cluster_identity: None,
          },
          &stop,
        )))
        .expect("witness");
      handle_li.extend(witness);
      let (kv, kv_li) = rt
        .block_on(Box::pin(boot_node_kv_with_mesh(
          cfg,
          roles,
          NodeKvBootOpts {
            node_id: 1,
            core_idx: 0,
            obj: obj.clone(),
            mesh: Some(mesh.clone()),
          },
          &stop,
        )))
        .expect("kv");
      handle_li.extend(kv_li);
      Self {
        rt,
        stop,
        mesh,
        handle_li,
        kv: kv.expect("kv store"),
        obj,
      }
    }

    pub(super) fn shutdown(self) {
      let Self {
        rt,
        stop,
        mesh,
        handle_li,
        kv,
        obj,
      } = self;
      rt.block_on(Box::pin(async move {
        stop.trigger();
        Box::pin(await_listener_li(&stop, handle_li))
          .await
          .expect("stop test node");
        drop((mesh, kv, obj));
      }));
    }
  }

  pub(super) fn free_tcp_addr() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind tcp");
    listener.local_addr().expect("tcp addr")
  }

  pub(super) fn free_peer_block() -> SocketAddr {
    for _ in 0..48 {
      if let Ok(u0) = UdpSocket::bind("127.0.0.1:0") {
        let base = u0.local_addr().expect("u0").port();
        if base < 65_000
          && let Ok(u1) = UdpSocket::bind(("127.0.0.1", base + 1))
          && let Ok(u2) = UdpSocket::bind(("127.0.0.1", base + 2))
        {
          drop((u0, u1, u2));
          return SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), base);
        }
      }
    }
    panic!("failed to reserve 3 consecutive UDP ports");
  }

  pub(super) fn unique_dir(tag: &str) -> PathBuf {
    let nonce = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map_or(0, |d| d.as_nanos());
    let dir = env::temp_dir().join(format!("anydb-if110-{tag}-{}-{nonce}", process::id()));
    fs::create_dir(&dir).expect("create temp dir");
    dir
  }

  pub(super) fn base_cfg(dir: &Path) -> DaemonCfg {
    let matches = config::configure_cmd(Command::new("anydbd"))
      .try_get_matches_from(["anydbd"])
      .expect("default matches");
    let mut cfg = config::build_cfg(&matches, FileCfg::default()).expect("default daemon cfg");
    cfg.conf_dir = dir.to_path_buf();
    cfg.engine.shared.data_dir = Some(dir.to_path_buf());
    cfg.engine.shared.worker_core_cnt = 1;
    // An empty device list enables automatic discovery of host drives.
    cfg.node.nvme_li = vec![NvmeDeviceCfg {
      path: dir.to_path_buf(),
      ..NvmeDeviceCfg::default()
    }];
    cfg.admin_listen = free_tcp_addr();
    cfg.node.dns_enabled = Some(false);
    cfg.node.mail_enabled = Some(false);
    if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
      pg.enabled = false;
    }
    cfg
  }
}

#[test]
fn if110_engine_hub_empty_and_compile_time_adapters_match_features() {
  let empty = EngineHub::empty();
  assert!(!empty.is_registered(EngineId::S3));
  assert!(!empty.is_registered(EngineId::PG));
  assert!(!empty.is_registered(EngineId::DNS));
  assert!(!empty.is_registered(EngineId::MAIL));
  let hub = node_engine_hub();
  assert_eq!(
    hub.is_registered(EngineId::S3),
    cfg!(any(feature = "role-kv", feature = "role-s3"))
  );
  assert_eq!(hub.is_registered(EngineId::PG), cfg!(feature = "role-sql"));
  assert_eq!(hub.is_registered(EngineId::DNS), cfg!(feature = "dns"));
  assert_eq!(
    hub.is_registered(EngineId::MAIL),
    cfg!(feature = "mail_send")
  );
}

#[cfg(all(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-consensus",
  feature = "role-sql"
))]
#[path = "if110_lease_recovery/mod.rs"]
mod kv_recovery_tests;

#[cfg(all(
  feature = "role-s3",
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-consensus"
))]
#[test]
fn p03_spawn_s3_gateway_honors_s3_module_listen_and_virtual_host_domain() {
  use core::time::Duration;
  use std::{
    fs,
    io::{Read, Write},
    net::TcpStream,
  };

  use anydb_srv::{
    config::{ResolvedTlsCfg, S3ModuleCfg},
    role::{CompiledRoleMask, NodeRole, validate_node_roles},
    server::node::spawn_s3_gateway,
  };
  use hio::spawn_blocking;
  use shared::{TestNode, base_cfg, free_peer_block, free_tcp_addr, unique_dir};
  let dir = unique_dir("p03-s3cfg");
  let s3_addr = free_tcp_addr();
  let peer_base = free_peer_block();
  let mut cfg = base_cfg(&dir);
  cfg.engine.shared.node_id = Some(1);
  cfg.node.enabled_role_li = vec![
    NodeRole::Obj,
    NodeRole::Kv,
    NodeRole::Consensus,
    NodeRole::S3,
  ];
  cfg.node.cluster_id = Some(1);
  cfg.node.peer_listen = Some(peer_base);
  cfg.node.s3_listen = None;
  cfg.dir_services.s3 = Some(S3ModuleCfg {
    listen: Some(s3_addr),
    tls_listen: None,
    tls: ResolvedTlsCfg {
      mode: cfg.engine.tls_mode,
      cert: cfg.engine.shared.tls_cert.clone(),
      key: cfg.engine.shared.tls_key.clone(),
    },
    region: None,
    virtual_host_domain_li: vec![String::from("s3.example.test")],
    inline_max_byte: None,
    pack_volume_byte: None,
    storage_class_li: Vec::new(),
  });
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[]).expect("roles");
  let mut node = TestNode::boot(&cfg, roles);
  node.rt.block_on(Box::pin(async {
    let s3_hs = spawn_s3_gateway(&cfg, roles, 0, Some(&node.kv), node.obj.take(), &node.stop)
      .expect("spawn_s3_gateway must accept S3ModuleCfg.listen when node.s3_listen is None");
    assert_eq!(s3_hs.len(), 1);
    node.handle_li.extend(s3_hs);
    let status_line = Box::pin(spawn_blocking(move || {
      let mut stream = TcpStream::connect_timeout(&s3_addr, Duration::from_secs(2))
        .expect("connect to S3ModuleCfg.listen");
      stream
        .set_read_timeout(Some(Duration::from_secs(2)))
        .expect("read timeout");
      stream
        .write_all(
          b"GET / HTTP/1.1\r\nHost: missingbucket.s3.example.test\r\nConnection: close\r\n\r\n",
        )
        .expect("write HTTP request");
      let mut buf = [0_u8; 256];
      let n = stream.read(&mut buf).expect("read HTTP response");
      String::from_utf8_lossy(&buf[..n]).into_owned()
    }))
    .await
    .expect("join blocking http");
    assert!(
      status_line.starts_with("HTTP/1.1 "),
      "expected real S3 HTTP/1.1 response, got: {status_line:?}"
    );
  }));
  node.shutdown();
  let _ = fs::remove_dir_all(&dir);
}

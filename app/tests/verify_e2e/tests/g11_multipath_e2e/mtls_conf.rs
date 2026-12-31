//! Configuration-directory `.nt` builders, fail-closed checks, and cert fixtures for `G11` mTLS E2E tests.

use std::{
  fmt::Write as _,
  fs,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  os::unix::fs::DirBuilderExt,
  path::{Path, PathBuf},
};

use anydb_runtime_meta::{AnyDbConfig, SharedEngineCfg};
use anydb_spi_type::{EngineId, NetClass, NodeEndpoint, PlaneMask};
use anydb_srv::{
  DaemonCfg,
  config::{ConfDirServicesCfg, ConfReloadGuard, EngineCfg, load_dir_cfg},
  role::{CompiledRoleMask, NodeRole, NodeRoleCfg},
};

use super::harness::{DirGuard, err_str, free_peer_block, free_tcp_addr, peer_off, unique_dir};

#[derive(Clone)]
pub(super) struct CertFixtures {
  pub(super) ca_pem: PathBuf,
  pub(super) node_pem: PathBuf,
  pub(super) node_key: PathBuf,
  #[cfg(feature = "quic-mtls")]
  pub(super) untrusted_pem: PathBuf,
  #[cfg(feature = "quic-mtls")]
  pub(super) untrusted_key: PathBuf,
  #[cfg(feature = "quic-mtls")]
  pub(super) other_ca_pem: PathBuf,
}

#[derive(Clone, Copy)]
pub(super) struct MtlsTriplet<'a> {
  pub(super) ca: &'a Path,
  pub(super) cert: &'a Path,
  pub(super) key: &'a Path,
}

impl CertFixtures {
  pub(super) fn materialize(root: &Path) -> Result<Self, String> {
    let manifest = Path::new(env!("CARGO_MANIFEST_DIR"));
    let hio_certs = manifest.join("../../../hio/core/test/fixture/certs");
    #[cfg(feature = "quic-mtls")]
    let cli_certs = manifest.join("../../cli/tests/data");
    let out_dir = root.join("certs");
    fs::DirBuilder::new()
      .recursive(true)
      .mode(0o700)
      .create(&out_dir)
      .map_err(err_str)?;

    let copy = |src: PathBuf, name: &str| -> Result<PathBuf, String> {
      let dst = out_dir.join(name);
      let bytes =
        fs::read(&src).map_err(|err| format!("read cert fixture `{}`: {err}", src.display()))?;
      fs::write(&dst, bytes)
        .map_err(|err| format!("write cert fixture `{}`: {err}", dst.display()))?;
      Ok(dst)
    };

    Ok(Self {
      ca_pem: copy(hio_certs.join("localhost.pem"), "ca.pem")?,
      node_pem: copy(hio_certs.join("localhost.pem"), "node.pem")?,
      node_key: copy(hio_certs.join("key.pem"), "node.key")?,
      #[cfg(feature = "quic-mtls")]
      untrusted_pem: copy(cli_certs.join("tls_cert.pem"), "untrusted.pem")?,
      #[cfg(feature = "quic-mtls")]
      untrusted_key: copy(cli_certs.join("tls_key.pem"), "untrusted.key")?,
      #[cfg(feature = "quic-mtls")]
      other_ca_pem: copy(cli_certs.join("tls_other_ca_cert.pem"), "other_ca.pem")?,
    })
  }

  pub(super) fn valid(&self) -> MtlsTriplet<'_> {
    MtlsTriplet {
      ca: &self.ca_pem,
      cert: &self.node_pem,
      key: &self.node_key,
    }
  }

  #[cfg(feature = "quic-mtls")]
  pub(super) fn untrusted(&self) -> MtlsTriplet<'_> {
    MtlsTriplet {
      ca: &self.ca_pem,
      cert: &self.untrusted_pem,
      key: &self.untrusted_key,
    }
  }

  #[cfg(feature = "quic-mtls")]
  pub(super) fn wrong_ca(&self) -> MtlsTriplet<'_> {
    MtlsTriplet {
      ca: &self.other_ca_pem,
      cert: &self.node_pem,
      key: &self.node_key,
    }
  }
}

fn net_class_str(nc: NetClass) -> &'static str {
  match nc {
    NetClass::Private => "private",
    NetClass::Public => "public",
  }
}

fn append_endpoints_nt(out: &mut String, eps: &[NodeEndpoint]) {
  if eps.is_empty() {
    return;
  }
  out.push_str("advertise_endpoint_li:\n");
  for ep in eps {
    let _ = writeln!(
      out,
      "  - addr: {}\n    net_class: {}\n    planes:\n      - control\n      - data\n      - bulk\n    nic_group: {}\n    weight: {}",
      ep.addr,
      net_class_str(ep.net_class),
      ep.nic_group,
      ep.weight
    );
  }
}

fn append_tls_nt(out: &mut String, tls: Option<MtlsTriplet<'_>>) {
  let Some(t) = tls else {
    return;
  };
  let _ = writeln!(
    out,
    "tls:\n  peer_ca_cert: {}\n  peer_cert: {}\n  peer_key: {}",
    t.ca.display(),
    t.cert.display(),
    t.key.display()
  );
}

pub(super) struct StorageDirSpec<'a> {
  pub(super) conf_dir: &'a Path,
  pub(super) data_dir: &'a Path,
  pub(super) node_id: u32,
  pub(super) worker_core_cnt: usize,
  pub(super) admin_listen: SocketAddr,
  pub(super) pg_listen: SocketAddr,
  pub(super) peer_listen_li: &'a [SocketAddr],
  pub(super) endpoints: &'a [NodeEndpoint],
  pub(super) witness_li: &'a [(u32, SocketAddr)],
  pub(super) tls: Option<MtlsTriplet<'a>>,
  pub(super) embedded_compact: bool,
}

pub(super) fn write_storage_mtls_conf_dir(spec: &StorageDirSpec<'_>) -> Result<(), String> {
  fs::DirBuilder::new()
    .recursive(true)
    .mode(0o700)
    .create(spec.conf_dir)
    .map_err(err_str)?;
  let primary = spec
    .peer_listen_li
    .first()
    .ok_or_else(|| String::from("storage conf_dir requires peer_listen_li"))?;
  let mut node_nt = format!(
    "node_id: {}\nworker_core_cnt: {}\ndata_dir: {}\nadmin_listen: {}\npeer_listen: {}\n\
     kv_enabled: true\nconsensus_enabled: true\npeer_listen_li:\n",
    spec.node_id,
    spec.worker_core_cnt,
    spec.data_dir.display(),
    spec.admin_listen,
    primary
  );
  for addr in spec.peer_listen_li {
    let _ = writeln!(node_nt, "  - {addr}");
  }
  append_endpoints_nt(&mut node_nt, spec.endpoints);
  append_tls_nt(&mut node_nt, spec.tls);
  node_nt.push_str("consensus:\n  cluster_id: 1\n  shard_count: 8\n  witness_li:\n");
  for (id, addr) in spec.witness_li {
    let _ = writeln!(node_nt, "    - {id}@{addr}");
  }
  fs::write(spec.conf_dir.join("node.nt"), node_nt).map_err(err_str)?;
  fs::write(
    spec.conf_dir.join("pg.nt"),
    format!("enabled: true\nplain_listen: {}\n", spec.pg_listen),
  )
  .map_err(err_str)?;
  fs::write(spec.conf_dir.join("obj.nt"), "enabled: true\n").map_err(err_str)?;
  if spec.embedded_compact {
    fs::write(
      spec.conf_dir.join("compact.nt"),
      "enabled: true\npoll_ms: 80\n",
    )
    .map_err(err_str)?;
  }
  Ok(())
}

#[cfg(feature = "quic-mtls")]
pub(super) struct ClientDirSpec<'a> {
  pub(super) conf_dir: &'a Path,
  pub(super) node_id: u32,
  pub(super) admin_listen: SocketAddr,
  pub(super) pg_listen: Option<SocketAddr>,
  pub(super) endpoints: &'a [NodeEndpoint],
  pub(super) kv_peer_li: &'a [SocketAddr],
  pub(super) obj_peer_li: &'a [SocketAddr],
  pub(super) witness_li: &'a [(u32, SocketAddr)],
  pub(super) tls: Option<MtlsTriplet<'a>>,
  pub(super) compact_only: bool,
}

#[cfg(feature = "quic-mtls")]
pub(super) fn write_client_mtls_conf_dir(spec: &ClientDirSpec<'_>) -> Result<(), String> {
  fs::DirBuilder::new()
    .recursive(true)
    .mode(0o700)
    .create(spec.conf_dir)
    .map_err(err_str)?;
  let mut node_nt = format!(
    "node_id: {}\nworker_core_cnt: 1\nadmin_listen: {}\nkv_enabled: false\nconsensus_enabled: false\n",
    spec.node_id, spec.admin_listen
  );
  append_endpoints_nt(&mut node_nt, spec.endpoints);
  append_tls_nt(&mut node_nt, spec.tls);
  if !spec.kv_peer_li.is_empty() {
    node_nt.push_str("kv_peer_li:\n");
    for addr in spec.kv_peer_li {
      let _ = writeln!(node_nt, "  - {addr}");
    }
  }
  if !spec.obj_peer_li.is_empty() {
    node_nt.push_str("obj_peer_li:\n");
    for addr in spec.obj_peer_li {
      let _ = writeln!(node_nt, "  - {addr}");
    }
  }
  if !spec.witness_li.is_empty() {
    node_nt.push_str("consensus:\n  cluster_id: 1\n  witness_li:\n");
    for (id, addr) in spec.witness_li {
      let _ = writeln!(node_nt, "    - {id}@{addr}");
    }
  }
  fs::write(spec.conf_dir.join("node.nt"), node_nt).map_err(err_str)?;
  if let Some(pg) = spec.pg_listen {
    fs::write(
      spec.conf_dir.join("pg.nt"),
      format!("enabled: true\nplain_listen: {pg}\n"),
    )
    .map_err(err_str)?;
  }
  if spec.compact_only {
    fs::write(
      spec.conf_dir.join("compact.nt"),
      "enabled: true\npoll_ms: 80\ngc_grace_ms: 1000\n",
    )
    .map_err(err_str)?;
  }
  Ok(())
}

pub(super) fn daemon_cfg_from_conf_dir(conf_dir: &Path) -> Result<DaemonCfg, String> {
  ConfReloadGuard::capture(
    conf_dir.to_path_buf(),
    Vec::new(),
    CompiledRoleMask::current(),
  )
  .map_err(err_str)?
  .validate_reload()?;
  let raw = load_dir_cfg(conf_dir).map_err(err_str)?;
  let node_id = raw.node.parse_node_id_u32().map_err(err_str)?;
  let (resolved_peer_listen, peer_listen_li, advertise_endpoint_li) =
    raw.node.resolve_peer_endpoints().map_err(err_str)?;
  #[cfg(feature = "quic-mtls")]
  let peer_mtls = raw.node.resolve_peer_mtls(true).map_err(err_str)?;
  #[cfg(not(feature = "quic-mtls"))]
  let peer_mtls = raw.node.resolve_peer_mtls(false).map_err(err_str)?;
  let data_dir = raw.node.data_dir.map(PathBuf::from);
  let admin_listen: SocketAddr = raw
    .node
    .admin_listen
    .as_deref()
    .ok_or_else(|| String::from("node.nt missing admin_listen"))?
    .parse()
    .map_err(err_str)?;
  let pg_enabled = raw.pg.as_ref().and_then(|pg| pg.enabled).unwrap_or(false);
  let pg_listen: SocketAddr = raw
    .pg
    .as_ref()
    .and_then(|pg| pg.plain_listen.as_deref())
    .unwrap_or("127.0.0.1:0")
    .parse()
    .map_err(err_str)?;
  let obj_enabled = raw.obj.as_ref().and_then(|o| o.enabled).unwrap_or(false);
  let compact_cfg = raw.compact.as_ref().filter(|c| c.enabled.unwrap_or(false));
  let compact_enabled = compact_cfg.is_some();
  let resolved_compact = compact_cfg
    .cloned()
    .map(|c| c.resolve())
    .transpose()
    .map_err(err_str)?;
  let compact_poll_ms = resolved_compact
    .as_ref()
    .map_or_else(|| NodeRoleCfg::default().compact_poll_ms, |c| c.poll_ms);
  let consensus_enabled = raw
    .node
    .consensus_enabled
    .unwrap_or(raw.node.consensus.is_some());
  let consensus = raw.node.consensus.unwrap_or_default();
  let kv_enabled = raw.node.kv_enabled.unwrap_or(false);
  let mut role_li = Vec::new();
  for (enabled, role) in [
    (pg_enabled, NodeRole::Sql),
    (kv_enabled, NodeRole::Kv),
    (obj_enabled, NodeRole::Obj),
    (consensus_enabled, NodeRole::Consensus),
    (compact_enabled, NodeRole::Compact),
  ] {
    if enabled {
      role_li.push(role);
    }
  }
  let parse_sock_li = |raw_li: Option<Vec<String>>| -> Result<Vec<SocketAddr>, String> {
    raw_li
      .unwrap_or_default()
      .into_iter()
      .map(|s| s.parse().map_err(err_str))
      .collect()
  };
  let kv_peer_li = parse_sock_li(raw.node.kv_peer_li)?;
  let obj_peer_li = parse_sock_li(raw.node.obj_peer_li)?;
  let raw_wit = consensus
    .consensus_peer_li
    .or(consensus.witness_li)
    .unwrap_or_default();
  let mut consensus_peer_li = Vec::with_capacity(raw_wit.len());
  for entry in raw_wit {
    let (id, addr) = entry
      .split_once('@')
      .ok_or_else(|| format!("invalid witness entry `{entry}`"))?;
    consensus_peer_li.push((
      id.trim().parse().map_err(err_str)?,
      addr.trim().parse().map_err(err_str)?,
    ));
  }
  let peer_listen = match resolved_peer_listen {
    Some(raw_addr) => Some(raw_addr.parse().map_err(err_str)?),
    None => peer_listen_li.first().copied(),
  };
  Ok(DaemonCfg {
    engine: AnyDbConfig {
      shared: SharedEngineCfg {
        data_dir,
        node_id,
        worker_core_cnt: raw.node.worker_core_cnt.unwrap_or(1).max(1),
        usage_flush_interval_ms: 60_000,
        ..SharedEngineCfg::default()
      },
      ..AnyDbConfig::default()
    },
    engine_li: vec![EngineCfg {
      kind: EngineId::PG,
      enabled: pg_enabled,
      plain_listen: pg_listen,
      tls_listen: None,
    }],
    admin_listen,
    uds_dir: None,
    admin_uds: None,
    node_key: None,
    conf_dir: conf_dir.to_path_buf(),
    shutdown_grace_ms: 1_500,
    node: NodeRoleCfg {
      enabled_role_li: role_li,
      peer_listen,
      kv_peer_li,
      obj_peer_li,
      consensus_peer_li,
      cluster_id: consensus.cluster_id,
      shard_count: consensus.shard_count,
      dns_enabled: Some(false),
      mail_enabled: Some(false),
      compact_poll_ms,
      ..NodeRoleCfg::default()
    },
    dir_services: ConfDirServicesCfg {
      compact: resolved_compact,
      peer_mtls,
      peer_listen_li,
      advertise_endpoint_li,
      ..ConfDirServicesCfg::default()
    },
  })
}

/// Verifies `node.nt` + `pg.nt` directory assembly and fail-closed validation when
/// `NetClass::Public` is configured without complete `peer_mtls` credentials (or without `quic-mtls`).
pub(super) fn run_conf_dir_and_fail_closed() -> Result<(), String> {
  let root = unique_dir("mtls_conf_dir")?;
  let _guard = DirGuard(root.clone());
  let certs = CertFixtures::materialize(&root)?;
  let v4 = IpAddr::V4(Ipv4Addr::LOCALHOST);
  let p_priv = free_peer_block(v4)?;
  let p_pub = free_peer_block(v4)?;
  let eps = [
    NodeEndpoint::new(p_priv, NetClass::Private, PlaneMask::ALL, 0, 200).map_err(err_str)?,
    NodeEndpoint::new(p_pub, NetClass::Public, PlaneMask::ALL, 1, 100).map_err(err_str)?,
  ];
  let wit = [(1_u32, peer_off(p_priv, 2))];

  // 1. Valid `Private` + `Public` + full `peer_mtls` triplet.
  let valid_dir = root.join("valid_conf");
  write_storage_mtls_conf_dir(&StorageDirSpec {
    conf_dir: &valid_dir,
    data_dir: &root.join("valid_data"),
    node_id: 1,
    worker_core_cnt: 1,
    admin_listen: free_tcp_addr(v4)?,
    pg_listen: free_tcp_addr(v4)?,
    peer_listen_li: &[p_priv, p_pub],
    endpoints: &eps,
    witness_li: &wit,
    tls: Some(certs.valid()),
    embedded_compact: true,
  })?;
  let guard = ConfReloadGuard::capture(valid_dir.clone(), Vec::new(), CompiledRoleMask::current())
    .map_err(err_str)?;
  #[cfg(feature = "quic-mtls")]
  {
    guard.validate_reload()?;
    let cfg = daemon_cfg_from_conf_dir(&valid_dir)?;
    assert!(cfg.dir_services.peer_mtls.is_some());
    assert_eq!(cfg.dir_services.peer_listen_li, vec![p_priv, p_pub]);
  }
  #[cfg(not(feature = "quic-mtls"))]
  {
    let err = match guard.validate_reload() {
      Ok(()) => {
        return Err(String::from(
          "not(quic-mtls) must reject peer_mtls / NetClass::Public",
        ));
      }
      Err(err) => err,
    };
    assert!(
      err.contains("quic-mtls"),
      "unexpected not(quic-mtls) error: {err}"
    );
  }

  // 2. `NetClass::Public` without `peer_mtls` must fail closed at config load time.
  let missing_tls_dir = root.join("missing_tls_conf");
  write_storage_mtls_conf_dir(&StorageDirSpec {
    conf_dir: &missing_tls_dir,
    data_dir: &root.join("missing_tls_data"),
    node_id: 2,
    worker_core_cnt: 1,
    admin_listen: free_tcp_addr(v4)?,
    pg_listen: free_tcp_addr(v4)?,
    peer_listen_li: &[p_priv, p_pub],
    endpoints: &eps,
    witness_li: &wit,
    tls: None,
    embedded_compact: false,
  })?;
  let raw_missing = load_dir_cfg(&missing_tls_dir).map_err(err_str)?;
  assert!(
    raw_missing.node.resolve_peer_mtls(true).is_err(),
    "resolve_peer_mtls(true) must reject NetClass::Public without tls triplet"
  );
  let err_missing =
    match ConfReloadGuard::capture(missing_tls_dir, Vec::new(), CompiledRoleMask::current())
      .map_err(err_str)?
      .validate_reload()
    {
      Ok(()) => {
        return Err(String::from(
          "assemble_dir_cfg must reject NetClass::Public without peer_mtls",
        ));
      }
      Err(err) => err,
    };
  assert!(
    err_missing.contains("peer_ca_cert") || err_missing.contains("quic-mtls"),
    "unexpected missing-tls error: {err_missing}"
  );

  // 3. Partial mTLS triplet must fail closed even on Private-only endpoints.
  let partial_dir = root.join("partial_tls_conf");
  let priv_only = [eps[0]];
  write_storage_mtls_conf_dir(&StorageDirSpec {
    conf_dir: &partial_dir,
    data_dir: &root.join("partial_data"),
    node_id: 3,
    worker_core_cnt: 1,
    admin_listen: free_tcp_addr(v4)?,
    pg_listen: free_tcp_addr(v4)?,
    peer_listen_li: &[p_priv],
    endpoints: &priv_only,
    witness_li: &wit,
    tls: None,
    embedded_compact: false,
  })?;
  let partial_node = fs::read_to_string(partial_dir.join("node.nt")).map_err(err_str)?;
  fs::write(
    partial_dir.join("node.nt"),
    format!(
      "{partial_node}tls:\n  peer_cert: {}\n  peer_key: {}\n",
      certs.node_pem.display(),
      certs.node_key.display()
    ),
  )
  .map_err(err_str)?;
  let raw_partial = load_dir_cfg(&partial_dir).map_err(err_str)?;
  assert!(raw_partial.node.resolve_peer_mtls(false).is_err());
  assert!(
    ConfReloadGuard::capture(partial_dir, Vec::new(), CompiledRoleMask::current())
      .map_err(err_str)?
      .validate_reload()
      .is_err()
  );

  Ok(())
}

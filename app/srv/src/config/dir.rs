//! Multi-file configuration directory loading and role/TLS assembly (`P07`).

use std::{
  env, fs,
  net::SocketAddr,
  path::{Path, PathBuf},
};

use clap_args::clap::ArgMatches;
use serde::de::DeserializeOwned;

use super::{
  DEFAULT_CONF_DIR, DaemonCfg, EngineFileCfg, FileCfg, NodeFileCfg, StorageFileCfg, ValkeyFileCfg,
  build_cfg_with_services,
  cli::{parse_addr, parse_bool, split_csv, text},
  dir_types::{
    CompactDirCfg, CompactModuleCfg, ConfDirCfg, ConfDirServicesCfg, CronDirCfg, CronModuleCfg,
    NodeDirCfg, ObjDirCfg, PoolCfg, ProtocolDirCfg, ResolvedTlsCfg, S3DirCfg, S3ModuleCfg,
    ValkeyDirCfg, WorkerDirCfg, WorkerModuleCfg, parse_ec_km,
  },
  env_nonempty,
};
use crate::{
  config::cli::parse_tls_mode,
  error::{Error, Result},
  role::{
    CompiledRoleMask, DEFAULT_COMPACT_BOTTOMMOST_LEVEL, DEFAULT_COMPACT_GC_GRACE_MS,
    DEFAULT_COMPACT_HEARTBEAT_MS, DEFAULT_COMPACT_LEASE_TIMEOUT_MS, DEFAULT_COMPACT_MAX_JOB_CNT,
    DEFAULT_COMPACT_POLL_MS, DEFAULT_CRON_MAX_CONCURRENT, DEFAULT_CRON_TICK_MS, NodeRole,
  },
};

/// Resolves a configuration directory from explicit CLI path, `ANYDB_CONF_DIR` value,
/// or the built-in `/etc/anydb` fallback (`CLI > ENV > default`).
#[must_use]
pub fn resolve_conf_dir_from(cli: Option<&str>, env_val: Option<&str>) -> PathBuf {
  cli
    .filter(|s| !s.is_empty())
    .or_else(|| env_val.filter(|s| !s.is_empty()))
    .map_or_else(|| PathBuf::from(DEFAULT_CONF_DIR), PathBuf::from)
}

/// Resolves the active configuration directory using `CLI > ANYDB_CONF_DIR > /etc/anydb`.
#[must_use]
pub fn resolve_conf_dir(matches: &ArgMatches) -> PathBuf {
  let cli = text(matches, "conf-dir");
  let env_val = env::var("ANYDB_CONF_DIR").ok();
  resolve_conf_dir_from(cli.as_deref(), env_val.as_deref())
}

/// Loads `node.nt` (required) and all optional role `.nt` files from `conf_dir`.
///
/// # Errors
///
/// Returns [`Error::Invalid`] if `conf_dir` is missing/not a directory, `node.nt`
/// is absent, or any `.nt` file fails schema validation (`deny_unknown_fields`).
pub fn load_dir_cfg(conf_dir: &Path) -> Result<ConfDirCfg> {
  if !conf_dir.exists() || !conf_dir.is_dir() {
    return Err(Error::Invalid(format!(
      "configuration directory `{}` does not exist or is not a directory",
      conf_dir.display()
    )));
  }
  let node_path = conf_dir.join("node.nt");
  if !node_path.exists() {
    return Err(Error::Invalid(format!(
      "missing required `node.nt` in configuration directory `{}`",
      conf_dir.display()
    )));
  }
  let node: NodeDirCfg = read_nt_file(&node_path, "node.nt")?;
  Ok(ConfDirCfg {
    conf_dir: conf_dir.to_path_buf(),
    node,
    obj: read_optional_nt(&conf_dir.join("obj.nt"), "obj.nt")?,
    pg: read_optional_nt(&conf_dir.join("pg.nt"), "pg.nt")?,
    s3: read_optional_nt(&conf_dir.join("s3.nt"), "s3.nt")?,
    valkey: read_optional_nt(&conf_dir.join("valkey.nt"), "valkey.nt")?,
    mariadb: read_optional_nt(&conf_dir.join("mariadb.nt"), "mariadb.nt")?,
    oracle: read_optional_nt(&conf_dir.join("oracle.nt"), "oracle.nt")?,
    compact: read_optional_nt(&conf_dir.join("compact.nt"), "compact.nt")?,
    worker: read_optional_nt(&conf_dir.join("worker.nt"), "worker.nt")?,
    cron: read_optional_nt(&conf_dir.join("cron.nt"), "cron.nt")?,
    has_dns: conf_dir.join("dns.nt").exists(),
    has_mail: conf_dir.join("mail.nt").exists(),
  })
}

/// Resolves `--conf-dir` / `ANYDB_CONF_DIR` / `/etc/anydb` and builds [`DaemonCfg`].
///
/// # Errors
///
/// Returns configuration, schema, EC/TLS, role-compilation, or listener validation failures.
pub fn load_conf_dir(matches: &ArgMatches) -> Result<DaemonCfg> {
  let cli = text(matches, "conf-dir");
  let env_val = if cli.as_deref().is_some_and(|s| !s.is_empty()) {
    None
  } else {
    env_nonempty("ANYDB_CONF_DIR")?
  };
  let conf_dir = resolve_conf_dir_from(cli.as_deref(), env_val.as_deref());
  build_cfg_from_dir(matches, &conf_dir)
}

/// Loads and validates a multi-file configuration directory against compiled binary features.
///
/// # Errors
///
/// Returns [`Error::Invalid`] or [`Error::Config`] on schema, role, EC, TLS, or port errors.
pub fn build_cfg_from_dir(matches: &ArgMatches, conf_dir: &Path) -> Result<DaemonCfg> {
  build_cfg_from_dir_with_mask(matches, conf_dir, CompiledRoleMask::current())
}

/// Loads and validates a multi-file configuration directory against an explicit role mask.
///
/// # Errors
///
/// Returns an error if an enabled role in `conf_dir` is absent from `mask`, or on
/// invalid schemas, EC specs, TLS inheritance, or conflicting listeners.
pub fn build_cfg_from_dir_with_mask(
  matches: &ArgMatches,
  conf_dir: &Path,
  mask: CompiledRoleMask,
) -> Result<DaemonCfg> {
  let raw = load_dir_cfg(conf_dir)?;
  assemble_dir_cfg(matches, raw, mask)
}

fn read_optional_nt<T: DeserializeOwned>(path: &Path, label: &str) -> Result<Option<T>> {
  if !path.exists() {
    return Ok(None);
  }
  read_nt_file(path, label).map(Some)
}

fn read_nt_file<T: DeserializeOwned>(path: &Path, label: &str) -> Result<T> {
  let text = fs::read_to_string(path).map_err(|err| {
    Error::Invalid(format!(
      "{label}: failed to read `{}`: {err}",
      path.display()
    ))
  })?;
  serde_nt::from_str(&text)
    .map_err(|err| Error::Invalid(format!("{label}: invalid NestedText config: {err}")))
}

fn is_section_enabled(enabled: Option<bool>) -> bool {
  enabled.is_none_or(|flag| flag)
}

fn assemble_dir_cfg(
  matches: &ArgMatches,
  raw: ConfDirCfg,
  mask: CompiledRoleMask,
) -> Result<DaemonCfg> {
  let conf_dir_str = raw.conf_dir.to_string_lossy().into_owned();
  let node_tls = resolve_node_tls(matches, &raw.node)?;
  let node_tls_mode_str = match node_tls.mode {
    hio_conn::TlsMode::Disabled => "disabled",
    hio_conn::TlsMode::Allow => "allow",
    hio_conn::TlsMode::Require => "require",
  };

  let mut enabled_roles = Vec::new();
  let explicit_cli_roles = match text(matches, "roles") {
    Some(csv) => Some(
      split_csv(&csv)
        .map(NodeRole::parse)
        .collect::<Result<Vec<_>>>()?,
    ),
    None => None,
  };

  let sec_on = |opt: Option<bool>, present: bool| present && is_section_enabled(opt);
  let pg_default = sec_on(raw.pg.as_ref().and_then(|c| c.enabled), raw.pg.is_some());
  let vk_default = sec_on(
    raw.valkey.as_ref().and_then(|c| c.enabled),
    raw.valkey.is_some(),
  );
  let ma_default = sec_on(
    raw.mariadb.as_ref().and_then(|c| c.enabled),
    raw.mariadb.is_some(),
  );
  let or_default = sec_on(
    raw.oracle.as_ref().and_then(|c| c.enabled),
    raw.oracle.is_some(),
  );
  let s3_default = sec_on(raw.s3.as_ref().and_then(|c| c.enabled), raw.s3.is_some());
  let pg_enabled = cli_bool(matches, "pg-enabled")?.unwrap_or(pg_default);
  let valkey_enabled = cli_bool(matches, "valkey-enabled")?.unwrap_or(vk_default);
  let mariadb_enabled = cli_bool(matches, "mariadb-enabled")?.unwrap_or(ma_default);
  let oracle_enabled = cli_bool(matches, "oracle-enabled")?.unwrap_or(or_default);
  let obj_enabled = sec_on(raw.obj.as_ref().and_then(|c| c.enabled), raw.obj.is_some());
  let s3_enabled = cli_bool(matches, "s3-enabled")?.unwrap_or(s3_default);
  let compact_enabled = sec_on(
    raw.compact.as_ref().and_then(|c| c.enabled),
    raw.compact.is_some(),
  );
  let worker_enabled = sec_on(
    raw.worker.as_ref().and_then(|c| c.enabled),
    raw.worker.is_some(),
  );
  let cron_enabled = sec_on(
    raw.cron.as_ref().and_then(|c| c.enabled),
    raw.cron.is_some(),
  );
  let dns_enabled = cli_bool(matches, "dns-enabled")?.unwrap_or(raw.has_dns);
  let mail_enabled = cli_bool(matches, "mail-enabled")?.unwrap_or(raw.has_mail);
  let consensus_enabled = raw
    .node
    .consensus_enabled
    .unwrap_or(raw.node.consensus.is_some());
  let kv_enabled = raw
    .node
    .kv_enabled
    .unwrap_or_else(|| mask.kv && explicit_cli_roles.is_none());

  if let Some(cli_roles) = &explicit_cli_roles {
    enabled_roles.extend_from_slice(cli_roles);
  } else {
    if pg_enabled {
      enabled_roles.push(NodeRole::Sql);
    }
    if kv_enabled {
      enabled_roles.push(NodeRole::Kv);
    }
    if obj_enabled {
      enabled_roles.push(NodeRole::Obj);
    }
    if s3_enabled {
      enabled_roles.push(NodeRole::S3);
    }
    if consensus_enabled {
      enabled_roles.push(NodeRole::Consensus);
    }
    if worker_enabled {
      enabled_roles.push(NodeRole::Worker);
    }
    if cron_enabled {
      enabled_roles.push(NodeRole::Cron);
    }
    if compact_enabled {
      enabled_roles.push(NodeRole::Compact);
    }
    if dns_enabled {
      enabled_roles.push(NodeRole::Dns);
    }
    if mail_enabled {
      enabled_roles.push(NodeRole::Mail);
    }
  }

  for role in &enabled_roles {
    if !mask.contains(*role) {
      return Err(Error::Invalid(format!(
        "role `{role}` is enabled in configuration directory `{conf_dir_str}` \
         but is not compiled into this binary"
      )));
    }
  }

  let pg_tls = if pg_enabled {
    let over = raw.pg.as_ref().and_then(|pg| pg.tls.as_ref());
    let has_tls_listen = text(matches, "pg-tls-listen")
      .or_else(|| raw.pg.as_ref().and_then(|pg| pg.tls_listen.clone()))
      .is_some();
    Some(ResolvedTlsCfg::resolve_with(
      &node_tls,
      over,
      has_tls_listen,
      "pg.nt",
    )?)
  } else {
    None
  };
  let valkey_tls = if valkey_enabled {
    let over = raw.valkey.as_ref().and_then(|v| v.tls.as_ref());
    let has_tls_listen = text(matches, "valkey-tls-listen")
      .or_else(|| raw.valkey.as_ref().and_then(|v| v.tls_listen.clone()))
      .is_some();
    Some(ResolvedTlsCfg::resolve_with(
      &node_tls,
      over,
      has_tls_listen,
      "valkey.nt",
    )?)
  } else {
    None
  };
  let mariadb_tls = resolve_proto_tls(
    matches,
    raw.mariadb.as_ref(),
    mariadb_enabled,
    &node_tls,
    "mariadb",
  )?;
  let oracle_tls = resolve_proto_tls(
    matches,
    raw.oracle.as_ref(),
    oracle_enabled,
    &node_tls,
    "oracle",
  )?;

  let (pool_li, mut nvme_li, obj_extra_peers) = if obj_enabled {
    resolve_obj_section(raw.obj.as_ref())?
  } else {
    (Vec::new(), Vec::new(), Vec::new())
  };
  let s3_cfg = if s3_enabled {
    Some(resolve_s3_section(matches, raw.s3.as_ref(), &node_tls)?)
  } else {
    None
  };
  let compact_cfg = if compact_enabled {
    Some(resolve_compact_section(raw.compact.as_ref())?)
  } else {
    None
  };
  let worker_cfg = if worker_enabled {
    resolve_worker_section(raw.worker.as_ref())?
  } else {
    None
  };
  let cron_cfg = if cron_enabled {
    Some(resolve_cron_section(raw.cron.as_ref())?)
  } else {
    None
  };

  let mut obj_peer_li = raw.node.obj_peer_li.unwrap_or_default();
  obj_peer_li.extend(obj_extra_peers);
  if !nvme_li.is_empty() && !pool_li.is_empty() {
    let first = &pool_li[0];
    for disk in &mut nvme_li {
      if disk.ec_k.is_none() && disk.ec_m.is_none() {
        disk.ec_k = Some(first.ec_k);
        disk.ec_m = Some(first.ec_m);
      }
    }
  }

  let consensus = raw.node.consensus.unwrap_or_default();
  if consensus.election_timeout_ms.is_some() {
    return Err(Error::Invalid(String::from(
      "node.nt consensus.election_timeout_ms is not supported by leaderless witness consensus",
    )));
  }
  if consensus.lease_ttl_ms == Some(0) {
    return Err(Error::Invalid(String::from(
      "node.nt consensus.lease_ttl_ms must be greater than zero",
    )));
  }
  if consensus.heartbeat_ms == Some(0) {
    return Err(Error::Invalid(String::from(
      "node.nt consensus.heartbeat_ms must be greater than zero",
    )));
  }
  let mut consensus_peer_li = consensus.consensus_peer_li.unwrap_or_default();
  let seed_li = consensus.seed_li.unwrap_or_default();
  let witness_li = consensus.witness_li.unwrap_or_default();
  for entry in &witness_li {
    if !entry.contains('@') {
      return Err(Error::Invalid(format!(
        "node.nt consensus.witness_li entry `{entry}` must use `node_id@host:port` syntax"
      )));
    }
  }
  if consensus_peer_li.is_empty() {
    consensus_peer_li.clone_from(&witness_li);
  } else if !witness_li.is_empty() && consensus_peer_li != witness_li {
    return Err(Error::Invalid(String::from(
      "node.nt specifies conflicting consensus_peer_li and witness_li",
    )));
  }

  let storage_peers = raw
    .node
    .storage
    .as_ref()
    .and_then(|storage| storage.peer_endpoint_li.clone());
  let explicit_peers = raw.node.peer_endpoint_li.or(storage_peers);
  let peer_endpoint_li = match (explicit_peers, seed_li.is_empty()) {
    (Some(explicit), false) => {
      let joined = seed_li.join(",");
      if explicit != joined {
        return Err(Error::Invalid(String::from(
          "node.nt specifies conflicting peer_endpoint_li and consensus.seed_li",
        )));
      }
      Some(explicit)
    }
    (Some(explicit), true) => Some(explicit),
    (None, false) => Some(seed_li.join(",")),
    (None, true) => None,
  };

  let file = FileCfg {
    data_dir: raw.node.data_dir,
    peer_endpoint_li,
    keyspace_prefix: raw.node.keyspace_prefix,
    node_id: raw.node.node_id,
    worker_core_cnt: raw.node.worker_core_cnt,
    pin_cpu_li: raw.node.pin_cpu_li,
    default_org_timeout: raw.pg.as_ref().and_then(|pg| pg.default_org_timeout),
    tls_mode: Some(String::from(node_tls_mode_str)),
    tls_cert: node_tls
      .cert
      .as_ref()
      .map(|p| p.to_string_lossy().into_owned()),
    tls_key: node_tls
      .key
      .as_ref()
      .map(|p| p.to_string_lossy().into_owned()),
    admin_listen: raw.node.admin_listen,
    uds_dir: raw
      .pg
      .as_ref()
      .and_then(|pg| pg.uds_dir.clone())
      .or(raw.node.uds_dir),
    admin_uds: raw.node.admin_uds,
    node_key: raw.node.node_key,
    conf_dir: Some(conf_dir_str),
    shutdown_grace_ms: raw.node.shutdown_grace_ms,
    pg: Some(EngineFileCfg {
      enabled: Some(pg_enabled),
      plain_listen: raw.pg.as_ref().and_then(|pg| pg.plain_listen.clone()),
      tls_listen: raw.pg.as_ref().and_then(|pg| pg.tls_listen.clone()),
    }),
    mariadb: Some(EngineFileCfg {
      enabled: Some(mariadb_enabled),
      plain_listen: raw
        .mariadb
        .as_ref()
        .and_then(|cfg| cfg.plain_listen.clone()),
      tls_listen: raw.mariadb.as_ref().and_then(|cfg| cfg.tls_listen.clone()),
    }),
    oracle: Some(EngineFileCfg {
      enabled: Some(oracle_enabled),
      plain_listen: raw.oracle.as_ref().and_then(|cfg| cfg.plain_listen.clone()),
      tls_listen: raw.oracle.as_ref().and_then(|cfg| cfg.tls_listen.clone()),
    }),
    valkey: Some(valkey_dir_to_file(raw.valkey.as_ref(), valkey_enabled)),
    storage: raw.node.storage.or_else(|| Some(StorageFileCfg::default())),
    autoid: raw.node.autoid,
    usage: raw.node.usage,
    role_li: Some(
      enabled_roles
        .iter()
        .map(|role| role.as_str().to_owned())
        .collect(),
    ),
    node: Some(NodeFileCfg {
      peer_listen: raw.node.peer_listen,
      s3_listen: s3_cfg
        .as_ref()
        .and_then(|s3| s3.listen)
        .map(|addr| addr.to_string()),
      s3_enabled: Some(s3_enabled),
      dns_enabled: Some(dns_enabled),
      mail_enabled: Some(mail_enabled),
      kv_peer_li: raw.node.kv_peer_li,
      obj_peer_li: (!obj_peer_li.is_empty()).then_some(obj_peer_li),
      consensus_peer_li: (!consensus_peer_li.is_empty()).then_some(consensus_peer_li),
      consensus_learner: consensus.learner,
      shard_count: consensus.shard_count,
      init_shard_li: consensus.init_shard_li,
      nvme_li: (!nvme_li.is_empty()).then_some(nvme_li),
      compact_poll_ms: compact_cfg.as_ref().map(|c| c.poll_ms),
    }),
  };

  let services = ConfDirServicesCfg {
    node_tls,
    pg_tls,
    valkey_tls,
    mariadb_tls,
    oracle_tls,
    pool_li,
    s3: s3_cfg,
    compact: compact_cfg,
    worker: worker_cfg,
    cron: cron_cfg,
    seed_li,
    witness_li,
    lease_ttl_ms: consensus.lease_ttl_ms,
    heartbeat_ms: consensus.heartbeat_ms,
    election_timeout_ms: consensus.election_timeout_ms,
  };

  build_cfg_with_services(matches, file, services)
}

fn cli_bool(matches: &ArgMatches, name: &str) -> Result<Option<bool>> {
  text(matches, name)
    .map(|raw| parse_bool(&raw, name))
    .transpose()
}

fn resolve_node_tls(matches: &ArgMatches, node: &NodeDirCfg) -> Result<ResolvedTlsCfg> {
  let nested = node.tls.as_ref();
  if let (Some(a), Some(b)) = (
    node.tls_mode.as_deref(),
    nested.and_then(|tls| tls.mode.as_deref()),
  ) && !a.eq_ignore_ascii_case(b)
  {
    return Err(Error::Invalid(format!(
      "node.nt specifies conflicting tls_mode `{a}` and tls.mode `{b}`"
    )));
  }
  let mode_str = text(matches, "tls-mode")
    .or_else(|| nested.and_then(|tls| tls.mode.clone()))
    .or_else(|| node.tls_mode.clone());
  let mode = match mode_str.as_deref() {
    Some(raw) => parse_tls_mode(raw)?,
    None => hio_conn::TlsMode::Disabled,
  };
  let cert = text(matches, "tls-cert")
    .or_else(|| nested.and_then(|tls| tls.cert.clone()))
    .or_else(|| node.tls_cert.clone())
    .map(PathBuf::from);
  let key = text(matches, "tls-key")
    .or_else(|| nested.and_then(|tls| tls.key.clone()))
    .or_else(|| node.tls_key.clone())
    .map(PathBuf::from);

  let merged = ResolvedTlsCfg { mode, cert, key };
  ResolvedTlsCfg::resolve_with(&merged, None, false, "node.nt")
}

fn resolve_proto_tls(
  matches: &ArgMatches,
  proto: Option<&ProtocolDirCfg>,
  enabled: bool,
  node_tls: &ResolvedTlsCfg,
  prefix: &str,
) -> Result<Option<ResolvedTlsCfg>> {
  if !enabled {
    return Ok(None);
  }
  let flag = format!("{prefix}-tls-listen");
  let scope = format!("{prefix}.nt");
  let has_tls_listen = text(matches, &flag)
    .or_else(|| proto.and_then(|cfg| cfg.tls_listen.clone()))
    .is_some();
  ResolvedTlsCfg::resolve_with(
    node_tls,
    proto.and_then(|cfg| cfg.tls.as_ref()),
    has_tls_listen,
    &scope,
  )
  .map(Some)
}

type ResolvedObjSection = (Vec<PoolCfg>, Vec<super::NvmeFileCfg>, Vec<String>);

fn resolve_obj_section(obj_opt: Option<&ObjDirCfg>) -> Result<ResolvedObjSection> {
  let Some(obj) = obj_opt else {
    return Ok((Vec::new(), Vec::new(), Vec::new()));
  };
  if obj.pool_li.as_ref().is_some_and(|li| !li.is_empty()) {
    return Err(Error::Invalid(String::from(
      "obj.nt pool_li is not yet supported by node_obj storage pools",
    )));
  }
  let disks = match obj.nvme_li {
    Some(ref list) => list.clone(),
    None => Vec::new(),
  };
  for disk in &disks {
    if disk.path.trim().is_empty() {
      return Err(Error::Invalid(String::from(
        "obj.nt nvme_li entry requires a non-empty path",
      )));
    }
    if let (Some(k), Some(m)) = (disk.ec_k, disk.ec_m) {
      let spec = format!("{k}+{m}");
      let _ = parse_ec_km(&spec, false)?;
    }
  }
  let peers = match obj.obj_peer_li {
    Some(ref list) => list.clone(),
    None => Vec::new(),
  };
  Ok((Vec::new(), disks, peers))
}

fn resolve_s3_section(
  matches: &ArgMatches,
  s3_opt: Option<&S3DirCfg>,
  node_tls: &ResolvedTlsCfg,
) -> Result<S3ModuleCfg> {
  let Some(s3) = s3_opt else {
    let listen = text(matches, "s3-listen")
      .map(|raw| parse_addr(raw, "s3-listen"))
      .transpose()?;
    return Ok(S3ModuleCfg {
      listen,
      tls_listen: None,
      tls: node_tls.clone(),
      region: None,
      virtual_host_domain_li: Vec::new(),
      inline_max_byte: None,
      pack_volume_byte: None,
      storage_class_li: Vec::new(),
    });
  };
  if let (Some(a), Some(b)) = (s3.listen.as_deref(), s3.plain_listen.as_deref())
    && a.trim() != b.trim()
  {
    return Err(Error::Invalid(format!(
      "s3.nt specifies conflicting listen `{a}` and plain_listen `{b}`"
    )));
  }
  for (present, field) in [
    (s3.tls_listen.is_some(), "tls_listen"),
    (s3.tls.is_some(), "tls override"),
    (s3.region.is_some(), "region"),
    (s3.inline_max_byte.is_some(), "inline_max_byte"),
    (s3.pack_volume_byte.is_some(), "pack_volume_byte"),
    (
      s3.storage_class_li
        .as_ref()
        .is_some_and(|li| !li.is_empty()),
      "storage_class_li",
    ),
  ] {
    if present {
      return Err(Error::Invalid(format!(
        "s3.nt {field} is not yet supported by the embedded S3 gateway"
      )));
    }
  }
  let listen: Option<SocketAddr> = match text(matches, "s3-listen")
    .or_else(|| s3.listen.clone())
    .or_else(|| s3.plain_listen.clone())
  {
    Some(raw) => Some(parse_addr(raw, "s3.nt listen")?),
    None => None,
  };
  let domain_li = match s3.virtual_host_domain_li {
    Some(ref list) => list.clone(),
    None => Vec::new(),
  };
  if domain_li.len() > 1 {
    return Err(Error::Invalid(String::from(
      "s3.nt supports at most one virtual_host_domain_li entry",
    )));
  }
  if domain_li.iter().any(|domain| domain.trim().is_empty()) {
    return Err(Error::Invalid(String::from(
      "s3.nt virtual_host_domain_li entries must not be empty",
    )));
  }
  Ok(S3ModuleCfg {
    listen,
    tls_listen: None,
    tls: node_tls.clone(),
    region: None,
    virtual_host_domain_li: domain_li,
    inline_max_byte: None,
    pack_volume_byte: None,
    storage_class_li: Vec::new(),
  })
}

fn resolve_compact_section(compact_opt: Option<&CompactDirCfg>) -> Result<CompactModuleCfg> {
  let Some(cfg) = compact_opt else {
    return Ok(CompactModuleCfg {
      work_dir: None,
      poll_ms: DEFAULT_COMPACT_POLL_MS,
      heartbeat_ms: DEFAULT_COMPACT_HEARTBEAT_MS,
      lease_timeout_ms: DEFAULT_COMPACT_LEASE_TIMEOUT_MS,
      gc_grace_ms: DEFAULT_COMPACT_GC_GRACE_MS,
      max_job_cnt: DEFAULT_COMPACT_MAX_JOB_CNT,
      bottommost_level: DEFAULT_COMPACT_BOTTOMMOST_LEVEL,
    });
  };
  let poll_ms = cfg.poll_ms.unwrap_or(DEFAULT_COMPACT_POLL_MS);
  let heartbeat_ms = cfg.heartbeat_ms.unwrap_or(DEFAULT_COMPACT_HEARTBEAT_MS);
  let lease_timeout_ms = cfg
    .lease_timeout_ms
    .unwrap_or(DEFAULT_COMPACT_LEASE_TIMEOUT_MS);
  let gc_grace_ms = cfg.gc_grace_ms.unwrap_or(DEFAULT_COMPACT_GC_GRACE_MS);
  let max_job_cnt = cfg.max_job_cnt.unwrap_or(DEFAULT_COMPACT_MAX_JOB_CNT);
  let bottommost_level = cfg
    .bottommost_level
    .unwrap_or(DEFAULT_COMPACT_BOTTOMMOST_LEVEL);
  if poll_ms == 0
    || heartbeat_ms == 0
    || gc_grace_ms == 0
    || max_job_cnt == 0
    || bottommost_level == 0
  {
    return Err(Error::Invalid(String::from(
      "compact.nt poll_ms, heartbeat_ms, gc_grace_ms, max_job_cnt, and bottommost_level must be > 0",
    )));
  }
  if lease_timeout_ms <= heartbeat_ms {
    return Err(Error::Invalid(String::from(
      "compact.nt lease_timeout_ms must exceed heartbeat_ms",
    )));
  }
  let work_dir = match cfg.work_dir.as_deref() {
    Some(raw) => {
      let trimmed = raw.trim();
      if trimmed.is_empty() {
        return Err(Error::Invalid(String::from(
          "compact.nt work_dir must not be empty",
        )));
      }
      Some(PathBuf::from(trimmed))
    }
    None => None,
  };
  Ok(CompactModuleCfg {
    work_dir,
    poll_ms,
    heartbeat_ms,
    lease_timeout_ms,
    gc_grace_ms,
    max_job_cnt,
    bottommost_level,
  })
}

fn resolve_worker_section(worker_opt: Option<&WorkerDirCfg>) -> Result<Option<WorkerModuleCfg>> {
  let Some(cfg) = worker_opt else {
    return Ok(None);
  };
  if cfg.max_workers.is_some() || cfg.mem_limit_mb.is_some() || cfg.timeout_ms.is_some() {
    return Err(Error::Invalid(String::from(
      "worker.nt max_workers, mem_limit_mb, and timeout_ms are not yet supported by the embedded workerd runtime",
    )));
  }
  Ok(None)
}

fn resolve_cron_section(cron_opt: Option<&CronDirCfg>) -> Result<CronModuleCfg> {
  let (tick_ms, max_concurrent) = match cron_opt {
    Some(cfg) => (
      cfg.tick_ms.unwrap_or(DEFAULT_CRON_TICK_MS),
      cfg.max_concurrent.unwrap_or(DEFAULT_CRON_MAX_CONCURRENT),
    ),
    None => (DEFAULT_CRON_TICK_MS, DEFAULT_CRON_MAX_CONCURRENT),
  };
  if tick_ms == 0 || max_concurrent == 0 {
    return Err(Error::Invalid(String::from(
      "cron.nt tick_ms and max_concurrent must be > 0",
    )));
  }
  Ok(CronModuleCfg {
    tick_ms,
    max_concurrent,
  })
}

fn valkey_dir_to_file(valkey: Option<&ValkeyDirCfg>, enabled: bool) -> ValkeyFileCfg {
  let Some(v) = valkey else {
    return ValkeyFileCfg {
      enabled: Some(enabled),
      ..ValkeyFileCfg::default()
    };
  };
  ValkeyFileCfg {
    enabled: Some(enabled),
    plain_listen: v.plain_listen.clone(),
    tls_listen: v.tls_listen.clone(),
    inline_value_max_byte: v.inline_value_max_byte,
    gc_batch_size: v.gc_batch_size,
    max_databases: v.max_databases,
    maxmemory: v.maxmemory,
    maxmemory_policy: v.maxmemory_policy.clone(),
    notify_keyspace_events: v.notify_keyspace_events.clone(),
  }
}

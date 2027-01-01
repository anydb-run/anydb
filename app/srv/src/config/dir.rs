//! Multi-file configuration directory loading and role/TLS assembly (`P07`).

#[path = "dir/resolve.rs"]
mod resolve;

use core::result::Result as CoreResult;
use std::{
  ffi::OsString,
  fs,
  io::ErrorKind,
  net::SocketAddr,
  path::{Path, PathBuf},
};

use anydb_runtime_meta::ConfDirSnapshot;
#[cfg(not(feature = "quic-mtls"))]
use anydb_spi_type::NetClass;
use clap_args::clap::{ArgMatches, Command};
pub(in crate::config) use resolve::check_optional_section_text;
pub use resolve::read_optional_nt_text;
use resolve::{
  check_dns_nt_text, check_mail_nt_text, cli_bool, invalid, is_section_enabled, read_optional_nt,
  read_required_nt_file, resolve_compact_section, resolve_cron_section, resolve_node_tls,
  resolve_s3_section, resolve_section_tls, resolve_worker_section, valkey_dir_to_file,
};

use super::{
  DaemonCfg, EngineFileCfg, FileCfg, NodeFileCfg, StorageFileCfg,
  build_cfg_with_services_and_roles,
  cli::{parse_addr, split_csv, text},
  dir_types::{ConfDirCfg, ConfDirServicesCfg, NodeDirCfg},
  env_nonempty, rt_to_invalid,
};
use crate::{
  error::{Error, Result},
  role::{CompiledRoleMask, NodeRole, sql_worker_required},
};

/// Resolves a configuration directory from explicit CLI path, `ANYDB_CONF_DIR` value
/// (surrounding whitespace trimmed), or the built-in `/etc/anydb` fallback (`CLI > ENV > default`).
#[must_use]
pub fn resolve_conf_dir_from(cli: Option<&str>, env_val: Option<&str>) -> PathBuf {
  anydb_runtime_meta::resolve_conf_dir_from(cli, env_val)
}

/// Resolves the active configuration directory using `CLI > ANYDB_CONF_DIR > /etc/anydb`.
///
/// # Errors
///
/// Returns [`Error::Invalid`] if `--conf-dir` is empty or `ANYDB_CONF_DIR` contains invalid UTF-8.
pub fn resolve_conf_dir(matches: &ArgMatches) -> Result<PathBuf> {
  let cli = text(matches, "conf-dir");
  if let Some(raw) = cli.as_deref()
    && raw.trim().is_empty()
  {
    return Err(invalid("--conf-dir must not be empty"));
  }
  let env_val = env_nonempty(anydb_runtime_meta::ENV_CONF_DIR)?;
  Ok(resolve_conf_dir_from(cli.as_deref(), env_val.as_deref()))
}

/// Loads `node.nt` (required) and all optional role `.nt` files from `conf_dir`.
///
/// # Errors
///
/// Returns [`Error::Invalid`] if `conf_dir` is missing/not a directory/unreadable,
/// `node.nt` is absent or unreadable, or any `.nt` file fails schema validation (`deny_unknown_fields`).
pub fn load_dir_cfg(conf_dir: &Path) -> Result<ConfDirCfg> {
  match fs::metadata(conf_dir) {
    Ok(meta) if meta.is_dir() => {}
    Ok(_) => {
      return Err(Error::Invalid(format!(
        "configuration directory `{}` is not a directory",
        conf_dir.display()
      )));
    }
    Err(err) if err.kind() == ErrorKind::NotFound => {
      return Err(Error::Invalid(format!(
        "configuration directory `{}` does not exist",
        conf_dir.display()
      )));
    }
    Err(err) => {
      return Err(Error::Invalid(format!(
        "failed to inspect configuration directory `{}`: {err}",
        conf_dir.display()
      )));
    }
  }
  let node_path = conf_dir.join("node.nt");
  let node: NodeDirCfg = read_required_nt_file(&node_path, conf_dir, "node.nt")?;
  let dns_nt = read_optional_nt_text(&conf_dir.join("dns.nt"), "dns.nt")?;
  let mail_nt = read_optional_nt_text(&conf_dir.join("mail.nt"), "mail.nt")?;
  let has_dns = match dns_nt.as_deref() {
    Some(text) => check_dns_nt_text(text)?,
    None => false,
  };
  let has_mail = match mail_nt.as_deref() {
    Some(text) => check_mail_nt_text(text)?,
    None => false,
  };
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
    has_dns,
    has_mail,
    dns_nt,
    mail_nt,
  })
}

/// Resolves `--conf-dir` / `ANYDB_CONF_DIR` / `/etc/anydb` and builds [`DaemonCfg`].
///
/// # Errors
///
/// Returns configuration, schema, EC/TLS, role-compilation, or listener validation failures.
pub fn load_conf_dir(matches: &ArgMatches) -> Result<DaemonCfg> {
  let conf_dir = resolve_conf_dir(matches)?;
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

pub(crate) fn assemble_dir_cfg(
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
  let (resolved_peer_listen, mut peer_listen_li, advertise_endpoint_li) =
    raw.node.resolve_peer_endpoints().map_err(rt_to_invalid)?;
  #[cfg(not(feature = "quic-mtls"))]
  let peer_mtls = {
    let resolved = raw.node.resolve_peer_mtls(false).map_err(rt_to_invalid)?;
    if resolved.is_some() {
      return Err(invalid(
        "peer mTLS configuration (peer_ca_cert, peer_cert, peer_key) requires the `quic-mtls` feature",
      ));
    }
    if advertise_endpoint_li
      .as_ref()
      .is_some_and(|set| set.iter().any(|ep| ep.net_class == NetClass::Public))
    {
      return Err(invalid(
        "NetClass::Public peer endpoints require the `quic-mtls` feature",
      ));
    }
    resolved
  };
  #[cfg(feature = "quic-mtls")]
  let peer_mtls = raw.node.resolve_peer_mtls(true).map_err(rt_to_invalid)?;
  let node_id = raw.node.parse_node_id_u32().map_err(rt_to_invalid)?;
  if node_id == Some(0) {
    return Err(invalid("node.nt node_id must be greater than zero"));
  }
  if let Some(raw_cli) = text(matches, "peer-listen") {
    let cli_addr = parse_addr(raw_cli, "peer-listen")?;
    if !peer_listen_li.contains(&cli_addr) {
      peer_listen_li.insert(0, cli_addr);
    }
  }

  let mut enabled_roles = Vec::new();
  let explicit_cli_roles = match text(matches, "roles") {
    Some(csv) => Some(
      split_csv(&csv)
        .map(NodeRole::parse)
        .collect::<Result<Vec<_>>>()?,
    ),
    None => None,
  };

  macro_rules! sec_on {
    ($s:expr) => {
      $s.as_ref().is_some_and(|c| is_section_enabled(c.enabled))
    };
  }
  let opt_on =
    |flag: &str, def: bool| -> Result<bool> { Ok(cli_bool(matches, flag)?.unwrap_or(def)) };
  let pg_enabled = opt_on("pg-enabled", sec_on!(raw.pg))?;
  let valkey_enabled = opt_on("valkey-enabled", sec_on!(raw.valkey))?;
  let mariadb_enabled = opt_on("mariadb-enabled", sec_on!(raw.mariadb))?;
  let oracle_enabled = opt_on("oracle-enabled", sec_on!(raw.oracle))?;
  let obj_enabled = sec_on!(raw.obj);
  let s3_enabled = opt_on("s3-enabled", sec_on!(raw.s3))?;
  let compact_enabled = sec_on!(raw.compact);
  let worker_enabled = sec_on!(raw.worker);
  let cron_enabled = sec_on!(raw.cron);
  let dns_enabled = opt_on("dns-enabled", raw.has_dns)?;
  let mail_enabled = opt_on("mail-enabled", raw.has_mail)?;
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
    let sql_listener_enabled = sql_worker_required(pg_enabled, valkey_enabled);
    for (enabled, role) in [
      (sql_listener_enabled, NodeRole::Sql),
      (kv_enabled, NodeRole::Kv),
      (obj_enabled, NodeRole::Obj),
      (s3_enabled, NodeRole::S3),
      (consensus_enabled, NodeRole::Consensus),
      (worker_enabled, NodeRole::Worker),
      (cron_enabled, NodeRole::Cron),
      (compact_enabled, NodeRole::Compact),
      (dns_enabled, NodeRole::Dns),
      (mail_enabled, NodeRole::Mail),
    ] {
      if enabled {
        enabled_roles.push(role);
      }
    }
  }

  for role in &enabled_roles {
    if !mask.contains(*role) {
      return Err(invalid(format!(
        "role `{role}` is enabled in configuration directory `{conf_dir_str}` \
         but is not compiled into this binary"
      )));
    }
  }

  macro_rules! sec_tls {
    ($s:expr, $en:expr, $pfx:expr) => {
      resolve_section_tls(
        matches,
        $s.as_ref().and_then(|c| c.tls.as_ref()),
        $s.as_ref().and_then(|c| c.tls_listen.as_deref()),
        $en,
        &node_tls,
        $pfx,
      )?
    };
  }
  let pg_tls = sec_tls!(raw.pg, pg_enabled, "pg");
  let valkey_tls = sec_tls!(raw.valkey, valkey_enabled, "valkey");
  let mariadb_tls = sec_tls!(raw.mariadb, mariadb_enabled, "mariadb");
  let oracle_tls = sec_tls!(raw.oracle, oracle_enabled, "oracle");

  let (pool_li, mut nvme_li, obj_extra_peers) = if obj_enabled {
    raw.obj.as_ref().map_or_else(
      || Ok((Vec::new(), Vec::new(), Vec::new())),
      |obj| obj.resolve().map_err(rt_to_invalid),
    )?
  } else {
    (Vec::new(), Vec::new(), Vec::new())
  };
  let s3_cfg = s3_enabled
    .then(|| resolve_s3_section(matches, raw.s3.as_ref(), &node_tls))
    .transpose()?;
  let compact_cfg = compact_enabled
    .then(|| resolve_compact_section(raw.compact.as_ref()))
    .transpose()?;
  let worker_cfg = worker_enabled
    .then(|| resolve_worker_section(raw.worker.as_ref()))
    .transpose()?;
  let cron_cfg = cron_enabled
    .then(|| resolve_cron_section(raw.cron.as_ref()))
    .transpose()?;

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
  if consensus.cluster_id == Some(0) {
    return Err(invalid(
      "node.nt consensus.cluster_id must be greater than zero",
    ));
  }
  if consensus.election_timeout_ms.is_some() {
    return Err(invalid(
      "node.nt consensus.election_timeout_ms is not supported by leaderless witness consensus",
    ));
  }
  if consensus.lease_ttl_ms == Some(0) {
    return Err(invalid(
      "node.nt consensus.lease_ttl_ms must be greater than zero",
    ));
  }
  if consensus.heartbeat_ms == Some(0) {
    return Err(invalid(
      "node.nt consensus.heartbeat_ms must be greater than zero",
    ));
  }
  if let (Some(lease_ttl_ms), Some(heartbeat_ms)) = (consensus.lease_ttl_ms, consensus.heartbeat_ms)
    && lease_ttl_ms <= heartbeat_ms
  {
    return Err(invalid(
      "node.nt consensus.lease_ttl_ms must exceed consensus.heartbeat_ms",
    ));
  }
  let seed_li = consensus.seed_li.unwrap_or_default();
  let witness_li = consensus.witness_li.unwrap_or_default();
  for entry in &witness_li {
    let parsed = entry.split_once('@').filter(|(id, addr)| {
      id.trim().parse::<u32>().is_ok_and(|id| id > 0) && addr.trim().parse::<SocketAddr>().is_ok()
    });
    if parsed.is_none() {
      return Err(invalid(format!(
        "node.nt consensus.witness_li entry `{entry}` must use `node_id@host:port` syntax"
      )));
    }
  }
  let consensus_peer_li = match consensus.consensus_peer_li {
    Some(explicit) => {
      if !witness_li.is_empty() && explicit != witness_li {
        return Err(invalid(
          "node.nt specifies conflicting consensus_peer_li and witness_li",
        ));
      }
      explicit
    }
    None => witness_li.clone(),
  };

  let storage_peers = raw
    .node
    .storage
    .as_ref()
    .and_then(|storage| storage.peer_endpoint_li.clone());
  let explicit_peers = match (raw.node.peer_endpoint_li, storage_peers) {
    (Some(top), Some(storage)) => {
      let top_items: Vec<&str> = split_csv(&top).collect();
      let storage_items: Vec<&str> = split_csv(&storage).collect();
      if top_items != storage_items {
        return Err(invalid(
          "node.nt specifies conflicting peer_endpoint_li and storage.peer_endpoint_li",
        ));
      }
      Some(top)
    }
    (Some(top), None) => Some(top),
    (None, Some(storage)) => Some(storage),
    (None, None) => None,
  };
  let peer_endpoint_li = match (explicit_peers, seed_li.is_empty()) {
    (Some(explicit), false) => {
      let joined = seed_li.join(",");
      if explicit != joined {
        return Err(invalid(
          "node.nt specifies conflicting peer_endpoint_li and consensus.seed_li",
        ));
      }
      Some(explicit)
    }
    (Some(explicit), true) => Some(explicit),
    (None, false) => Some(seed_li.join(",")),
    (None, true) => None,
  };

  macro_rules! engine_file {
    ($en:expr, $s:expr) => {
      Some(EngineFileCfg {
        enabled: Some($en),
        plain_listen: $s.as_ref().and_then(|c| c.plain_listen.clone()),
        tls_listen: $s.as_ref().and_then(|c| c.tls_listen.clone()),
      })
    };
  }
  let file = FileCfg {
    data_dir: raw.node.data_dir,
    peer_endpoint_li,
    keyspace_prefix: raw.node.keyspace_prefix,
    node_id,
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
    pg: engine_file!(pg_enabled, raw.pg),
    mariadb: engine_file!(mariadb_enabled, raw.mariadb),
    oracle: engine_file!(oracle_enabled, raw.oracle),
    valkey: Some(valkey_dir_to_file(raw.valkey.as_ref(), valkey_enabled)),
    storage: raw.node.storage.or_else(|| Some(StorageFileCfg::default())),
    autoid: raw.node.autoid,
    usage: raw.node.usage,
    role_li: None,
    node: Some(NodeFileCfg {
      peer_listen: resolved_peer_listen,
      peer_listen_li: (!peer_listen_li.is_empty())
        .then(|| peer_listen_li.iter().map(ToString::to_string).collect()),
      advertise_endpoint_li: raw.node.advertise_endpoint_li.clone(),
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
      cluster_id: consensus.cluster_id,
      consensus_learner: consensus.learner,
      shard_count: consensus.shard_count,
      init_shard_li: consensus.init_shard_li,
      nvme_li: (!nvme_li.is_empty()).then_some(nvme_li),
      compact_poll_ms: compact_cfg.as_ref().map(|c| c.poll_ms),
    }),
    plugin: raw.node.plugin,
  };

  let mut valkey_source_li = Vec::new();
  if let Some(v) = raw.valkey.as_ref() {
    for raw in &v.replica_source_li {
      let invalid = || {
        Error::Invalid(String::from(
          "valkey replica_source_li expects tenant_id@ip:port",
        ))
      };
      let (tenant, addr) = raw.split_once('@').ok_or_else(invalid)?;
      let tenant = tenant.parse::<u64>().map_err(|_| invalid())?;
      let addr = addr.parse::<SocketAddr>().map_err(|_| invalid())?;
      if tenant == 0
        || addr.port() == 0
        || addr.ip().is_unspecified()
        || valkey_source_li.iter().any(|(id, _)| *id == tenant)
      {
        return Err(invalid());
      }
      valkey_source_li.push((tenant, addr));
    }
  }
  let services = ConfDirServicesCfg {
    valkey_source_li,
    peer_mtls,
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
    peer_listen_li,
    advertise_endpoint_li,
    lease_ttl_ms: consensus.lease_ttl_ms,
    heartbeat_ms: consensus.heartbeat_ms,
    dns_nt: raw.dns_nt,
    mail_nt: raw.mail_nt,
    dir_text_snapshot: true,
  };

  build_cfg_with_services_and_roles(matches, file, services, Some(enabled_roles))
}

/// Baseline `--conf-dir` guard enforcing SIGHUP whitelist reload before draining or `reexec`.
#[derive(Debug, Clone)]
pub struct ConfReloadGuard {
  conf_dir: PathBuf,
  arg_li: Vec<OsString>,
  baseline: ConfDirSnapshot,
  mask: CompiledRoleMask,
}

impl ConfReloadGuard {
  /// Captures the baseline snapshot from `conf_dir`.
  ///
  /// # Errors
  ///
  /// Returns an error if `conf_dir` cannot be loaded or fails initial validation.
  pub fn capture(conf_dir: PathBuf, arg_li: Vec<OsString>, mask: CompiledRoleMask) -> Result<Self> {
    let raw = load_dir_cfg(&conf_dir)?;
    Ok(Self {
      conf_dir,
      arg_li,
      baseline: raw.to_reload_snapshot(),
      mask,
    })
  }

  /// Resolves `--conf-dir` / `ANYDB_CONF_DIR` from `arg_li` and captures the baseline guard
  /// when `node.nt` exists (`Ok(None)` only when `node.nt` is genuinely absent).
  ///
  /// # Errors
  ///
  /// Returns an error on invalid `--conf-dir` / `ANYDB_CONF_DIR`, non-`NotFound` metadata
  /// failures, invalid CLI flags, or baseline config load failures.
  pub fn capture_from_args(arg_li: &[OsString], mask: CompiledRoleMask) -> Result<Option<Self>> {
    let conf_dir = resolve_conf_dir_from_args(arg_li)?;
    let node_path = conf_dir.join("node.nt");
    match fs::metadata(&node_path) {
      Ok(_) => {}
      Err(err) if err.kind() == ErrorKind::NotFound => match fs::symlink_metadata(&node_path) {
        Ok(_) => {
          return Err(Error::Invalid(format!(
            "node.nt: failed to read `{}`: dangling symlink",
            node_path.display()
          )));
        }
        Err(sym_err) if sym_err.kind() == ErrorKind::NotFound => {
          if fs::symlink_metadata(&conf_dir).is_ok()
            && fs::metadata(&conf_dir)
              .err()
              .is_some_and(|dir_err| dir_err.kind() == ErrorKind::NotFound)
          {
            return Err(Error::Invalid(format!(
              "configuration directory `{}` is a dangling symlink",
              conf_dir.display()
            )));
          }
          return Ok(None);
        }
        Err(sym_err) => {
          return Err(Error::Invalid(format!(
            "failed to inspect `{}`: {sym_err}",
            node_path.display()
          )));
        }
      },
      Err(err) => {
        return Err(Error::Invalid(format!(
          "failed to inspect `{}`: {err}",
          node_path.display()
        )));
      }
    }
    let mut argv = Vec::with_capacity(arg_li.len() + 1);
    argv.push(OsString::from("anydbd"));
    argv.extend(arg_li.iter().cloned());
    super::configure_cmd(Command::new("anydbd"))
      .try_get_matches_from(argv)
      .map_err(|err| Error::Invalid(err.to_string()))?;
    Self::capture(conf_dir, arg_li.to_vec(), mask).map(Some)
  }

  /// Builds a guard from an explicit baseline snapshot.
  #[must_use]
  pub fn from_snapshot(
    conf_dir: PathBuf,
    arg_li: Vec<OsString>,
    baseline: ConfDirSnapshot,
    mask: CompiledRoleMask,
  ) -> Self {
    Self {
      conf_dir,
      arg_li,
      baseline,
      mask,
    }
  }

  /// Reloads `--conf-dir`, validates schemas/roles/listeners, and rejects immutable structural diffs.
  ///
  /// # Errors
  ///
  /// Returns a diagnostic string when `.nt` parsing, listener checks, or reload policy fail.
  pub fn validate_reload(&self) -> CoreResult<(), String> {
    let mut argv = Vec::with_capacity(self.arg_li.len() + 1);
    argv.push(OsString::from("anydbd"));
    argv.extend(self.arg_li.iter().cloned());
    let matches = super::configure_cmd(Command::new("anydbd"))
      .try_get_matches_from(argv)
      .map_err(|err| err.to_string())?;
    let next_raw = load_dir_cfg(&self.conf_dir).map_err(|err| err.to_string())?;
    let next_snapshot = next_raw.to_reload_snapshot();
    let _ = assemble_dir_cfg(&matches, next_raw, self.mask).map_err(|err| err.to_string())?;
    self
      .baseline
      .validate_reload(&next_snapshot)
      .map_err(|err| err.to_string())
  }
}

/// Resolves `--conf-dir` / `--config-dir` from `arg_li`, `ANYDB_CONF_DIR`, or `/etc/anydb`.
///
/// # Errors
///
/// Returns [`Error::Invalid`] if `--conf-dir` / `--config-dir` has a missing, empty, or
/// non-UTF-8 value, or if `ANYDB_CONF_DIR` contains invalid UTF-8.
pub fn resolve_conf_dir_from_args(arg_li: &[OsString]) -> Result<PathBuf> {
  let mut cli: Option<String> = None;
  let mut iter = arg_li.iter();
  while let Some(arg) = iter.next() {
    let bytes = arg.as_encoded_bytes();
    if bytes.starts_with(b"--conf-dir=") || bytes.starts_with(b"--config-dir=") {
      let raw = arg
        .to_str()
        .ok_or_else(|| invalid("--conf-dir contains invalid UTF-8"))?;
      let val = raw.split_once('=').map_or("", |(_, val)| val);
      if val.trim().is_empty() {
        return Err(invalid("--conf-dir must not be empty"));
      }
      cli = Some(val.to_owned());
      continue;
    }
    if bytes == b"--conf-dir" || bytes == b"--config-dir" {
      let val = iter
        .next()
        .ok_or_else(|| invalid("--conf-dir requires a directory path"))?;
      let val_str = val
        .to_str()
        .ok_or_else(|| invalid("--conf-dir contains invalid UTF-8"))?;
      if val_str.trim().is_empty() {
        return Err(invalid("--conf-dir must not be empty"));
      }
      cli = Some(val_str.to_owned());
    }
  }
  let env_val = env_nonempty(anydb_runtime_meta::ENV_CONF_DIR)?;
  Ok(resolve_conf_dir_from(cli.as_deref(), env_val.as_deref()))
}

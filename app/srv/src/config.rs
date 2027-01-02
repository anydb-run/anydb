//! Command-line grammar and `.nt` configuration resolution.

use core::num::NonZeroUsize;
use std::{
  env::{self, VarError},
  net::SocketAddr,
  path::PathBuf,
  thread,
};

use anydb_base::TimeoutCeiling;
use anydb_runtime_meta::Error as RuntimeMetaError;
use anydb_spi_type::{
  DEFAULT_KEYSPACE, DEFAULT_USAGE_FLUSH_MS, DEFAULT_USAGE_HOURLY_RETENTION_DAY, EngineId,
  NodePluginCfg, PgCryptoCfg, SharedEngineCfg,
};
use clap_args::clap::ArgMatches;
use hio_conn::TlsMode;

use crate::{
  AnyDbConfig,
  error::{Error, Result},
  role::{
    CompiledRoleMask, DEFAULT_COMPACT_POLL_MS, DEFAULT_NVME_IO_BUDGET_COST, DefaultRoleCfg,
    NodeRole, NodeRoleCfg, NvmeDeviceCfg, default_role_li, sql_worker_required,
  },
};

/// Program name passed to `clap`.
const PROJECT: &str = "anydbd";
/// Version reported by `-v`.
pub const VERSION: [u64; 3] = [0, 1, 2];
/// Default keyspace prefix shared by every engine.
const DEFAULT_KEYSPACE_PREFIX: &str = DEFAULT_KEYSPACE;
/// Default directory containing `dns.nt`, `mail.nt`, and service configs.
pub const DEFAULT_CONF_DIR: &str = anydb_runtime_meta::DEFAULT_CONF_DIR;
/// Default admin listener.
const DEFAULT_ADMIN_LISTEN: &str = "127.0.0.1:9100";
/// Default drain grace period.
pub const DEFAULT_SHUTDOWN_GRACE_MS: u64 = 30_000;

/// Derives default worker core count from host parallelism, reserving 1 core when `>= 4` cores.
#[must_use]
pub fn default_worker_core_cnt() -> usize {
  let avail = thread::available_parallelism().map_or(1, NonZeroUsize::get);
  if avail >= 4 {
    avail.saturating_sub(1)
  } else {
    avail.max(1)
  }
}

mod cli;
mod dir;
mod dir_types;
mod file;
mod listener;
pub(crate) use listener::{ensure_plain_peer_mtls_disabled, resolve_endpoint_net_class};
/// Explicit first-use authorization for raw object storage.
pub mod raw_init;

pub use cli::{
  ReplaceMetaReplicaReq, configure_cmd, parse_arg, parse_repair_raw_offline,
  parse_replace_meta_replica,
};
use cli::{
  parse_addr, parse_bool, parse_cpu_li, parse_or, parse_tls_mode, parse_u64, split_csv, text,
};
pub use dir::{
  ConfReloadGuard, build_cfg_from_dir, build_cfg_from_dir_with_mask, load_conf_dir, load_dir_cfg,
  read_optional_nt_text, resolve_conf_dir, resolve_conf_dir_from, resolve_conf_dir_from_args,
};
pub use dir_types::{
  CompactDirCfg, CompactModuleCfg, ConfDirCfg, ConfDirServicesCfg, ConsensusDirCfg, CronDirCfg,
  CronModuleCfg, DEFAULT_EC_MAX_WIDTH, DEFAULT_POOL_STRIPE_BYTE, DEFAULT_POOL_TIER,
  DEFAULT_POOL_WEIGHT, HARD_EC_MAX_WIDTH, NodeDirCfg, ObjDirCfg, OptionalNtText, PgDirCfg, PoolCfg,
  PoolDirCfg, ProtocolDirCfg, ResolvedTlsCfg, S3DirCfg, S3ModuleCfg, S3StorageClassDirCfg,
  TlsSectionCfg, ValkeyDirCfg, WorkerDirCfg, WorkerModuleCfg, parse_ec_km,
};
pub use file::{
  AutoIdFileCfg, EngineFileCfg, FileCfg, NodeFileCfg, NvmeFileCfg, PgCryptoFileCfg, PluginFileCfg,
  StorageFileCfg, UsageFileCfg,
};
pub use listener::engine_cfg_of;
#[cfg(any(feature = "dns", feature = "mail_send"))]
pub(crate) use listener::split_section_enabled;
use listener::{build_engine_li, validate_listener_li};

pub(super) fn rt_to_invalid(err: RuntimeMetaError) -> Error {
  match err {
    RuntimeMetaError::Config(msg) => Error::Invalid(*msg),
    other => Error::Invalid(other.to_string()),
  }
}

pub(super) fn env_nonempty(name: &str) -> Result<Option<String>> {
  match env::var(name) {
    Ok(val) => Ok((!val.trim().is_empty()).then_some(val)),
    Err(VarError::NotPresent) => Ok(None),
    Err(VarError::NotUnicode(_)) => Err(Error::Invalid(format!(
      "environment variable `{name}` contains invalid UTF-8"
    ))),
  }
}

/// Resolved listener configuration of one protocol engine.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EngineCfg {
  /// Protocol engine.
  pub kind: EngineId,
  /// Whether the engine listener is enabled.
  pub enabled: bool,
  /// Plaintext listener address.
  pub plain_listen: SocketAddr,
  /// Dedicated TLS listener address.
  pub tls_listen: Option<SocketAddr>,
}

/// One tenant shared-pool hard byte limit parsed from `ANYDB_TENANT_QUOTAS`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TenantQuotaCfg {
  /// Tenant whose subtree usage is evaluated against the shared pool.
  pub tenant_id: u64,
  /// Hard byte limit; `0` disables enforcement.
  pub hard_byte_limit: u64,
}

/// Parses comma-separated `tenant_id:hard_byte_limit` quota entries strictly.
///
/// An empty or whitespace-only string yields an empty list. Every other input
/// must contain well-formed `u64` pairs with non-zero, unique tenant identifiers.
///
/// # Errors
///
/// Returns an invalid configuration on empty elements, wrong field counts,
/// zero tenant identifiers, duplicate tenant identifiers or non-`u64` values.
pub fn parse_tenant_quota_li(raw: &str) -> Result<Vec<TenantQuotaCfg>> {
  if raw.trim().is_empty() {
    return Ok(Vec::new());
  }
  let mut out = Vec::new();
  for element in raw.split(',') {
    let item = element.trim();
    if item.is_empty() {
      return Err(Error::Invalid(String::from(
        "ANYDB_TENANT_QUOTAS contains an empty element",
      )));
    }
    let Some((tenant_raw, limit_raw)) = item.split_once(':') else {
      return Err(Error::Invalid(format!(
        "invalid tenant quota `{item}`: expected tenant_id:hard_byte_limit"
      )));
    };
    if limit_raw.contains(':') {
      return Err(Error::Invalid(format!(
        "invalid tenant quota `{item}`: expected two fields"
      )));
    }
    let tenant_text = tenant_raw.trim();
    let limit_text = limit_raw.trim();
    if !tenant_text.bytes().all(|byte| byte.is_ascii_digit())
      || !limit_text.bytes().all(|byte| byte.is_ascii_digit())
      || tenant_text.is_empty()
      || limit_text.is_empty()
    {
      return Err(Error::Invalid(format!(
        "invalid tenant quota `{item}`: tenant_id and hard_byte_limit must be unsigned integers"
      )));
    }
    let tenant_id = tenant_text
      .parse::<u64>()
      .map_err(|_| Error::Invalid(format!("invalid tenant id `{tenant_text}`")))?;
    let hard_byte_limit = limit_text
      .parse::<u64>()
      .map_err(|_| Error::Invalid(format!("invalid hard byte limit `{limit_text}`")))?;
    if tenant_id == 0 {
      return Err(Error::Invalid(String::from(
        "tenant quota tenant_id must be greater than zero",
      )));
    }
    if out
      .iter()
      .any(|cfg: &TenantQuotaCfg| cfg.tenant_id == tenant_id)
    {
      return Err(Error::Invalid(format!(
        "duplicate tenant quota for tenant {tenant_id}"
      )));
    }
    out.push(TenantQuotaCfg {
      tenant_id,
      hard_byte_limit,
    });
  }
  Ok(out)
}

/// Fully resolved daemon configuration.
#[derive(Debug, Clone)]
pub struct DaemonCfg {
  /// Embedded engine configuration.
  pub engine: AnyDbConfig,
  /// Per-engine listener configuration in canonical engine order.
  pub engine_li: Vec<EngineCfg>,
  /// Admin listener.
  pub admin_listen: SocketAddr,
  /// Local socket directory.
  pub uds_dir: Option<PathBuf>,
  /// Local 0600 admin UDS socket path (`init` / `recover-root`).
  pub admin_uds: Option<PathBuf>,
  /// Node private key path for `recover-root` HMAC verification.
  pub node_key: Option<PathBuf>,
  /// Unified service configuration directory containing `dns.nt` and `mail.nt`.
  pub conf_dir: PathBuf,
  /// Grace period before a drain aborts sessions.
  pub shutdown_grace_ms: u64,
  /// Multi-role node storage, peer, and protocol settings.
  pub node: NodeRoleCfg,
  /// Additional role-specific configurations loaded from `--conf-dir`.
  pub dir_services: ConfDirServicesCfg,
}

impl DaemonCfg {
  /// Returns whether `dns.nt` was present in the configuration snapshot.
  #[must_use]
  pub fn has_dns_nt(&self) -> bool {
    self
      .dir_services
      .dns_nt_state()
      .is_present(&self.conf_dir.join("dns.nt"))
  }

  /// Returns whether `mail.nt` was present in the configuration snapshot.
  #[must_use]
  pub fn has_mail_nt(&self) -> bool {
    self
      .dir_services
      .mail_nt_state()
      .is_present(&self.conf_dir.join("mail.nt"))
  }

  /// Local socket path used when a Unix listener is enabled.
  #[must_use]
  pub fn uds_path(&self) -> Option<PathBuf> {
    let port = self.engine_cfg(EngineId::PG).map_or_else(
      || EngineId::PG.default_port().unwrap_or(5432),
      |cfg| cfg.plain_listen.port(),
    );
    self
      .uds_dir
      .as_ref()
      .map(|dir| dir.join(format!(".s.PGSQL.{port}")))
  }

  /// Parses the optional `ANYDB_TENANT_QUOTAS` environment entry list.
  ///
  /// # Errors
  ///
  /// Returns invalid UTF-8 or a malformed comma-separated quota list.
  pub fn tenant_quota_li(&self) -> Result<Vec<TenantQuotaCfg>> {
    match env_nonempty("ANYDB_TENANT_QUOTAS")? {
      Some(raw) => parse_tenant_quota_li(&raw),
      None => Ok(Vec::new()),
    }
  }
}

/// Resolves every daemon value using CLI > file > built-in default.
///
/// # Errors
///
/// Returns an invalid listener address, number or TLS mode.
pub fn build_cfg(matches: &ArgMatches, file: FileCfg) -> Result<DaemonCfg> {
  build_cfg_with_services(matches, file, ConfDirServicesCfg::default())
}

pub(super) fn build_cfg_with_services(
  matches: &ArgMatches,
  file: FileCfg,
  dir_services: ConfDirServicesCfg,
) -> Result<DaemonCfg> {
  build_cfg_with_services_and_roles(matches, file, dir_services, None)
}

fn parse_consensus_peer_li(raw_li: Option<Vec<String>>) -> Result<Vec<(u32, SocketAddr)>> {
  raw_li
    .unwrap_or_default()
    .into_iter()
    .map(|entry| {
      let (id_str, addr_str) = entry.split_once('@').ok_or_else(|| {
        Error::Invalid(format!(
          "consensus peer `{entry}` must use `node_id@ip:port` format"
        ))
      })?;
      let peer_id = id_str
        .trim()
        .parse::<u32>()
        .map_err(|_| Error::Invalid(format!("invalid node id `{id_str}` in consensus peer")))?;
      if peer_id == 0 {
        return Err(Error::Invalid(format!(
          "consensus peer `{entry}` must use non-zero node_id"
        )));
      }
      let addr = parse_addr(addr_str.trim().to_owned(), "consensus-peer-li")?;
      Ok((peer_id, addr))
    })
    .collect()
}

/// Builds [`DaemonCfg`] while accepting an already-resolved role list, which keeps
/// `--conf-dir` assembly from round-tripping roles through their string names.
pub(super) fn build_cfg_with_services_and_roles(
  matches: &ArgMatches,
  file: FileCfg,
  mut dir_services: ConfDirServicesCfg,
  dir_role_li: Option<Vec<NodeRole>>,
) -> Result<DaemonCfg> {
  let keyspace = text(matches, "keyspace-prefix")
    .or(file.keyspace_prefix.clone())
    .unwrap_or_else(|| String::from(DEFAULT_KEYSPACE_PREFIX));
  let engine_li = build_engine_li(matches, &file)?;
  let node_id = match text(matches, "node-id") {
    Some(raw) => {
      let id = raw
        .parse::<u32>()
        .map_err(|_| Error::Invalid(format!("invalid value `{raw}` for node-id")))?;
      if id == 0 {
        return Err(Error::Invalid(String::from(
          "node-id must be greater than zero",
        )));
      }
      Some(id)
    }
    None => file.node_id,
  };
  let worker_core_cnt = match text(matches, "worker-core-cnt") {
    Some(raw) => raw
      .parse()
      .map_err(|_| Error::Invalid(format!("invalid worker core count `{raw}`")))?,
    None => file.worker_core_cnt.unwrap_or_else(default_worker_core_cnt),
  };
  let pin_raw = text(matches, "pin-cpu-li").or(file.pin_cpu_li);
  let pin_cpu_li = pin_raw
    .as_deref()
    .map(parse_cpu_li)
    .transpose()?
    .unwrap_or_default();
  let org_timeout_ms = match text(matches, "default-org-timeout") {
    Some(raw) => Some(parse_u64(&raw, "default-org-timeout")?),
    None => file.default_org_timeout,
  };
  let mut default_org_timeout = TimeoutCeiling::default();
  if let Some(ms) = org_timeout_ms {
    default_org_timeout.statement_ms = ms;
  }

  let tls_mode = match text(matches, "tls-mode").or(file.tls_mode) {
    Some(raw) => parse_tls_mode(&raw)?,
    None => TlsMode::Disabled,
  };
  let tls_cert = text(matches, "tls-cert")
    .or(file.tls_cert)
    .map(PathBuf::from);
  let tls_key = text(matches, "tls-key").or(file.tls_key).map(PathBuf::from);

  let storage = file.storage.unwrap_or_default();
  let data_dir = text(matches, "data-dir")
    .or(file.data_dir)
    .or(storage.data_dir)
    .map(PathBuf::from);
  let peer_endpoint_li = text(matches, "peer-endpoint-li")
    .or(file.peer_endpoint_li)
    .or(storage.peer_endpoint_li)
    .map_or_else(Vec::new, |raw| split_csv(&raw).map(str::to_owned).collect());

  let mut engine = AnyDbConfig::default();
  let autoid_file = file.autoid.unwrap_or_default();
  engine.autoid.max_entry = parse_or(matches, "autoid-max-entry", autoid_file.max_entry)?
    .unwrap_or(engine.autoid.max_entry);
  engine.autoid.min_step =
    parse_or(matches, "autoid-min-step", autoid_file.min_step)?.unwrap_or(engine.autoid.min_step);
  engine.autoid.max_step =
    parse_or(matches, "autoid-max-step", autoid_file.max_step)?.unwrap_or(engine.autoid.max_step);
  engine.autoid.max_step_i32 = parse_or(matches, "autoid-max-step-i32", autoid_file.max_step_i32)?
    .unwrap_or(engine.autoid.max_step_i32);
  engine.autoid.ttl_ms =
    parse_or(matches, "autoid-ttl-ms", autoid_file.ttl_ms)?.unwrap_or(engine.autoid.ttl_ms);

  let usage = file.usage.unwrap_or_default();
  if usage.daily_retention_month.is_some() {
    return Err(Error::Invalid(String::from(
      "usage.daily_retention_month is not yet supported by the runtime",
    )));
  }
  let plugin_file = file.plugin.unwrap_or_default();
  let mut pgcrypto_cfg = PgCryptoCfg::default();
  if let Some(pgcrypto) = plugin_file.pgcrypto {
    pgcrypto_cfg.max_bf_round = pgcrypto.max_bf_round.unwrap_or(pgcrypto_cfg.max_bf_round);
    pgcrypto_cfg.max_sha_round = pgcrypto.max_sha_round.unwrap_or(pgcrypto_cfg.max_sha_round);
    pgcrypto_cfg.max_s2k_iter = pgcrypto.max_s2k_iter.unwrap_or(pgcrypto_cfg.max_s2k_iter);
  }
  let plugin = NodePluginCfg {
    pgcrypto: pgcrypto_cfg,
  };
  let shared = SharedEngineCfg {
    data_dir,
    peer_endpoint_li,
    keyspace,
    node_id,
    worker_core_cnt,
    pin_cpu_li,
    tls_cert,
    tls_key,
    usage_flush_interval_ms: usage.flush_interval_ms.unwrap_or(DEFAULT_USAGE_FLUSH_MS),
    usage_hourly_retention_day: usage
      .hourly_retention_day
      .unwrap_or(DEFAULT_USAGE_HOURLY_RETENTION_DAY),
    plugin,
    ..SharedEngineCfg::default()
  };
  engine.shared = shared;
  engine.default_org_timeout = default_org_timeout;
  engine.tls_mode = tls_mode;
  let engine = engine.validate()?.into_inner();
  let admin_listen = parse_addr(
    text(matches, "admin-listen")
      .or(file.admin_listen)
      .unwrap_or_else(|| String::from(DEFAULT_ADMIN_LISTEN)),
    "admin-listen",
  )?;
  let uds_dir = text(matches, "uds-dir").or(file.uds_dir).map(PathBuf::from);
  let admin_uds = text(matches, "admin-uds")
    .or(file.admin_uds)
    .or(env_nonempty("ANYDB_ADMIN_UDS")?)
    .map(PathBuf::from);
  let node_key = text(matches, "node-key")
    .or(file.node_key)
    .or(env_nonempty("ANYDB_NODE_KEY")?)
    .map(PathBuf::from);
  let conf_dir = text(matches, "conf-dir")
    .or(file.conf_dir)
    .or(
      env_nonempty("ANYDB_CONF_DIR")?
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned),
    )
    .map_or_else(|| PathBuf::from(DEFAULT_CONF_DIR), PathBuf::from);
  let shutdown_grace_ms = match text(matches, "shutdown-grace-ms") {
    Some(raw) => parse_u64(&raw, "shutdown-grace-ms")?,
    None => file.shutdown_grace_ms.unwrap_or(DEFAULT_SHUTDOWN_GRACE_MS),
  };
  if let Some(raw) = env_nonempty("ANYDB_TENANT_QUOTAS")? {
    parse_tenant_quota_li(&raw)?;
  }
  let cli_roles = text(matches, "roles");
  let roles_explicit = cli_roles.is_some() || dir_role_li.is_some() || file.role_li.is_some();
  let mut enabled_role_li = match cli_roles {
    Some(raw) => split_csv(&raw)
      .map(NodeRole::parse)
      .collect::<Result<Vec<_>>>()?,
    None => match dir_role_li {
      Some(role_li) => role_li,
      None => file
        .role_li
        .unwrap_or_default()
        .iter()
        .map(|raw| NodeRole::parse(raw))
        .collect::<Result<Vec<_>>>()?,
    },
  };
  let node_file = file.node.unwrap_or_default();
  if node_file.cluster_id == Some(0) {
    return Err(Error::Invalid(String::from(
      "node.cluster_id must be greater than zero",
    )));
  }
  let cluster_id = parse_or(matches, "cluster-id", node_file.cluster_id)?;
  let node_dir = NodeDirCfg {
    peer_listen: node_file.peer_listen,
    peer_listen_li: node_file.peer_listen_li,
    advertise_endpoint_li: node_file.advertise_endpoint_li,
    ..NodeDirCfg::default()
  };
  let (resolved_peer_str, mut resolved_listen_li, resolved_ep_set) =
    node_dir.resolve_peer_endpoints().map_err(rt_to_invalid)?;
  let peer_listen = match text(matches, "peer-listen") {
    Some(raw) => {
      let cli_addr = parse_addr(raw, "peer-listen")?;
      if !resolved_listen_li.contains(&cli_addr) {
        if node_dir.peer_listen_li.is_none() {
          resolved_listen_li = vec![cli_addr];
        } else {
          resolved_listen_li.insert(0, cli_addr);
        }
      }
      Some(cli_addr)
    }
    None => match resolved_peer_str {
      Some(raw) => Some(parse_addr(raw, "peer-listen")?),
      None => None,
    },
  };
  if dir_services.peer_listen_li.is_empty() && !resolved_listen_li.is_empty() {
    dir_services.peer_listen_li = resolved_listen_li;
  }
  if dir_services.advertise_endpoint_li.is_none() {
    dir_services.advertise_endpoint_li = resolved_ep_set;
  }
  let s3_listen = match text(matches, "s3-listen").or(node_file.s3_listen) {
    Some(raw) => Some(parse_addr(raw, "s3-listen")?),
    None => None,
  };
  let s3_enabled = match text(matches, "s3-enabled") {
    Some(raw) => parse_bool(&raw, "s3-enabled")?,
    // `role-s3` remains disabled by default until IF129 catalog/auth readiness is wired.
    None => node_file.s3_enabled.unwrap_or(false),
  };
  let worker_http_listen = match text(matches, "worker-http-listen") {
    Some(raw) => Some(parse_addr(raw, "worker-http-listen")?),
    None => match env_nonempty("ANYDB_WORKER_HTTP_LISTEN")? {
      Some(raw) => Some(parse_addr(raw, "ANYDB_WORKER_HTTP_LISTEN")?),
      None => dir_services
        .worker
        .as_ref()
        .and_then(|worker| worker.listen),
    },
  };
  let dns_enabled = match text(matches, "dns-enabled") {
    Some(raw) => Some(parse_bool(&raw, "dns-enabled")?),
    None => node_file.dns_enabled,
  };
  let mail_enabled = match text(matches, "mail-enabled") {
    Some(raw) => Some(parse_bool(&raw, "mail-enabled")?),
    None => node_file.mail_enabled,
  };
  let kv_peer_li = match text(matches, "kv-peer-li") {
    Some(raw) => split_csv(&raw)
      .map(|s| parse_addr(s.to_owned(), "kv-peer-li"))
      .collect::<Result<Vec<_>>>()?,
    None => node_file
      .kv_peer_li
      .unwrap_or_default()
      .into_iter()
      .map(|s| parse_addr(s, "kv-peer-li"))
      .collect::<Result<Vec<_>>>()?,
  };
  let obj_peer_li = match text(matches, "obj-peer-li") {
    Some(raw) => split_csv(&raw)
      .map(|s| parse_addr(s.to_owned(), "obj-peer-li"))
      .collect::<Result<Vec<_>>>()?,
    None => node_file
      .obj_peer_li
      .unwrap_or_default()
      .into_iter()
      .map(|s| parse_addr(s, "obj-peer-li"))
      .collect::<Result<Vec<_>>>()?,
  };
  let consensus_peer_li = parse_consensus_peer_li(node_file.consensus_peer_li)?;
  let nvme_li: Vec<_> = node_file
    .nvme_li
    .unwrap_or_default()
    .into_iter()
    .map(|item| NvmeDeviceCfg {
      path: PathBuf::from(item.path),
      io_budget_cost: item.io_budget_cost.unwrap_or(DEFAULT_NVME_IO_BUDGET_COST),
      ec_k: item.ec_k.unwrap_or(1),
      ec_m: item.ec_m.unwrap_or(0),
    })
    .collect();
  let raw_init = raw_init::RawInit::from_cli(matches, engine.shared.data_dir.as_deref(), &nvme_li)?;
  if !roles_explicit {
    let pg_listener_enabled = engine_li
      .iter()
      .any(|cfg| cfg.kind == EngineId::PG && cfg.enabled);
    let valkey_listener_enabled = engine_li
      .iter()
      .any(|cfg| cfg.kind == EngineId::VALKEY && cfg.enabled);
    enabled_role_li = default_role_li(DefaultRoleCfg {
      compiled: CompiledRoleMask::current(),
      sql_listener_enabled: sql_worker_required(pg_listener_enabled, valkey_listener_enabled),
      has_data_dir: engine.shared.data_dir.is_some(),
      has_remote_kv: !kv_peer_li.is_empty(),
      has_remote_obj: !obj_peer_li.is_empty(),
      s3_enabled,
      dns_enabled,
      mail_enabled,
    });
  }
  let node = NodeRoleCfg {
    enabled_role_li,
    peer_listen,
    s3_listen,
    s3_enabled,
    worker_http_listen,
    dns_enabled,
    mail_enabled,
    kv_peer_li,
    obj_peer_li,
    consensus_peer_li,
    cluster_id,
    consensus_learner: node_file.consensus_learner.unwrap_or(false),
    shard_count: node_file.shard_count,
    init_shard_li: node_file.init_shard_li,
    nvme_li,
    raw_init,
    compact_poll_ms: node_file.compact_poll_ms.unwrap_or(DEFAULT_COMPACT_POLL_MS),
  };
  let cfg = DaemonCfg {
    engine,
    engine_li,
    admin_listen,
    uds_dir,
    admin_uds,
    node_key,
    conf_dir,
    shutdown_grace_ms,
    node,
    dir_services,
  };
  cfg.validate()?;
  Ok(cfg)
}

impl DaemonCfg {
  /// Validates the listener/TLS combination.
  ///
  /// `build_cfg` runs this after resolution, and a programmatic caller can run
  /// it on a hand-built configuration before boot.
  ///
  /// # Errors
  ///
  /// Returns the first invalid TLS mode or listener conflict.
  pub fn validate(&self) -> Result<()> {
    if self.node.cluster_id == Some(0) {
      return Err(Error::Invalid(String::from(
        "cluster_id must be greater than zero",
      )));
    }
    if self
      .node
      .consensus_peer_li
      .iter()
      .any(|&(peer_id, _)| peer_id == 0)
    {
      return Err(Error::Invalid(String::from(
        "consensus_peer_li node_id must be greater than zero",
      )));
    }
    if let Some(init) = &self.node.raw_init {
      init.validate(self)?;
    }
    validate_listener_li(
      &self.engine_li,
      self.admin_listen,
      &self.engine,
      &self.node,
      &self.dir_services,
    )
  }
}

impl DaemonCfg {
  /// Listener configuration of `kind`.
  #[must_use]
  pub fn engine_cfg(&self, kind: EngineId) -> Option<&EngineCfg> {
    engine_cfg_of(&self.engine_li, kind)
  }
}

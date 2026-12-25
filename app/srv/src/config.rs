//! Command-line grammar and `.nt` configuration resolution.

use core::num::NonZeroUsize;
use std::{
  env::{self, VarError},
  net::SocketAddr,
  path::PathBuf,
  thread,
  time::Duration,
};

use anydb_base::TimeoutCeiling;
use anydb_runtime::{
  AnyDbConfig,
  config::{BackoffCfg, DEFAULT_RESOURCE_GROUP_EXTERNAL, DEFAULT_RESOURCE_GROUP_INTERNAL},
};
use anydb_spi_type::EngineId;
use clap_args::clap::ArgMatches;
use hio_conn::TlsMode;

use crate::{
  error::{Error, Result},
  role::{
    DEFAULT_COMPACT_POLL_MS, DEFAULT_NVME_IO_BUDGET_COST, NodeRole, NodeRoleCfg, NvmeDeviceCfg,
  },
};

/// Program name passed to `clap`.
pub const PROJECT: &str = "anydbd";
/// Version reported by `-v`.
pub const VERSION: [u64; 3] = [0, 1, 0];
/// Default keyspace prefix shared by every engine.
pub const DEFAULT_KEYSPACE_PREFIX: &str = "anydb";
/// Default directory containing `dns.nt`, `mail.nt`, and service configs.
pub const DEFAULT_CONF_DIR: &str = "/etc/anydb";
/// Default admin listener.
pub const DEFAULT_ADMIN_LISTEN: &str = "127.0.0.1:9100";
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
mod notify;

pub use cli::{configure_cmd, parse_arg};
use cli::{
  parse_addr, parse_bool, parse_cpu_li, parse_or, parse_tls_mode, parse_u64, split_csv, text,
};
pub use dir::{
  build_cfg_from_dir, build_cfg_from_dir_with_mask, load_conf_dir, load_dir_cfg, resolve_conf_dir,
  resolve_conf_dir_from,
};
pub use dir_types::{
  CompactDirCfg, CompactModuleCfg, ConfDirCfg, ConfDirServicesCfg, ConsensusDirCfg, CronDirCfg,
  CronModuleCfg, DEFAULT_EC_MAX_WIDTH, DEFAULT_POOL_STRIPE_BYTE, DEFAULT_POOL_TIER,
  DEFAULT_POOL_WEIGHT, HARD_EC_MAX_WIDTH, NodeDirCfg, ObjDirCfg, PgDirCfg, PoolCfg, PoolDirCfg,
  ProtocolDirCfg, ResolvedTlsCfg, S3DirCfg, S3ModuleCfg, S3StorageClassDirCfg, TlsSectionCfg,
  ValkeyDirCfg, WorkerDirCfg, WorkerModuleCfg, parse_ec_km,
};
pub use file::{
  AutoIdFileCfg, EngineFileCfg, FileCfg, NodeFileCfg, NvmeFileCfg, StorageFileCfg, UsageFileCfg,
  ValkeyFileCfg,
};
pub use listener::engine_cfg_of;
use listener::{build_engine_li, validate_listener_li};
use notify::normalize_notify_flags;

pub(super) fn env_nonempty(name: &str) -> Result<Option<String>> {
  match env::var(name) {
    Ok(val) => Ok((!val.trim().is_empty()).then_some(val)),
    Err(VarError::NotPresent) => Ok(None),
    Err(VarError::NotUnicode(_)) => Err(Error::Invalid(format!(
      "environment variable `{name}` contains invalid UTF-8"
    ))),
  }
}

/// Default inline value bound of the Valkey store.
const DEFAULT_INLINE_VALUE_MAX_BYTE: usize = 1024;
/// Default versions reclaimed by one Valkey GC drain.
const DEFAULT_GC_BATCH_SIZE: usize = 256;
/// Default per-org logical memory limit; zero disables the limit.
const DEFAULT_MAXMEMORY: u64 = 0;
/// Default eviction policy when the memory limit is reached.
const DEFAULT_MAXMEMORY_POLICY: &str = "noeviction";
/// Eviction policy names accepted by the Valkey configuration.
const MAXMEMORY_POLICY_LI: [&str; 4] =
  ["noeviction", "volatile-ttl", "volatile-lru", "allkeys-lru"];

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

/// Resolved Valkey-specific store configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValkeyCfg {
  /// Largest value stored inline before it moves to the chunk path.
  pub inline_value_max_byte: usize,
  /// Versions reclaimed by one background GC drain.
  pub gc_batch_size: usize,
  /// Upper bound of the logical database space; zero keeps the sparse `u64` set.
  pub max_databases: u64,
  /// Per-org logical memory limit in bytes; zero disables the limit.
  pub maxmemory: u64,
  /// Eviction policy name applied when the org limit is reached.
  pub maxmemory_policy: String,
  /// Canonical keyspace notification classes delivered through pub/sub.
  pub notify_keyspace_events: String,
}

/// Fully resolved daemon configuration.
#[derive(Debug, Clone)]
pub struct DaemonCfg {
  /// Embedded engine configuration.
  pub engine: AnyDbConfig,
  /// Per-engine listener configuration in canonical engine order.
  pub engine_li: Vec<EngineCfg>,
  /// Valkey store quota and background GC configuration.
  pub valkey: ValkeyCfg,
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
  let keyspace = text(matches, "keyspace-prefix")
    .or(file.keyspace_prefix.clone())
    .unwrap_or_else(|| String::from(DEFAULT_KEYSPACE_PREFIX));
  let engine_li = build_engine_li(matches, &file)?;
  let valkey_section = file.valkey.as_ref();
  let inline_value_max_byte = valkey_section
    .and_then(|section| section.inline_value_max_byte)
    .unwrap_or(DEFAULT_INLINE_VALUE_MAX_BYTE);
  let gc_batch_size = valkey_section
    .and_then(|section| section.gc_batch_size)
    .unwrap_or(DEFAULT_GC_BATCH_SIZE);
  let max_databases = valkey_section
    .and_then(|section| section.max_databases)
    .unwrap_or(0);
  let maxmemory = valkey_section
    .and_then(|section| section.maxmemory)
    .unwrap_or(DEFAULT_MAXMEMORY);
  let maxmemory_policy = valkey_section
    .and_then(|section| section.maxmemory_policy.clone())
    .unwrap_or_else(|| String::from(DEFAULT_MAXMEMORY_POLICY));
  let notify_keyspace_events =
    match valkey_section.and_then(|section| section.notify_keyspace_events.as_deref()) {
      Some(raw) => normalize_notify_flags(raw).ok_or_else(|| {
        Error::Invalid(format!(
          "valkey notify_keyspace_events `{raw}` contains an unknown event class"
        ))
      })?,
      None => String::new(),
    };
  let valkey = ValkeyCfg {
    inline_value_max_byte,
    gc_batch_size,
    max_databases,
    maxmemory,
    maxmemory_policy,
    notify_keyspace_events,
  };
  let node_id = parse_or(matches, "node-id", file.node_id)?;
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

  let base = AnyDbConfig::default();
  let autoid_file = file.autoid.unwrap_or_default();
  let mut autoid = base.autoid;
  autoid.max_entry =
    parse_or(matches, "autoid-max-entry", autoid_file.max_entry)?.unwrap_or(base.autoid.max_entry);
  autoid.min_step =
    parse_or(matches, "autoid-min-step", autoid_file.min_step)?.unwrap_or(base.autoid.min_step);
  autoid.max_step =
    parse_or(matches, "autoid-max-step", autoid_file.max_step)?.unwrap_or(base.autoid.max_step);
  autoid.max_step_i32 = parse_or(matches, "autoid-max-step-i32", autoid_file.max_step_i32)?
    .unwrap_or(base.autoid.max_step_i32);
  autoid.ttl_ms =
    parse_or(matches, "autoid-ttl-ms", autoid_file.ttl_ms)?.unwrap_or(base.autoid.ttl_ms);

  let usage = file.usage.unwrap_or_default();
  let engine = AnyDbConfig {
    data_dir,
    peer_endpoint_li,
    keyspace,
    node_id,
    auto_create_keyspace: match text(matches, "auto-create-keyspace") {
      Some(raw) => parse_bool(&raw, "auto-create-keyspace")?,
      None => file.auto_create_keyspace.unwrap_or(true),
    },
    worker_core_cnt,
    pin_cpu_li,
    default_org_timeout,
    tls_mode,
    tls_cert,
    tls_key,
    autoid,
    enable_rc_check_ts: storage.enable_rc_check_ts.unwrap_or(true),
    resource_group_external: text(matches, "resource-group-external")
      .or(storage.resource_group_external)
      .unwrap_or_else(|| String::from(DEFAULT_RESOURCE_GROUP_EXTERNAL)),
    resource_group_internal: text(matches, "resource-group-internal")
      .or(storage.resource_group_internal)
      .unwrap_or_else(|| String::from(DEFAULT_RESOURCE_GROUP_INTERNAL)),
    backoff_cfg: BackoffCfg {
      base_delay: Duration::from_millis(storage.backoff_base_ms.unwrap_or(2)),
      max_delay: Duration::from_millis(storage.backoff_max_ms.unwrap_or(2_000)),
      max_attempt: storage.backoff_max_attempt.unwrap_or(12),
      jitter_pct: 20,
    },
    usage_flush_interval_ms: usage
      .flush_interval_ms
      .unwrap_or(base.usage_flush_interval_ms),
    usage_hourly_retention_day: usage.hourly_retention_day.unwrap_or(90),
    ..base
  };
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
    .or(env_nonempty("ANYDB_CONF_DIR")?)
    .map_or_else(|| PathBuf::from(DEFAULT_CONF_DIR), PathBuf::from);
  let shutdown_grace_ms = match text(matches, "shutdown-grace-ms") {
    Some(raw) => parse_u64(&raw, "shutdown-grace-ms")?,
    None => file.shutdown_grace_ms.unwrap_or(DEFAULT_SHUTDOWN_GRACE_MS),
  };
  let enabled_role_li = match text(matches, "roles") {
    Some(raw) => split_csv(&raw)
      .map(NodeRole::parse)
      .collect::<Result<Vec<_>>>()?,
    None => file
      .role_li
      .unwrap_or_default()
      .iter()
      .map(|raw| NodeRole::parse(raw))
      .collect::<Result<Vec<_>>>()?,
  };
  let node_file = file.node.unwrap_or_default();
  let peer_listen = match text(matches, "peer-listen").or(node_file.peer_listen) {
    Some(raw) => Some(parse_addr(raw, "peer-listen")?),
    None => None,
  };
  let s3_listen = match text(matches, "s3-listen").or(node_file.s3_listen) {
    Some(raw) => Some(parse_addr(raw, "s3-listen")?),
    None => None,
  };
  let s3_enabled = match text(matches, "s3-enabled") {
    Some(raw) => parse_bool(&raw, "s3-enabled")?,
    // `role-s3` remains disabled by default until IF129 catalog/auth readiness is wired.
    None => node_file.s3_enabled.unwrap_or(false),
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
  let consensus_peer_li = node_file
    .consensus_peer_li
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
      let addr = parse_addr(addr_str.trim().to_owned(), "consensus-peer-li")?;
      Ok((peer_id, addr))
    })
    .collect::<Result<Vec<_>>>()?;
  let nvme_li = node_file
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
  let node = NodeRoleCfg {
    enabled_role_li,
    peer_listen,
    s3_listen,
    s3_enabled,
    dns_enabled,
    mail_enabled,
    kv_peer_li,
    obj_peer_li,
    consensus_peer_li,
    consensus_learner: node_file.consensus_learner.unwrap_or(false),
    shard_count: node_file.shard_count,
    init_shard_li: node_file.init_shard_li,
    nvme_li,
    compact_poll_ms: node_file.compact_poll_ms.unwrap_or(DEFAULT_COMPACT_POLL_MS),
  };
  let cfg = DaemonCfg {
    engine,
    engine_li,
    valkey,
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
  /// Validates the store quotas and the listener/TLS combination.
  ///
  /// `build_cfg` runs this after resolution, and a programmatic caller can run
  /// it on a hand-built configuration before boot.
  ///
  /// # Errors
  ///
  /// Returns the first invalid Valkey bound, TLS mode, or listener conflict.
  pub fn validate(&self) -> Result<()> {
    if self.valkey.inline_value_max_byte == 0 {
      return Err(Error::Invalid(String::from(
        "valkey inline_value_max_byte must be greater than zero",
      )));
    }
    if self.valkey.gc_batch_size == 0 {
      return Err(Error::Invalid(String::from(
        "valkey gc_batch_size must be greater than zero",
      )));
    }
    if !MAXMEMORY_POLICY_LI
      .iter()
      .any(|name| name.eq_ignore_ascii_case(&self.valkey.maxmemory_policy))
    {
      return Err(Error::Invalid(format!(
        "valkey maxmemory_policy `{}` is not supported",
        self.valkey.maxmemory_policy
      )));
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

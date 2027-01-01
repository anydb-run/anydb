//! Node role registry, compile-time capability checks, and startup boundary validation (`P01`).

use core::fmt;
use std::net::SocketAddr;

use anydb_spi_type::EngineId;

use crate::{
  config::{DaemonCfg, raw_init::RawInit},
  error::{Error, Result},
};

mod dir_services;
mod raw_dev;

pub use anydb_runtime_meta::{
  DEFAULT_COMPACT_BOTTOMMOST_LEVEL, DEFAULT_COMPACT_GC_GRACE_MS, DEFAULT_COMPACT_HEARTBEAT_MS,
  DEFAULT_COMPACT_LEASE_TIMEOUT_MS, DEFAULT_COMPACT_MAX_JOB_CNT, DEFAULT_COMPACT_POLL_MS,
};
pub use dir_services::validate_dir_services;
#[cfg(feature = "worker_workerd")]
pub(crate) use dir_services::worker_limits;
#[cfg(feature = "worker_workerd")]
pub(crate) use dir_services::worker_refresh_ms;
pub(crate) use dir_services::{S3UnsupportedFields, reject_unsupported_s3_fields};
pub use raw_dev::{DEFAULT_NVME_IO_BUDGET_COST, NvmeDeviceCfg, RawDevCache};
/// Default standalone cron scheduler tick interval in milliseconds.
pub const DEFAULT_CRON_TICK_MS: u64 = 1000;
/// Default standalone cron concurrent execution ceiling.
pub const DEFAULT_CRON_MAX_CONCURRENT: usize = 16;
/// Default standalone cron tenant discovery refresh upper bound in milliseconds.
pub const DEFAULT_CRON_REFRESH_MS: u64 = 30_000;
/// Default maximum concurrent worker isolates per core.
pub const DEFAULT_WORKER_MAX_WORKERS: usize = 8;
/// Default per-isolate worker memory ceiling in MiB.
pub const DEFAULT_WORKER_MEM_LIMIT_MB: u64 = 64;
/// Default worker invocation execution timeout in milliseconds.
pub const DEFAULT_WORKER_TIMEOUT_MS: u64 = 30_000;
/// Default remote worker tenant scan refresh interval in milliseconds.
pub const DEFAULT_WORKER_REFRESH_MS: u64 = 1_000;

/// Logical node capability/service role selectable via `.nt` or CLI.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum NodeRole {
  /// PostgreSQL wire & SQL query engine (`role-sql`).
  Sql,
  /// Sharded KV LSM engine & internal RPC (`role-kv`).
  Kv,
  /// Local NVMe disk & erasure-coded object pool (`role-obj`).
  Obj,
  /// S3 object gateway (`role-s3`).
  S3,
  /// Embedded witness-group consensus (`role-consensus`).
  Consensus,
  /// Embedded JS worker host/deploy/trigger (`role-worker`).
  Worker,
  /// Distributed cron scheduler (`role-cron`).
  Cron,
  /// Stateless background LSM compactor/GC (`role-compact`).
  Compact,
  /// Authoritative DNS UDP/TCP server (`dns`).
  Dns,
  /// Inbound/outbound SMTP mail service (`mail_send`).
  Mail,
}

impl NodeRole {
  /// Canonical role list in declaration order.
  pub const ALL: [Self; 10] = [
    Self::Sql,
    Self::Kv,
    Self::Obj,
    Self::S3,
    Self::Consensus,
    Self::Worker,
    Self::Cron,
    Self::Compact,
    Self::Dns,
    Self::Mail,
  ];

  /// Canonical role identifier string.
  #[must_use]
  pub const fn as_str(self) -> &'static str {
    match self {
      Self::Sql => "sql",
      Self::Kv => "kv",
      Self::Obj => "obj",
      Self::S3 => "s3",
      Self::Consensus => "consensus",
      Self::Worker => "worker",
      Self::Cron => "cron",
      Self::Compact => "compact",
      Self::Dns => "dns",
      Self::Mail => "mail",
    }
  }

  /// Parses a role name case-insensitively.
  pub fn parse(raw: &str) -> Result<Self> {
    let norm = raw.trim().to_ascii_lowercase();
    match norm.as_str() {
      "sql" | "pg" => Ok(Self::Sql),
      "kv" => Ok(Self::Kv),
      "obj" | "object" => Ok(Self::Obj),
      "s3" => Ok(Self::S3),
      "consensus" | "witness" => Ok(Self::Consensus),
      "worker" => Ok(Self::Worker),
      "cron" => Ok(Self::Cron),
      "compact" | "compactor" => Ok(Self::Compact),
      "dns" => Ok(Self::Dns),
      "mail" | "mail_send" | "smtp" => Ok(Self::Mail),
      _ => Err(Error::Invalid(format!("unknown node role `{raw}`"))),
    }
  }
}

impl fmt::Display for NodeRole {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(self.as_str())
  }
}

/// Compile-time capability bitmask queried once from enabled Cargo features.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CompiledRoleMask {
  /// Compiled with `role-sql`.
  pub sql: bool,
  /// Compiled with `role-kv`.
  pub kv: bool,
  /// Compiled with `role-obj`.
  pub obj: bool,
  /// Compiled with `role-s3`.
  pub s3: bool,
  /// Compiled with `role-consensus`.
  pub consensus: bool,
  /// Compiled with `role-worker`.
  pub worker: bool,
  /// Compiled with `role-cron`.
  pub cron: bool,
  /// Compiled with `role-compact`.
  pub compact: bool,
  /// Compiled with `dns`.
  pub dns: bool,
  /// Compiled with `mail_send`.
  pub mail: bool,
}

impl CompiledRoleMask {
  /// Returns the compiled role capabilities of this binary.
  #[must_use]
  pub const fn current() -> Self {
    Self {
      sql: cfg!(feature = "role-sql"),
      kv: cfg!(feature = "role-kv"),
      obj: cfg!(feature = "role-obj"),
      s3: cfg!(feature = "role-s3"),
      consensus: cfg!(feature = "role-consensus"),
      worker: cfg!(all(feature = "role-worker", feature = "worker_workerd")),
      cron: cfg!(feature = "role-cron"),
      compact: cfg!(feature = "role-compact"),
      dns: cfg!(feature = "dns"),
      mail: cfg!(feature = "mail_send"),
    }
  }

  /// Returns `true` when `role` is compiled into this binary.
  #[must_use]
  pub const fn contains(self, role: NodeRole) -> bool {
    match role {
      NodeRole::Sql => self.sql,
      NodeRole::Kv => self.kv,
      NodeRole::Obj => self.obj,
      NodeRole::S3 => self.s3,
      NodeRole::Consensus => self.consensus,
      NodeRole::Worker => self.worker,
      NodeRole::Cron => self.cron,
      NodeRole::Compact => self.compact,
      NodeRole::Dns => self.dns,
      NodeRole::Mail => self.mail,
    }
  }

  /// Returns whether a protocol [`EngineId`] has its backing feature compiled in.
  #[must_use]
  pub const fn supports_engine(self, engine: EngineId) -> bool {
    if engine.get() == EngineId::PG.get() || engine.get() == EngineId::VALKEY.get() {
      self.sql
    } else if engine.get() == EngineId::DNS.get() {
      self.dns
    } else if engine.get() == EngineId::MAIL.get() {
      self.mail
    } else if engine.get() == EngineId::S3.get() {
      self.s3
    } else {
      true
    }
  }

  /// Lists every role compiled into this binary in canonical order.
  #[must_use]
  pub fn compiled_li(self) -> Vec<NodeRole> {
    NodeRole::ALL
      .into_iter()
      .filter(|role| self.contains(*role))
      .collect()
  }
}

/// Switch flags controlling default role expansion in [`default_role_li`]: the compiled
/// capability mask plus the effective `.nt` and CLI engine, storage and service switches.
#[derive(Debug, Clone, Copy)]
pub struct DefaultRoleCfg {
  pub compiled: CompiledRoleMask,
  pub sql_listener_enabled: bool,
  pub has_data_dir: bool,
  pub has_remote_kv: bool,
  pub has_remote_obj: bool,
  pub s3_enabled: bool,
  pub dns_enabled: Option<bool>,
  pub mail_enabled: Option<bool>,
}

/// Returns whether enabling either the PG or Valkey protocol listener requires the SQL worker core.
#[must_use]
pub const fn sql_worker_required(pg_listener_enabled: bool, valkey_listener_enabled: bool) -> bool {
  pg_listener_enabled || valkey_listener_enabled
}

/// Expands the default role set for a configuration that omitted an explicit role list.
#[must_use]
pub fn default_role_li(cfg: DefaultRoleCfg) -> Vec<NodeRole> {
  let sql = cfg.compiled.sql && cfg.sql_listener_enabled;
  let auto_hyperconverged = sql && !cfg.has_remote_kv && cfg.has_data_dir && cfg.compiled.kv;
  let kv = auto_hyperconverged;
  let obj = auto_hyperconverged && cfg.compiled.obj && !cfg.has_remote_obj;
  let worker = cfg.compiled.worker && (kv || cfg.has_remote_kv) && (obj || cfg.has_remote_obj);
  let s3 = cfg.compiled.s3 && cfg.s3_enabled;
  let dns = cfg.compiled.dns && cfg.dns_enabled == Some(true);
  let mail = cfg.compiled.mail && cfg.mail_enabled == Some(true);
  [
    (sql, NodeRole::Sql),
    (kv, NodeRole::Kv),
    (obj, NodeRole::Obj),
    (s3, NodeRole::S3),
    (worker, NodeRole::Worker),
    (dns, NodeRole::Dns),
    (mail, NodeRole::Mail),
  ]
  .into_iter()
  .filter_map(|(enabled, role)| enabled.then_some(role))
  .collect()
}

/// Multi-role node runtime and peer assembly configuration (`P01` + `P02` + `P03`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeRoleCfg {
  /// Resolved roles; configuration parsing expands defaults before validation.
  pub enabled_role_li: Vec<NodeRole>,
  /// Internal QUIC/RPC listen address for KV, Object, and Witness transport.
  pub peer_listen: Option<SocketAddr>,
  /// HTTP S3 gateway listen address when `NodeRole::S3` is enabled.
  pub s3_listen: Option<SocketAddr>,
  /// Explicit S3 enable toggle.
  pub s3_enabled: bool,
  /// Optional HTTP `fetch` data-plane listen address when `NodeRole::Worker` is enabled.
  pub worker_http_listen: Option<SocketAddr>,
  /// Explicit DNS service enable override (`None` checks `dns.nt` unless role list excludes DNS).
  pub dns_enabled: Option<bool>,
  /// Explicit mail service enable override (`None` checks `mail.nt` unless role list excludes Mail).
  pub mail_enabled: Option<bool>,
  /// Remote KV RPC peer endpoints when local `NodeRole::Kv` is disabled.
  pub kv_peer_li: Vec<SocketAddr>,
  /// Remote Object RPC peer endpoints when local `NodeRole::Obj` is disabled.
  pub obj_peer_li: Vec<SocketAddr>,
  /// Witness cluster member list `(node_id, addr)` for quorum consensus.
  pub consensus_peer_li: Vec<(u32, SocketAddr)>,
  /// Globally unique non-zero consensus cluster identifier.
  pub cluster_id: Option<u64>,
  /// Boot witness node as a non-voting catch-up candidate (`WitnessDriver::open_learner`) for `IF51` reconfig.
  pub consensus_learner: bool,
  /// Optional explicit cluster virtual shard count override (`None` derives deterministically).
  pub shard_count: Option<u32>,
  /// Optional explicit shard IDs hosted by this KV storage node (`None` assigns deterministically).
  pub init_shard_li: Option<Vec<u64>>,
  /// Physical NVMe devices backing local `DiskObjStore` / `PoolCluster`.
  pub nvme_li: Vec<NvmeDeviceCfg>,
  /// CLI-only authorization for the first boot of a blank device group.
  pub raw_init: Option<RawInit>,
  /// Compaction/GC poll interval in milliseconds.
  pub compact_poll_ms: u64,
}

impl Default for NodeRoleCfg {
  fn default() -> Self {
    Self {
      enabled_role_li: Vec::new(),
      peer_listen: None,
      s3_listen: None,
      s3_enabled: false,
      worker_http_listen: None,
      dns_enabled: None,
      mail_enabled: None,
      kv_peer_li: Vec::new(),
      obj_peer_li: Vec::new(),
      consensus_peer_li: Vec::new(),
      cluster_id: None,
      consensus_learner: false,
      shard_count: None,
      init_shard_li: None,
      nvme_li: Vec::new(),
      raw_init: None,
      compact_poll_ms: DEFAULT_COMPACT_POLL_MS,
    }
  }
}

/// Effective validated roles resolved for a concrete daemon startup.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ResolvedRoles {
  /// SQL / PG wire engine active.
  pub sql: bool,
  /// Local KV shard/LSM engine active.
  pub kv: bool,
  /// Local disk/pool object engine active.
  pub obj: bool,
  /// S3 HTTP gateway active.
  pub s3: bool,
  /// Embedded witness consensus active.
  pub consensus: bool,
  /// Embedded JS worker host/dispatcher active.
  pub worker: bool,
  /// Distributed cron scheduler active.
  pub cron: bool,
  /// Background LSM compaction/GC active.
  pub compact: bool,
  /// Authoritative DNS server active.
  pub dns: bool,
  /// SMTP mail server active.
  pub mail: bool,
}

impl ResolvedRoles {
  /// Returns whether any storage engine requiring local disk/data_dir is active.
  #[must_use]
  pub const fn uses_local_disk(self) -> bool {
    self.obj || self.consensus
  }
}

/// Validates node role selection against `compiled`, `module_engines`, and `DaemonCfg` before
/// opening storage, resolving I/O resources, or binding listeners.
///
/// # Errors
///
/// Returns [`Error::Invalid`] if an enabled role is not compiled into this binary, a module
/// registration conflicts with compiled capabilities, required endpoints/paths are missing, or
/// listener ports conflict.
pub fn validate_node_roles(
  cfg: &DaemonCfg,
  compiled: CompiledRoleMask,
  module_engines: &[EngineId],
) -> Result<ResolvedRoles> {
  for &role in &cfg.node.enabled_role_li {
    if !compiled.contains(role) {
      if role == NodeRole::Worker && cfg!(feature = "role-worker") {
        return Err(Error::Invalid(String::from(
          "role `worker` is enabled in configuration but this binary was built without a worker runtime (`worker_workerd`)",
        )));
      }
      return Err(Error::Invalid(format!(
        "role `{role}` is enabled in configuration but this binary was built without its feature"
      )));
    }
  }
  for &engine in module_engines {
    if !compiled.supports_engine(engine) {
      return Err(Error::Invalid(format!(
        "registered module `{}` is not compiled into this binary",
        engine.as_str().map_or("custom", |name| name)
      )));
    }
  }
  let pg_cfg_enabled = cfg
    .engine_cfg(EngineId::PG)
    .is_some_and(|engine| engine.enabled);
  if pg_cfg_enabled && !compiled.sql {
    return Err(Error::Invalid(String::from(
      "pg listener is enabled but this binary was built without role-sql",
    )));
  }
  if cfg.node.s3_enabled && !compiled.s3 {
    return Err(Error::Invalid(String::from(
      "s3 service is enabled but this binary was built without role-s3",
    )));
  }
  if cfg.node.dns_enabled == Some(true) && !compiled.dns {
    return Err(Error::Invalid(String::from(
      "dns service is enabled but this binary was built without the dns feature",
    )));
  }
  if cfg.node.mail_enabled == Some(true) && !compiled.mail {
    return Err(Error::Invalid(String::from(
      "mail service is enabled but this binary was built without the mail_send feature",
    )));
  }

  let has_role = |role: NodeRole| cfg.node.enabled_role_li.contains(&role);
  if cfg.engine_cfg(EngineId::VALKEY).is_some_and(|c| c.enabled)
    && (!compiled.sql || !has_role(NodeRole::Sql))
  {
    return Err(Error::Invalid(String::from(
      "valkey requires the sql worker role",
    )));
  }
  if pg_cfg_enabled && !has_role(NodeRole::Sql) {
    return Err(Error::Invalid(String::from(
      "pg listener is enabled but `sql` is omitted from configured roles",
    )));
  }
  if cfg.node.s3_enabled && !has_role(NodeRole::S3) {
    return Err(Error::Invalid(String::from(
      "s3 is enabled but `s3` is omitted from configured roles",
    )));
  }

  let sql = has_role(NodeRole::Sql);
  let has_remote_obj = !cfg.node.obj_peer_li.is_empty();
  let has_remote_kv = !cfg.node.kv_peer_li.is_empty();
  let kv = has_role(NodeRole::Kv);
  let obj = has_role(NodeRole::Obj);
  let s3 = has_role(NodeRole::S3);
  let consensus = has_role(NodeRole::Consensus);
  let worker = has_role(NodeRole::Worker);
  let cron = has_role(NodeRole::Cron);
  let compact = has_role(NodeRole::Compact);
  let dns = match cfg.node.dns_enabled {
    Some(flag) => flag,
    None => has_role(NodeRole::Dns),
  };
  let mail = match cfg.node.mail_enabled {
    Some(flag) => flag,
    None => has_role(NodeRole::Mail),
  };

  let roles = ResolvedRoles {
    sql,
    kv,
    obj,
    s3,
    consensus,
    worker,
    cron,
    compact,
    dns,
    mail,
  };

  if let Some(init) = &cfg.node.raw_init {
    init.validate_boot(cfg, roles)?;
  }
  let raw_dev_cache = RawDevCache::preload(&cfg.node.nvme_li);
  let has_raw_nvme = cfg
    .node
    .nvme_li
    .iter()
    .any(|nvme| raw_dev_cache.is_raw_dev_path(&nvme.path));
  if roles.obj && cfg.engine.shared.data_dir.is_none() && cfg.node.nvme_li.is_empty() {
    return Err(Error::Invalid(String::from(
      "role-obj requires data_dir or nvme_li storage paths",
    )));
  }
  if roles.obj && cfg.engine.shared.data_dir.is_none() && has_raw_nvme {
    return Err(Error::Invalid(String::from(
      "role-obj raw block nvme_li entries require data_dir for catalog metadata",
    )));
  }
  if cfg.node.nvme_li.len() > usize::from(u16::MAX) {
    return Err(Error::Invalid(String::from(
      "nvme_li drive count exceeds u16::MAX limit",
    )));
  }
  if cfg.node.cluster_id == Some(0) {
    return Err(Error::Invalid(String::from(
      "cluster_id must be greater than zero",
    )));
  }
  if roles.consensus
    && (cfg.engine.shared.data_dir.is_none()
      || (cfg.node.peer_listen.is_none() && cfg.dir_services.peer_listen_li.is_empty()))
  {
    return Err(Error::Invalid(String::from(
      "role-consensus requires data_dir and peer_listen",
    )));
  }
  if roles.consensus && !cfg.node.cluster_id.is_some_and(|id| id != 0) {
    return Err(Error::Invalid(String::from(
      "role-consensus requires non-zero cluster_id",
    )));
  }
  if roles.kv && !roles.obj && !has_remote_obj {
    return Err(Error::Invalid(String::from(
      "role-kv requires either local role-obj or remote obj_peer_li endpoints",
    )));
  }
  if roles.s3
    && cfg.node.s3_listen.is_none()
    && cfg
      .dir_services
      .s3
      .as_ref()
      .and_then(|s3| s3.listen)
      .is_none()
  {
    return Err(Error::Invalid(String::from(
      "role-s3 requires s3_listen address",
    )));
  }
  if roles.s3 && ((!roles.kv && !has_remote_kv) || (!roles.obj && !has_remote_obj)) {
    return Err(Error::Invalid(String::from(
      "role-s3 requires local or remote KV and Object storage backends",
    )));
  }
  if roles.sql && !roles.kv && !has_remote_kv {
    return Err(Error::Invalid(String::from(
      "role-sql requires either local role-kv/data_dir or remote kv_peer_li endpoints",
    )));
  }
  if roles.compact && ((!roles.kv && !has_remote_kv) || (!roles.obj && !has_remote_obj)) {
    return Err(Error::Invalid(String::from(
      "role-compact requires local or remote KV and Object storage backends",
    )));
  }
  if roles.dns && cfg.has_dns_nt() && !roles.kv && !has_remote_kv {
    return Err(Error::Invalid(String::from(
      "dns service requires local role-kv or remote kv_peer_li endpoints",
    )));
  }
  if roles.mail
    && cfg.has_mail_nt()
    && ((!roles.kv && !has_remote_kv) || (!roles.obj && !has_remote_obj))
  {
    return Err(Error::Invalid(String::from(
      "mail service requires local or remote KV and Object storage backends",
    )));
  }
  if roles.cron && !roles.kv && !has_remote_kv {
    return Err(Error::Invalid(String::from(
      "role-cron requires local role-kv or remote kv_peer_li endpoints",
    )));
  }
  if roles.worker && ((!roles.kv && !has_remote_kv) || (!roles.obj && !has_remote_obj)) {
    return Err(Error::Invalid(String::from(
      "role-worker requires local or remote KV and Object storage backends",
    )));
  }

  validate_dir_services(cfg)?;
  Ok(roles)
}

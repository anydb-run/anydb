//! Node role registry, compile-time capability checks, and startup boundary validation (`P01`).

use core::fmt;
use std::{
  collections::BTreeMap,
  fs,
  net::SocketAddr,
  path::{Path, PathBuf},
};

use anydb_spi_type::EngineId;

use crate::{
  config::DaemonCfg,
  error::{Error, Result},
};

/// Default per-device NVMe weighted in-flight I/O cost shared across cores on one disk.
pub const DEFAULT_NVME_IO_BUDGET_COST: u64 = 4096;
/// Default worker compaction/GC poll interval in milliseconds.
pub const DEFAULT_COMPACT_POLL_MS: u64 = 1000;
/// Default worker compaction lease heartbeat cadence in milliseconds.
pub const DEFAULT_COMPACT_HEARTBEAT_MS: u64 = 2000;
/// Default worker compaction lease timeout in milliseconds.
pub const DEFAULT_COMPACT_LEASE_TIMEOUT_MS: u64 = 10_000;
/// Default orphan SST safe-GC grace window in milliseconds.
pub const DEFAULT_COMPACT_GC_GRACE_MS: u64 = 60_000;
/// Default maximum concurrent compaction jobs per worker loop.
pub const DEFAULT_COMPACT_MAX_JOB_CNT: usize = 4;
/// Default bottommost LSM level targeted by compaction worker loops.
pub const DEFAULT_COMPACT_BOTTOMMOST_LEVEL: u8 = 6;
/// Default standalone cron scheduler tick interval in milliseconds.
pub const DEFAULT_CRON_TICK_MS: u64 = 1000;
/// Default standalone cron concurrent execution ceiling.
pub const DEFAULT_CRON_MAX_CONCURRENT: usize = 16;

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
    if engine.get() == EngineId::PG.get() {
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

/// Preloaded immutable raw-device path probe cache populated on the boot thread.
#[derive(Debug, Clone, Default)]
pub struct RawDevCache {
  entry_li: BTreeMap<PathBuf, bool>,
}

impl RawDevCache {
  /// Builds an immutable raw-device cache from `nvme_li` using blocking metadata probes.
  #[must_use]
  pub fn preload(nvme_li: &[NvmeDeviceCfg]) -> Self {
    if nvme_li.is_empty() {
      return Self::default();
    }
    let mut entry_li = BTreeMap::new();
    for nvme in nvme_li {
      if nvme.path.starts_with("/dev/") || entry_li.contains_key(&nvme.path) {
        continue;
      }
      if entry_li.len() >= RAW_DEV_CACHE_CAP {
        break;
      }
      entry_li.insert(nvme.path.clone(), probe_raw_dev_sync(&nvme.path));
    }
    Self { entry_li }
  }

  /// Returns whether `path` is a `/dev/` node or preloaded raw block image without issuing
  /// blocking `std::fs::metadata` inside an active `hio` event loop.
  #[must_use]
  pub fn is_raw_dev_path(&self, path: &Path) -> bool {
    if path.starts_with("/dev/") {
      return true;
    }
    if let Some(&val) = self.entry_li.get(path) {
      return val;
    }
    if hio::try_current_driver().is_some() {
      return false;
    }
    probe_raw_dev_sync(path)
  }
}

const RAW_DEV_CACHE_CAP: usize = 256;

fn probe_raw_dev_sync(path: &Path) -> bool {
  path.starts_with("/dev/") || fs::metadata(path).is_ok_and(|meta| !meta.is_dir())
}

/// Returns `true` when `path` identifies a raw block device or backing image file rather than a directory.
#[must_use]
pub fn is_raw_dev_path(path: &Path) -> bool {
  if path.starts_with("/dev/") {
    return true;
  }
  // Never issue blocking `std::fs::metadata` from inside a per-core `hio` event loop.
  if hio::try_current_driver().is_some() {
    return false;
  }
  probe_raw_dev_sync(path)
}

/// Physical NVMe device capacity specification used for per-device I/O budget sharing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NvmeDeviceCfg {
  /// Mount or device path hosted on this physical NVMe namespace.
  pub path: PathBuf,
  /// Weighted in-flight cost shared across all cores pinning onto this device.
  pub io_budget_cost: u64,
  /// Reed-Solomon data shard count (`K`) for pools formed across local devices.
  pub ec_k: u8,
  /// Reed-Solomon parity shard count (`M`) for pools formed across local devices.
  pub ec_m: u8,
}

impl Default for NvmeDeviceCfg {
  fn default() -> Self {
    Self {
      path: PathBuf::new(),
      io_budget_cost: DEFAULT_NVME_IO_BUDGET_COST,
      ec_k: 1,
      ec_m: 0,
    }
  }
}

/// Multi-role node runtime and peer assembly configuration (`P01` + `P02` + `P03`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeRoleCfg {
  /// Explicitly requested roles; empty implies legacy PG-or-compiled fallback.
  pub enabled_role_li: Vec<NodeRole>,
  /// Internal QUIC/RPC listen address for KV, Object, and Witness transport.
  pub peer_listen: Option<SocketAddr>,
  /// HTTP S3 gateway listen address when `NodeRole::S3` is enabled.
  pub s3_listen: Option<SocketAddr>,
  /// Explicit S3 enable toggle.
  pub s3_enabled: bool,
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
  /// Boot witness node as a non-voting catch-up candidate (`WitnessDriver::open_learner`) for `IF51` reconfig.
  pub consensus_learner: bool,
  /// Optional explicit cluster virtual shard count override (`None` derives deterministically).
  pub shard_count: Option<u32>,
  /// Optional explicit shard IDs hosted by this KV storage node (`None` assigns deterministically).
  pub init_shard_li: Option<Vec<u64>>,
  /// Physical NVMe devices backing local `DiskObjStore` / `PoolCluster`.
  pub nvme_li: Vec<NvmeDeviceCfg>,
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
      dns_enabled: None,
      mail_enabled: None,
      kv_peer_li: Vec::new(),
      obj_peer_li: Vec::new(),
      consensus_peer_li: Vec::new(),
      consensus_learner: false,
      shard_count: None,
      init_shard_li: None,
      nvme_li: Vec::new(),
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

  let explicit = !cfg.node.enabled_role_li.is_empty();
  let has_explicit = |role: NodeRole| cfg.node.enabled_role_li.contains(&role);
  if explicit && pg_cfg_enabled && !has_explicit(NodeRole::Sql) {
    return Err(Error::Invalid(String::from(
      "pg listener is enabled but `sql` is omitted from configured roles",
    )));
  }
  if explicit && cfg.node.s3_enabled && !has_explicit(NodeRole::S3) {
    return Err(Error::Invalid(String::from(
      "s3 is enabled but `s3` is omitted from configured roles",
    )));
  }

  let sql = if explicit {
    has_explicit(NodeRole::Sql)
  } else {
    compiled.sql && (pg_cfg_enabled || module_engines.contains(&EngineId::PG))
  };
  let has_remote_obj = !cfg.node.obj_peer_li.is_empty();
  let has_remote_kv = !cfg.node.kv_peer_li.is_empty();
  let auto_hyperconverged =
    !explicit && sql && !has_remote_kv && cfg.engine.data_dir.is_some() && compiled.kv;
  let kv = if explicit {
    has_explicit(NodeRole::Kv)
  } else {
    auto_hyperconverged
  };
  let obj = if explicit {
    has_explicit(NodeRole::Obj)
  } else {
    auto_hyperconverged && compiled.obj && !has_remote_obj
  };
  let s3 = if explicit {
    has_explicit(NodeRole::S3)
  } else {
    cfg.node.s3_enabled
  };
  let consensus = if explicit {
    has_explicit(NodeRole::Consensus)
  } else {
    false
  };
  let worker = if explicit {
    has_explicit(NodeRole::Worker)
  } else {
    compiled.worker
      && cfg.node.enabled_role_li.is_empty()
      && cfg!(feature = "worker_workerd")
      && (kv || has_remote_kv)
      && (obj || has_remote_obj)
  };
  let cron = if explicit {
    has_explicit(NodeRole::Cron)
  } else {
    false
  };
  let compact = if explicit {
    has_explicit(NodeRole::Compact)
  } else {
    false
  };
  let dns = match cfg.node.dns_enabled {
    Some(flag) => flag,
    None if explicit => has_explicit(NodeRole::Dns),
    None => compiled.dns && module_engines.contains(&EngineId::DNS),
  };
  let mail = match cfg.node.mail_enabled {
    Some(flag) => flag,
    None if explicit => has_explicit(NodeRole::Mail),
    None => compiled.mail && module_engines.contains(&EngineId::MAIL),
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

  let raw_dev_cache = RawDevCache::preload(&cfg.node.nvme_li);
  let has_raw_nvme = cfg
    .node
    .nvme_li
    .iter()
    .any(|nvme| raw_dev_cache.is_raw_dev_path(&nvme.path));
  if roles.obj && cfg.engine.data_dir.is_none() && cfg.node.nvme_li.is_empty() {
    return Err(Error::Invalid(String::from(
      "role-obj requires data_dir or nvme_li storage paths",
    )));
  }
  if roles.obj && cfg.engine.data_dir.is_none() && has_raw_nvme {
    return Err(Error::Invalid(String::from(
      "role-obj raw block nvme_li entries require data_dir for catalog metadata",
    )));
  }
  if cfg.node.nvme_li.len() > usize::from(u16::MAX) {
    return Err(Error::Invalid(String::from(
      "nvme_li drive count exceeds u16::MAX limit",
    )));
  }
  if roles.consensus && (cfg.engine.data_dir.is_none() || cfg.node.peer_listen.is_none()) {
    return Err(Error::Invalid(String::from(
      "role-consensus requires data_dir and peer_listen",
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
  if roles.dns && cfg.conf_dir.join("dns.nt").exists() && !roles.kv && !has_remote_kv {
    return Err(Error::Invalid(String::from(
      "dns service requires local role-kv or remote kv_peer_li endpoints",
    )));
  }
  if explicit
    && roles.mail
    && cfg.conf_dir.join("mail.nt").exists()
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

/// Validates `cfg.dir_services` and related polling intervals, rejecting unimplemented fields
/// instead of silently ignoring them (`SY1_42`).
///
/// # Errors
///
/// Returns [`Error::Invalid`] when an unsupported `dir_services` option is set or when timing
/// or concurrency bounds are invalid.
pub fn validate_dir_services(cfg: &DaemonCfg) -> Result<()> {
  let svc = &cfg.dir_services;
  if !svc.pool_li.is_empty() {
    return Err(Error::Invalid(String::from(
      "obj.nt pool_li is not yet supported by node_obj storage pools",
    )));
  }
  if svc.worker.is_some() {
    return Err(Error::Invalid(String::from(
      "worker.nt max_workers, mem_limit_mb, and timeout_ms are not yet supported by the embedded workerd runtime",
    )));
  }
  if svc.election_timeout_ms.is_some() {
    return Err(Error::Invalid(String::from(
      "consensus.election_timeout_ms is not supported by leaderless witness consensus",
    )));
  }
  if svc.lease_ttl_ms == Some(0) {
    return Err(Error::Invalid(String::from(
      "consensus.lease_ttl_ms must be greater than zero",
    )));
  }
  if svc.heartbeat_ms == Some(0) {
    return Err(Error::Invalid(String::from(
      "consensus.heartbeat_ms must be greater than zero",
    )));
  }
  if let Some(ref s3) = svc.s3 {
    if s3.tls_listen.is_some() {
      return Err(Error::Invalid(String::from(
        "s3.nt tls_listen is not yet supported by the embedded S3 gateway",
      )));
    }
    if s3.tls != svc.node_tls {
      return Err(Error::Invalid(String::from(
        "s3.nt tls override is not yet supported by the embedded S3 gateway",
      )));
    }
    if s3.region.is_some() {
      return Err(Error::Invalid(String::from(
        "s3.nt region is not yet supported by the embedded S3 gateway",
      )));
    }
    if s3.inline_max_byte.is_some() {
      return Err(Error::Invalid(String::from(
        "s3.nt inline_max_byte is not yet supported by the embedded S3 gateway",
      )));
    }
    if s3.pack_volume_byte.is_some() {
      return Err(Error::Invalid(String::from(
        "s3.nt pack_volume_byte is not yet supported by the embedded S3 gateway",
      )));
    }
    if !s3.storage_class_li.is_empty() {
      return Err(Error::Invalid(String::from(
        "s3.nt storage_class_li is not yet supported by the embedded S3 gateway",
      )));
    }
    if s3.virtual_host_domain_li.len() > 1 {
      return Err(Error::Invalid(String::from(
        "s3.nt supports at most one virtual_host_domain_li entry",
      )));
    }
    if s3
      .virtual_host_domain_li
      .iter()
      .any(|domain| domain.trim().is_empty())
    {
      return Err(Error::Invalid(String::from(
        "s3.nt virtual_host_domain_li entries must not be empty",
      )));
    }
  }
  if let Some(ref compact) = svc.compact {
    if compact
      .work_dir
      .as_ref()
      .is_some_and(|p| p.to_string_lossy().trim().is_empty())
    {
      return Err(Error::Invalid(String::from(
        "compact.nt work_dir must not be empty",
      )));
    }
    if compact.poll_ms == 0
      || compact.heartbeat_ms == 0
      || compact.gc_grace_ms == 0
      || compact.max_job_cnt == 0
      || compact.bottommost_level == 0
    {
      return Err(Error::Invalid(String::from(
        "compact.nt poll_ms, heartbeat_ms, gc_grace_ms, max_job_cnt, and bottommost_level must be > 0",
      )));
    }
    if compact.lease_timeout_ms <= compact.heartbeat_ms {
      return Err(Error::Invalid(String::from(
        "compact.nt lease_timeout_ms must exceed heartbeat_ms",
      )));
    }
    if cfg.node.compact_poll_ms != DEFAULT_COMPACT_POLL_MS
      && cfg.node.compact_poll_ms != compact.poll_ms
    {
      return Err(Error::Invalid(String::from(
        "compact.nt poll_ms conflicts with node.compact_poll_ms",
      )));
    }
  } else if cfg.node.compact_poll_ms == 0 {
    return Err(Error::Invalid(String::from(
      "compact_poll_ms must be greater than zero",
    )));
  }
  if let Some(ref cron) = svc.cron
    && (cron.tick_ms == 0 || cron.max_concurrent == 0)
  {
    return Err(Error::Invalid(String::from(
      "cron.nt tick_ms and max_concurrent must be > 0",
    )));
  }
  Ok(())
}

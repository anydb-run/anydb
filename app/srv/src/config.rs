//! Command-line grammar and `.nt` configuration resolution.

use std::{
  fs,
  net::SocketAddr,
  path::{Path, PathBuf},
  time::Duration,
};

use anydb::{
  AnyDbConfig, BackoffCfg, GrpcCompression, GrpcCompressionCfg,
  config::{DEFAULT_PD_ENDPOINT, DEFAULT_RESOURCE_GROUP_EXTERNAL, DEFAULT_RESOURCE_GROUP_INTERNAL},
};
use anydb_base::{EngineKind, KeyspaceId, TimeoutCeiling};
use anydb_net::TlsMode;
use clap_args::clap::ArgMatches;

use crate::error::{Error, Result};

/// Program name passed to `clap`.
pub const PROJECT: &str = "anydbd";
/// Version reported by `-v`.
pub const VERSION: [u64; 3] = [0, 1, 0];
/// Default keyspace prefix shared by every engine.
pub const DEFAULT_KEYSPACE_PREFIX: &str = "anydb";
/// Default admin listener.
pub const DEFAULT_ADMIN_LISTEN: &str = "127.0.0.1:9187";
/// Default drain grace period.
pub const DEFAULT_SHUTDOWN_GRACE_MS: u64 = 30_000;

mod cli;
mod file;
mod listener;
mod notify;

pub use cli::{configure_cmd, parse_arg};
use cli::{
  parse_addr, parse_bool, parse_cpu_li, parse_keyspace_id, parse_or, parse_tls_mode, parse_u64,
  split_csv, text,
};
pub use file::{AutoIdFileCfg, EngineFileCfg, FileCfg, TikvFileCfg, UsageFileCfg, ValkeyFileCfg};
pub use listener::engine_cfg_of;
use listener::{build_engine_li, validate_listener_li};
use notify::normalize_notify_flags;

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
  pub kind: EngineKind,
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
  /// Grace period before a drain aborts sessions.
  pub shutdown_grace_ms: u64,
}

impl DaemonCfg {
  /// Local socket path used when a Unix listener is enabled.
  #[must_use]
  pub fn uds_path(&self) -> Option<PathBuf> {
    let port = self.engine_cfg(EngineKind::Pg).map_or_else(
      || EngineKind::Pg.default_port(),
      |cfg| cfg.plain_listen.port(),
    );
    self
      .uds_dir
      .as_ref()
      .map(|dir| dir.join(format!(".s.PGSQL.{port}")))
  }
}

/// Loads a `.nt` configuration file, or the empty default.
///
/// # Errors
///
/// Returns the file read or NestedText parse failure.
pub fn load_file_cfg(path: Option<&Path>) -> Result<FileCfg> {
  let Some(path) = path else {
    return Ok(FileCfg::default());
  };
  let text = fs::read_to_string(path)?;
  Ok(serde_nt::from_str(&text)?)
}

/// Resolves every daemon value using CLI > file > built-in default.
///
/// # Errors
///
/// Returns an invalid listener address, number or TLS mode.
pub fn build_cfg(matches: &ArgMatches, file: FileCfg) -> Result<DaemonCfg> {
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
  let keyspace_id = match text(matches, "keyspace-id") {
    Some(raw) => Some(parse_keyspace_id(&raw)?),
    None => match file.keyspace_id {
      Some(id) => Some(KeyspaceId::new(id).map_err(|err| Error::Invalid(err.to_string()))?),
      None => None,
    },
  };
  let node_id = parse_or(matches, "node-id", file.node_id)?;
  let worker_core_cnt = match text(matches, "worker-core-cnt") {
    Some(raw) => raw
      .parse()
      .map_err(|_| Error::Invalid(format!("invalid worker core count `{raw}`")))?,
    None => file.worker_core_cnt.unwrap_or(1),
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

  let tikv = file.tikv.unwrap_or_default();
  let pd_raw = text(matches, "pd-endpoint-li")
    .or(tikv.pd_endpoint_li.clone())
    .unwrap_or_else(|| String::from(DEFAULT_PD_ENDPOINT));
  let grpc_mode = match text(matches, "grpc-compression")
    .or(tikv.grpc_compression.clone())
    .as_deref()
  {
    Some("gzip") => GrpcCompression::Gzip,
    Some("none") | None => GrpcCompression::None,
    Some(other) => {
      return Err(Error::Invalid(format!(
        "unknown grpc compression `{other}`"
      )));
    }
  };
  let grpc_compression = GrpcCompressionCfg {
    mode: grpc_mode,
    gzip_level: parse_or(matches, "grpc-gzip-level", tikv.grpc_gzip_level)?.unwrap_or(2),
    compress_min_byte: parse_or(
      matches,
      "grpc-compress-min-byte",
      tikv.grpc_compress_min_byte,
    )?
    .unwrap_or(1024),
    max_decode_byte: parse_or(matches, "grpc-max-decode-byte", tikv.grpc_max_decode_byte)?
      .unwrap_or(64 * 1024 * 1024),
    accept_encoding: true,
  };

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
  let pd_endpoint_li = split_csv(&pd_raw).map(str::to_owned).collect();
  let engine = AnyDbConfig {
    pd_endpoint_li,
    keyspace,
    keyspace_id,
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
    grpc_compression,
    autoid,
    enable_region_bucket: tikv.enable_region_bucket.unwrap_or(true),
    replica_read_busy_threshold_ms: tikv.replica_read_busy_threshold_ms.unwrap_or(100),
    enable_rc_check_ts: tikv.enable_rc_check_ts.unwrap_or(true),
    resource_group_external: text(matches, "resource-group-external")
      .or(tikv.resource_group_external)
      .unwrap_or_else(|| String::from(DEFAULT_RESOURCE_GROUP_EXTERNAL)),
    resource_group_internal: text(matches, "resource-group-internal")
      .or(tikv.resource_group_internal)
      .unwrap_or_else(|| String::from(DEFAULT_RESOURCE_GROUP_INTERNAL)),
    backoff_cfg: BackoffCfg {
      base_delay: Duration::from_millis(tikv.backoff_base_ms.unwrap_or(2)),
      max_delay: Duration::from_millis(tikv.backoff_max_ms.unwrap_or(2_000)),
      max_attempt: tikv.backoff_max_attempt.unwrap_or(12),
      jitter_pct: 20,
    },
    usage_flush_interval_ms: usage
      .flush_interval_ms
      .unwrap_or(base.usage_flush_interval_ms),
    usage_hourly_retention_day: usage.hourly_retention_day.unwrap_or(90),
    usage_daily_retention_month: usage.daily_retention_month.unwrap_or(24),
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
  let shutdown_grace_ms = match text(matches, "shutdown-grace-ms") {
    Some(raw) => parse_u64(&raw, "shutdown-grace-ms")?,
    None => file.shutdown_grace_ms.unwrap_or(DEFAULT_SHUTDOWN_GRACE_MS),
  };
  let cfg = DaemonCfg {
    engine,
    engine_li,
    valkey,
    admin_listen,
    uds_dir,
    shutdown_grace_ms,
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
    validate_listener_li(&self.engine_li, self.admin_listen, &self.engine)
  }
}

impl DaemonCfg {
  /// Listener configuration of `kind`.
  #[must_use]
  pub fn engine_cfg(&self, kind: EngineKind) -> Option<&EngineCfg> {
    engine_cfg_of(&self.engine_li, kind)
  }
}

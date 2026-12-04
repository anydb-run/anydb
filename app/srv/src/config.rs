//! Command-line grammar and `.nt` configuration resolution.

use core::str::FromStr;
use std::{
  fs,
  net::SocketAddr,
  path::{Path, PathBuf},
};

use anydb::{
  AnyDbConfig, BackoffCfg, ColdStoreCfg, GrpcCompression, GrpcCompressionCfg, TlsMode,
  config::AutoIdCfg,
};
use anydb_base::{KeyspaceId, TimeoutCeiling};
use clap_args::clap::{Arg, ArgAction, ArgMatches, Command};
use serde::Deserialize;

use crate::error::{Error, Result};

/// Program name passed to `clap`.
pub const PROJECT: &str = "anydbd";
/// Version reported by `-v`.
pub const VERSION: [u64; 3] = [0, 1, 0];
/// Default PostgreSQL listener.
pub const DEFAULT_PLAIN_LISTEN: &str = "127.0.0.1:5432";
/// Default admin listener.
pub const DEFAULT_ADMIN_LISTEN: &str = "127.0.0.1:9187";
/// Default drain grace period.
pub const DEFAULT_SHUTDOWN_GRACE_MS: u64 = 30_000;

/// Nested `.nt` keys of the TiKV client.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct TikvFileCfg {
  /// Comma separated PD endpoints.
  pub pd_endpoint_li: Option<String>,
  /// `none` or `gzip`.
  pub grpc_compression: Option<String>,
  /// Gzip level.
  pub grpc_gzip_level: Option<u8>,
  /// Minimum body size that is compressed.
  pub grpc_compress_min_byte: Option<usize>,
  /// Largest decoded response body.
  pub grpc_max_decode_byte: Option<usize>,
  /// Whether region buckets may split a scan.
  pub enable_region_buckets: Option<bool>,
  /// Busy threshold for replica reads.
  pub replica_read_busy_threshold_ms: Option<u64>,
  /// Whether a read check timestamp is sent.
  pub enable_rc_check_ts: Option<bool>,
  /// External resource group.
  pub resource_group_external: Option<String>,
  /// Internal resource group.
  pub resource_group_internal: Option<String>,
  /// First retry backoff.
  pub backoff_base_ms: Option<u64>,
  /// Maximum retry backoff.
  pub backoff_max_ms: Option<u64>,
  /// Retry attempts.
  pub backoff_max_attempt: Option<u32>,
}

/// Nested `.nt` keys of the auto-increment cache.
///
/// The Rust field is singular; `max_entries` is accepted as an alias so an
/// operator can use either spelling in the file.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct AutoIdFileCfg {
  /// Hard upper bound on resident windows.
  #[serde(alias = "max_entries")]
  pub max_entry: Option<usize>,
  /// First prefetch step.
  pub min_step: Option<u64>,
  /// Largest 64-bit step.
  pub max_step: Option<u64>,
  /// Largest 32-bit step.
  pub max_step_i32: Option<u64>,
  /// Cache and ramp-up window.
  pub ttl_ms: Option<u64>,
}

/// Nested `.nt` keys of usage flushing.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct UsageFileCfg {
  /// Milliseconds between flushes.
  pub flush_interval_ms: Option<u64>,
  /// Hourly retention in days.
  pub hourly_retention_day: Option<u32>,
  /// Daily retention in months.
  pub daily_retention_month: Option<u32>,
}

/// Nested `.nt` cold-store placeholder.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct ColdStoreFileCfg {
  /// Object-store endpoint.
  pub endpoint: Option<String>,
  /// Bucket name.
  pub bucket: Option<String>,
  /// Key prefix.
  pub prefix: Option<String>,
  /// Local manifest cache.
  pub cache_dir: Option<String>,
}

/// Whole `.nt` configuration file.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct FileCfg {
  /// API v2 keyspace name.
  pub keyspace: Option<String>,
  /// Explicit 24-bit keyspace identifier.
  pub keyspace_id: Option<u32>,
  /// Create the keyspace through PD when it is missing.
  pub auto_create_keyspace: Option<bool>,
  /// SQL worker cores.
  pub worker_core_cnt: Option<usize>,
  /// Comma separated CPU ids.
  pub pin_cpu_li: Option<String>,
  /// Creation-time tenant timeout template in milliseconds.
  pub default_tenant_timeout: Option<u64>,
  /// `disabled`, `allow` or `require`.
  pub tls_mode: Option<String>,
  /// Server certificate.
  pub tls_cert: Option<String>,
  /// Server key.
  pub tls_key: Option<String>,
  /// Plaintext PostgreSQL listener.
  pub plain_listen: Option<String>,
  /// Dedicated TLS listener.
  pub tls_listen: Option<String>,
  /// Admin listener.
  pub admin_listen: Option<String>,
  /// PostgreSQL port used by the Unix socket name.
  pub pg_port: Option<u16>,
  /// Directory of the local PostgreSQL socket.
  pub uds_dir: Option<String>,
  /// Drain grace period in milliseconds.
  pub shutdown_grace_ms: Option<u64>,
  /// TiKV client section.
  pub tikv: Option<TikvFileCfg>,
  /// Auto-increment section.
  pub autoid: Option<AutoIdFileCfg>,
  /// Usage flushing section.
  pub usage: Option<UsageFileCfg>,
  /// Cold-store section.
  pub cold_store: Option<ColdStoreFileCfg>,
}

/// Fully resolved daemon configuration.
#[derive(Debug, Clone)]
pub struct DaemonCfg {
  /// Embedded engine configuration.
  pub engine: AnyDbConfig,
  /// Plaintext PostgreSQL listener.
  pub plain_listen: SocketAddr,
  /// Dedicated TLS listener.
  pub tls_listen: Option<SocketAddr>,
  /// Admin listener.
  pub admin_listen: SocketAddr,
  /// Local socket directory.
  pub uds_dir: Option<PathBuf>,
  /// PostgreSQL port used by the local socket name.
  pub pg_port: u16,
  /// Grace period before a drain aborts sessions.
  pub shutdown_grace_ms: u64,
}

/// Parses the process arguments, returning `None` after help or version.
pub fn parse_arg() -> Option<ArgMatches> {
  clap_args::parse(PROJECT, VERSION, configure_cmd)
}

/// Builds the complete daemon command tree.
pub fn configure_cmd(cmd: Command) -> Command {
  cmd
    .about("anydb per-core shared-nothing server daemon")
    .args([
      text_arg("config", "load a .nt configuration file"),
      text_arg("keyspace", "API v2 keyspace name"),
      text_arg("keyspace-id", "explicit 24-bit keyspace identifier"),
      text_arg(
        "auto-create-keyspace",
        "create the keyspace through PD when absent (true or false)",
      ),
      text_arg("worker-core-cnt", "number of SQL worker cores"),
      text_arg("pin-cpu-li", "comma separated CPU ids"),
      text_arg(
        "default-tenant-timeout",
        "creation-time tenant timeout template in milliseconds (0 = unlimited)",
      ),
      text_arg("tls-mode", "disabled, allow or require"),
      text_arg("tls-cert", "server certificate path"),
      text_arg("tls-key", "server private key path"),
      text_arg("plain-listen", "plaintext PostgreSQL listener address"),
      text_arg("tls-listen", "dedicated TLS listener address"),
      text_arg("admin-listen", "admin HTTP listener address"),
      text_arg("pg-port", "PostgreSQL port of the local socket name"),
      text_arg("uds-dir", "directory of the local PostgreSQL socket"),
      text_arg("shutdown-grace-ms", "drain grace period in milliseconds"),
      text_arg("grpc-compression", "none or gzip"),
      text_arg("grpc-gzip-level", "gzip level"),
      text_arg("grpc-compress-min-byte", "minimum compressed body size"),
      text_arg("grpc-max-decode-byte", "largest decoded response body"),
      text_arg("autoid-max-entries", "resident auto-increment windows"),
      text_arg("autoid-min-step", "first auto-increment step"),
      text_arg("autoid-max-step", "largest 64-bit auto-increment step"),
      text_arg("autoid-max-step-i32", "largest 32-bit auto-increment step"),
      text_arg("autoid-ttl-ms", "auto-increment window lifetime"),
      text_arg("pd-endpoint-li", "comma separated PD endpoints"),
      flag_arg("mock", "run the deterministic in-process cluster"),
    ])
}

/// Builds one value-taking argument.
fn text_arg(name: &'static str, help: &'static str) -> Arg {
  Arg::new(name).long(name).num_args(1).help(help)
}

/// Builds one boolean switch.
fn flag_arg(name: &'static str, help: &'static str) -> Arg {
  Arg::new(name)
    .long(name)
    .action(ArgAction::SetTrue)
    .help(help)
}

impl DaemonCfg {
  /// Local socket path used when a Unix listener is enabled.
  #[must_use]
  pub fn uds_path(&self) -> Option<PathBuf> {
    self
      .uds_dir
      .as_ref()
      .map(|dir| dir.join(format!(".s.PGSQL.{}", self.pg_port)))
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
  let keyspace = text(matches, "keyspace")
    .or(file.keyspace)
    .unwrap_or_else(|| String::from("anydb"));
  let keyspace_id = match text(matches, "keyspace-id") {
    Some(raw) => Some(parse_keyspace_id(&raw)?),
    None => match file.keyspace_id {
      Some(id) => Some(KeyspaceId::new(id).map_err(|err| Error::Invalid(err.to_string()))?),
      None => None,
    },
  };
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
  let tenant_timeout_ms = match text(matches, "default-tenant-timeout") {
    Some(raw) => Some(parse_u64(&raw, "default-tenant-timeout")?),
    None => file.default_tenant_timeout,
  };
  let mut default_tenant_timeout = TimeoutCeiling::default();
  if let Some(ms) = tenant_timeout_ms {
    default_tenant_timeout.statement_ms = ms;
  }

  // An explicitly selected mode is authoritative, including
  // `--tls-mode disabled` next to a certificate pair.
  let explicit_tls_mode = match text(matches, "tls-mode").or(file.tls_mode) {
    Some(raw) => Some(parse_tls_mode(&raw)?),
    None => None,
  };
  let tls_mode = explicit_tls_mode.unwrap_or(TlsMode::Disabled);
  let tls_cert = text(matches, "tls-cert")
    .or(file.tls_cert)
    .map(PathBuf::from);
  let tls_key = text(matches, "tls-key").or(file.tls_key).map(PathBuf::from);

  let tikv = file.tikv.unwrap_or_default();
  let mut pd_raw = text(matches, "pd-endpoint-li")
    .or(tikv.pd_endpoint_li.clone())
    .unwrap_or_default();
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

  let autoid_file = file.autoid.unwrap_or_default();
  let autoid = AutoIdCfg {
    max_entry: parse_or(matches, "autoid-max-entries", autoid_file.max_entry)?
      .unwrap_or(AutoIdCfg::default().max_entry),
    min_step: parse_or(matches, "autoid-min-step", autoid_file.min_step)?
      .unwrap_or(AutoIdCfg::default().min_step),
    max_step: parse_or(matches, "autoid-max-step", autoid_file.max_step)?
      .unwrap_or(AutoIdCfg::default().max_step),
    max_step_i32: parse_or(matches, "autoid-max-step-i32", autoid_file.max_step_i32)?
      .unwrap_or(AutoIdCfg::default().max_step_i32),
    ttl_ms: parse_or(matches, "autoid-ttl-ms", autoid_file.ttl_ms)?
      .unwrap_or(AutoIdCfg::default().ttl_ms),
  };

  let usage = file.usage.unwrap_or_default();
  if matches.get_flag("mock") {
    pd_raw.clear();
  }
  let pd_endpoint_li = split_csv(&pd_raw).into_iter().map(str::to_owned).collect();
  let engine = AnyDbConfig {
    pd_endpoint_li,
    keyspace,
    keyspace_id,
    auto_create_keyspace: match text(matches, "auto-create-keyspace") {
      Some(raw) => parse_bool(&raw, "auto-create-keyspace")?,
      None => file.auto_create_keyspace.unwrap_or(true),
    },
    worker_core_cnt,
    pin_cpu_li,
    default_tenant_timeout,
    tls_mode,
    tls_mode_explicit: explicit_tls_mode.is_some(),
    tls_cert,
    tls_key,
    grpc_compression,
    autoid,
    enable_region_buckets: tikv.enable_region_buckets.unwrap_or(true),
    replica_read_busy_threshold_ms: tikv.replica_read_busy_threshold_ms.unwrap_or(100),
    enable_rc_check_ts: tikv.enable_rc_check_ts.unwrap_or(true),
    resource_group_external: tikv
      .resource_group_external
      .unwrap_or_else(|| String::from("anydb_external")),
    resource_group_internal: tikv
      .resource_group_internal
      .unwrap_or_else(|| String::from("anydb_internal")),
    backoff_cfg: BackoffCfg {
      base_ms: tikv.backoff_base_ms.unwrap_or(2),
      max_ms: tikv.backoff_max_ms.unwrap_or(2_000),
      max_attempt: tikv.backoff_max_attempt.unwrap_or(12),
    },
    usage_flush_interval_ms: usage.flush_interval_ms.unwrap_or(1_000),
    usage_hourly_retention_day: usage.hourly_retention_day.unwrap_or(90),
    usage_daily_retention_month: usage.daily_retention_month.unwrap_or(24),
    cold_store: file.cold_store.map(|cold| ColdStoreCfg {
      endpoint: cold.endpoint.unwrap_or_default(),
      bucket: cold.bucket.unwrap_or_default(),
      prefix: cold.prefix.unwrap_or_default(),
      cache_dir: cold.cache_dir.map(PathBuf::from),
    }),
    ..AnyDbConfig::default()
  };
  let engine = engine.validate()?;

  let plain_listen = parse_addr(
    text(matches, "plain-listen")
      .or(file.plain_listen)
      .unwrap_or_else(|| String::from(DEFAULT_PLAIN_LISTEN)),
    "plain-listen",
  )?;
  let tls_listen = match text(matches, "tls-listen").or(file.tls_listen) {
    Some(raw) => Some(parse_addr(raw, "tls-listen")?),
    None => None,
  };
  let admin_listen = parse_addr(
    text(matches, "admin-listen")
      .or(file.admin_listen)
      .unwrap_or_else(|| String::from(DEFAULT_ADMIN_LISTEN)),
    "admin-listen",
  )?;
  let pg_port = match text(matches, "pg-port") {
    Some(raw) => raw
      .parse()
      .map_err(|_| Error::Invalid(format!("invalid pg port `{raw}`")))?,
    None => file.pg_port.unwrap_or_else(|| plain_listen.port()),
  };
  let uds_dir = text(matches, "uds-dir").or(file.uds_dir).map(PathBuf::from);
  let shutdown_grace_ms = match text(matches, "shutdown-grace-ms") {
    Some(raw) => parse_u64(&raw, "shutdown-grace-ms")?,
    None => file.shutdown_grace_ms.unwrap_or(DEFAULT_SHUTDOWN_GRACE_MS),
  };
  Ok(DaemonCfg {
    engine,
    plain_listen,
    tls_listen,
    admin_listen,
    uds_dir,
    pg_port,
    shutdown_grace_ms,
  })
}

/// Reads one text argument.
fn text(matches: &ArgMatches, name: &str) -> Option<String> {
  matches.get_one::<String>(name).cloned()
}

/// Parses a CLI value or falls back to the file value.
fn parse_or<T>(matches: &ArgMatches, cli: &str, file: Option<T>) -> Result<Option<T>>
where
  T: FromStr + Copy,
{
  match text(matches, cli) {
    Some(raw) => raw
      .parse()
      .map(Some)
      .map_err(|_| Error::Invalid(format!("invalid value `{raw}` for {cli}"))),
    None => Ok(file),
  }
}

/// Parses one textual boolean argument.
fn parse_bool(raw: &str, name: &str) -> Result<bool> {
  match raw.trim().to_ascii_lowercase().as_str() {
    "true" | "on" | "1" | "yes" => Ok(true),
    "false" | "off" | "0" | "no" => Ok(false),
    _ => Err(Error::Invalid(format!(
      "invalid boolean `{raw}` for {name}"
    ))),
  }
}

/// Parses one unsigned integer argument.
fn parse_u64(raw: &str, name: &str) -> Result<u64> {
  raw
    .parse()
    .map_err(|_| Error::Invalid(format!("invalid value `{raw}` for {name}")))
}

/// Parses a comma separated CPU list.
fn parse_cpu_li(raw: &str) -> Result<Vec<u16>> {
  split_csv(raw)
    .into_iter()
    .map(|item| {
      item
        .parse()
        .map_err(|_| Error::Invalid(format!("invalid CPU id `{item}`")))
    })
    .collect()
}

/// Parses a 24-bit keyspace identifier.
fn parse_keyspace_id(raw: &str) -> Result<KeyspaceId> {
  let id: u32 = raw
    .parse()
    .map_err(|_| Error::Invalid(format!("invalid keyspace id `{raw}`")))?;
  KeyspaceId::new(id).map_err(|err| Error::Invalid(err.to_string()))
}

/// Parses a listener address.
fn parse_addr(raw: String, name: &str) -> Result<SocketAddr> {
  raw
    .parse()
    .map_err(|_| Error::Invalid(format!("invalid {name} address `{raw}`")))
}

/// Parses the transport security mode.
fn parse_tls_mode(raw: &str) -> Result<TlsMode> {
  match raw {
    "disabled" => Ok(TlsMode::Disabled),
    "allow" => Ok(TlsMode::Allow),
    "require" => Ok(TlsMode::Require),
    other => Err(Error::Invalid(format!("unknown tls mode `{other}`"))),
  }
}

/// Splits a comma separated list, trimming empty entries.
fn split_csv(raw: &str) -> Vec<&str> {
  raw
    .split(',')
    .map(str::trim)
    .filter(|item| !item.is_empty())
    .collect()
}

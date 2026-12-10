//! Command-line grammar and `.nt` configuration resolution.

use core::str::FromStr;
use std::{
  fs,
  net::SocketAddr,
  path::{Path, PathBuf},
};

use anydb::{
  AnyDbConfig, BackoffCfg, ColdStoreCfg, GrpcCompression, GrpcCompressionCfg,
  config::DEFAULT_PD_ENDPOINT,
};
use anydb_base::{EngineKind, KeyspaceId, TimeoutCeiling};
use anydb_net::TlsMode;
use clap_args::clap::{Arg, ArgMatches, Command};
use serde::Deserialize;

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

/// Nested `.nt` keys of one protocol engine.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct EngineFileCfg {
  /// Whether the engine listener is enabled.
  pub enabled: Option<bool>,
  /// Plaintext listener address.
  pub plain_listen: Option<String>,
  /// Dedicated TLS listener address.
  pub tls_listen: Option<String>,
  /// Largest value stored inline before it moves to the chunk path (Valkey).
  pub inline_value_max_bytes: Option<usize>,
  /// Versions reclaimed by one background GC drain (Valkey).
  pub gc_batch_size: Option<usize>,
}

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
  pub enable_region_bucket: Option<bool>,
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
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct AutoIdFileCfg {
  /// Hard upper bound on resident windows.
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
  /// API v2 keyspace prefix shared by every engine.
  pub keyspace_prefix: Option<String>,
  /// Explicit 24-bit keyspace identifier.
  pub keyspace_id: Option<u32>,
  /// Globally unique compute-node identifier.
  pub node_id: Option<u32>,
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
  /// Admin listener.
  pub admin_listen: Option<String>,
  /// PostgreSQL engine section.
  pub pg: Option<EngineFileCfg>,
  /// MariaDB engine section.
  pub mariadb: Option<EngineFileCfg>,
  /// Oracle engine section.
  pub oracle: Option<EngineFileCfg>,
  /// Valkey engine section.
  pub valkey: Option<EngineFileCfg>,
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

/// Default inline value bound of the Valkey store.
const DEFAULT_INLINE_VALUE_MAX_BYTE: usize = 1024;
/// Default versions reclaimed by one Valkey GC drain.
const DEFAULT_GC_BATCH_SIZE: usize = 256;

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
  pub inline_value_max_bytes: usize,
  /// Versions reclaimed by one background GC drain.
  pub gc_batch_size: usize,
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
    .args(daemon_arg_li())
    .args(engine_arg_li())
}

/// Builds the daemon-wide argument list.
fn daemon_arg_li() -> Vec<Arg> {
  vec![
    Arg::new("config")
      .long("config")
      .short('c')
      .num_args(1)
      .help("load a .nt configuration file"),
    Arg::new("keyspace-prefix")
      .long("keyspace-prefix")
      .num_args(1)
      .help("API v2 keyspace prefix shared by every engine"),
    text_arg("keyspace-id", "explicit 24-bit keyspace identifier"),
    text_arg(
      "auto-create-keyspace",
      "create the keyspace through PD when absent (true or false)",
    ),
    text_arg("node-id", "globally unique compute-node identifier"),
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
    text_arg("autoid-max-entry", "resident auto-increment windows"),
    text_arg("autoid-min-step", "first auto-increment step"),
    text_arg("autoid-max-step", "largest 64-bit auto-increment step"),
    text_arg("autoid-max-step-i32", "largest 32-bit auto-increment step"),
    text_arg("autoid-ttl-ms", "auto-increment window lifetime"),
    text_arg("pd-endpoint-li", "comma separated PD endpoints"),
  ]
}

/// Builds the per-engine `--<engine>-{enabled,plain-listen,tls-listen}` flags.
fn engine_arg_li() -> Vec<Arg> {
  vec![
    text_arg(
      "pg-enabled",
      "enable the pg protocol listener (true or false)",
    ),
    text_arg("pg-plain-listen", "plaintext pg listener address"),
    text_arg("pg-tls-listen", "dedicated TLS pg listener address"),
    text_arg(
      "mariadb-enabled",
      "enable the mariadb protocol listener (true or false)",
    ),
    text_arg("mariadb-plain-listen", "plaintext mariadb listener address"),
    text_arg(
      "mariadb-tls-listen",
      "dedicated TLS mariadb listener address",
    ),
    text_arg(
      "oracle-enabled",
      "enable the oracle protocol listener (true or false)",
    ),
    text_arg("oracle-plain-listen", "plaintext oracle listener address"),
    text_arg("oracle-tls-listen", "dedicated TLS oracle listener address"),
    text_arg(
      "valkey-enabled",
      "enable the valkey protocol listener (true or false)",
    ),
    text_arg("valkey-plain-listen", "plaintext valkey listener address"),
    text_arg("valkey-tls-listen", "dedicated TLS valkey listener address"),
  ]
}

/// Builds one value-taking argument.
fn text_arg(name: &'static str, help: &'static str) -> Arg {
  Arg::new(name).long(name).num_args(1).help(help)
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
  let keyspace = text(matches, "keyspace-prefix")
    .or(file.keyspace_prefix.clone())
    .unwrap_or_else(|| String::from(DEFAULT_KEYSPACE_PREFIX));
  let engine_li = build_engine_li(matches, &file)?;
  let valkey_section = file.valkey.as_ref();
  let inline_value_max_bytes = valkey_section
    .and_then(|section| section.inline_value_max_bytes)
    .unwrap_or(DEFAULT_INLINE_VALUE_MAX_BYTE);
  let gc_batch_size = valkey_section
    .and_then(|section| section.gc_batch_size)
    .unwrap_or(DEFAULT_GC_BATCH_SIZE);
  if inline_value_max_bytes == 0 {
    return Err(Error::Invalid(String::from(
      "valkey inline_value_max_bytes must be greater than zero",
    )));
  }
  if gc_batch_size == 0 {
    return Err(Error::Invalid(String::from(
      "valkey gc_batch_size must be greater than zero",
    )));
  }
  let valkey = ValkeyCfg {
    inline_value_max_bytes,
    gc_batch_size,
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
  let tenant_timeout_ms = match text(matches, "default-tenant-timeout") {
    Some(raw) => Some(parse_u64(&raw, "default-tenant-timeout")?),
    None => file.default_tenant_timeout,
  };
  let mut default_tenant_timeout = TimeoutCeiling::default();
  if let Some(ms) = tenant_timeout_ms {
    default_tenant_timeout.statement_ms = ms;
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
    default_tenant_timeout,
    tls_mode,
    tls_cert,
    tls_key,
    grpc_compression,
    autoid,
    enable_region_bucket: tikv.enable_region_bucket.unwrap_or(true),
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
    ..base
  };
  let engine = engine.validate()?;
  // The PostgreSQL view of the listener set is kept until the remaining
  // engines publish their own protocol servers; it must never make the
  // PostgreSQL engine mandatory.
  let pg_cfg = engine_cfg_of(&engine_li, EngineKind::Pg);
  let plain_listen = pg_cfg.map_or_else(
    || SocketAddr::from(([127, 0, 0, 1], EngineKind::Pg.default_port())),
    |cfg| cfg.plain_listen,
  );
  let tls_listen = pg_cfg.and_then(|cfg| cfg.tls_listen);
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
  validate_listener_li(&engine_li, admin_listen, &engine)?;
  Ok(DaemonCfg {
    engine,
    engine_li,
    valkey,
    plain_listen,
    tls_listen,
    admin_listen,
    uds_dir,
    pg_port,
    shutdown_grace_ms,
  })
}

/// Returns the listener configuration of `kind`.
#[must_use]
pub fn engine_cfg_of(engine_li: &[EngineCfg], kind: EngineKind) -> Option<&EngineCfg> {
  engine_li.iter().find(|cfg| cfg.kind == kind)
}

/// Resolves every protocol engine listener with CLI > file section > default.
///
/// The PostgreSQL listeners additionally accept the top-level
/// `--plain-listen`/`--tls-listen` command-line spellings, but the
/// engine-scoped flag and section always win so a `.nt` file can never
/// override the command line.
fn build_engine_li(matches: &ArgMatches, file: &FileCfg) -> Result<Vec<EngineCfg>> {
  let mut engine_li = Vec::with_capacity(EngineKind::ALL.len());
  for kind in EngineKind::ALL {
    let section = engine_section(file, kind);
    let arg = engine_arg_name(kind);
    let enabled = match text(matches, arg.enabled) {
      Some(raw) => parse_bool(&raw, arg.enabled)?,
      None => section.and_then(|cfg| cfg.enabled).unwrap_or(true),
    };
    let pg_compat = kind == EngineKind::Pg;
    let plain_raw = text(matches, arg.plain_listen)
      .or_else(|| pg_compat.then(|| text(matches, "plain-listen")).flatten())
      .or_else(|| section.and_then(|cfg| cfg.plain_listen.clone()))
      .unwrap_or_else(|| format!("127.0.0.1:{}", kind.default_port()));
    let plain_listen = parse_addr(plain_raw, arg.plain_listen)?;
    let tls_raw = text(matches, arg.tls_listen)
      .or_else(|| pg_compat.then(|| text(matches, "tls-listen")).flatten())
      .or_else(|| section.and_then(|cfg| cfg.tls_listen.clone()));
    let tls_listen = match tls_raw {
      Some(raw) => Some(parse_addr(raw, arg.tls_listen)?),
      None => None,
    };
    engine_li.push(EngineCfg {
      kind,
      enabled,
      plain_listen,
      tls_listen,
    });
  }
  Ok(engine_li)
}

/// Engine-scoped command-line argument names of one protocol engine.
struct EngineArg {
  /// `--<engine>-enabled`.
  enabled: &'static str,
  /// `--<engine>-plain-listen`.
  plain_listen: &'static str,
  /// `--<engine>-tls-listen`.
  tls_listen: &'static str,
}

/// Returns the engine-scoped argument names without building them at runtime.
const fn engine_arg_name(kind: EngineKind) -> EngineArg {
  match kind {
    EngineKind::Pg => EngineArg {
      enabled: "pg-enabled",
      plain_listen: "pg-plain-listen",
      tls_listen: "pg-tls-listen",
    },
    EngineKind::MariaDb => EngineArg {
      enabled: "mariadb-enabled",
      plain_listen: "mariadb-plain-listen",
      tls_listen: "mariadb-tls-listen",
    },
    EngineKind::Oracle => EngineArg {
      enabled: "oracle-enabled",
      plain_listen: "oracle-plain-listen",
      tls_listen: "oracle-tls-listen",
    },
    EngineKind::Valkey => EngineArg {
      enabled: "valkey-enabled",
      plain_listen: "valkey-plain-listen",
      tls_listen: "valkey-tls-listen",
    },
  }
}

/// Rejects TLS listeners without material and duplicate listener ports.
fn validate_listener_li(
  engine_li: &[EngineCfg],
  admin_listen: SocketAddr,
  engine: &AnyDbConfig,
) -> Result<()> {
  if engine.tls_mode == TlsMode::Require && (engine.tls_cert.is_none() || engine.tls_key.is_none())
  {
    return Err(Error::Invalid(String::from(
      "tls_mode require needs tls_cert and tls_key",
    )));
  }
  let tls_listener = engine_li
    .iter()
    .any(|cfg| cfg.enabled && cfg.tls_listen.is_some());
  if tls_listener {
    if engine.tls_cert.is_none() || engine.tls_key.is_none() {
      return Err(Error::Invalid(String::from(
        "tls_listen requires tls_cert and tls_key",
      )));
    }
    if engine.tls_mode == TlsMode::Disabled {
      return Err(Error::Invalid(String::from(
        "tls_listen requires tls_mode allow or require",
      )));
    }
  }
  let mut port_li: Vec<(u16, &'static str)> = Vec::with_capacity(engine_li.len() * 2 + 1);
  for cfg in engine_li.iter().filter(|cfg| cfg.enabled) {
    for (name, addr) in [("plain", Some(cfg.plain_listen)), ("tls", cfg.tls_listen)] {
      let Some(addr) = addr else {
        continue;
      };
      if addr.port() == 0 {
        continue;
      }
      if port_li.iter().any(|(port, _)| *port == addr.port()) {
        return Err(Error::Invalid(format!(
          "{} {} listener port {} conflicts with another listener",
          cfg.kind.as_str(),
          name,
          addr.port()
        )));
      }
      port_li.push((addr.port(), name));
    }
  }
  if admin_listen.port() != 0 && port_li.iter().any(|(port, _)| *port == admin_listen.port()) {
    return Err(Error::Invalid(format!(
      "admin listener port {} conflicts with an engine listener",
      admin_listen.port()
    )));
  }
  Ok(())
}

fn engine_section(file: &FileCfg, kind: EngineKind) -> Option<&EngineFileCfg> {
  match kind {
    EngineKind::Pg => file.pg.as_ref(),
    EngineKind::MariaDb => file.mariadb.as_ref(),
    EngineKind::Oracle => file.oracle.as_ref(),
    EngineKind::Valkey => file.valkey.as_ref(),
  }
}

impl DaemonCfg {
  /// Listener configuration of `kind`.
  #[must_use]
  pub fn engine_cfg(&self, kind: EngineKind) -> Option<&EngineCfg> {
    engine_cfg_of(&self.engine_li, kind)
  }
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

/// Parses one textual boolean argument without allocating a folded copy.
fn parse_bool(raw: &str, name: &str) -> Result<bool> {
  let value = raw.trim();
  if value.eq_ignore_ascii_case("true")
    || value.eq_ignore_ascii_case("on")
    || value.eq_ignore_ascii_case("yes")
    || value == "1"
  {
    Ok(true)
  } else if value.eq_ignore_ascii_case("false")
    || value.eq_ignore_ascii_case("off")
    || value.eq_ignore_ascii_case("no")
    || value == "0"
  {
    Ok(false)
  } else {
    Err(Error::Invalid(format!(
      "invalid boolean `{raw}` for {name}"
    )))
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

/// Splits a comma separated list, trimming empty entries without collecting.
fn split_csv(raw: &str) -> impl Iterator<Item = &str> {
  raw
    .split(',')
    .map(str::trim)
    .filter(|item| !item.is_empty())
}

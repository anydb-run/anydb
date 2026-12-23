//! Nested `.nt` file sections.

use serde::Deserialize;

/// Nested `.nt` keys shared by the PostgreSQL, MariaDB and Oracle sections.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct EngineFileCfg {
  /// Whether the engine listener is enabled.
  pub enabled: Option<bool>,
  /// Plaintext listener address.
  pub plain_listen: Option<String>,
  /// Dedicated TLS listener address.
  pub tls_listen: Option<String>,
}

/// Nested `.nt` keys of the Valkey engine.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ValkeyFileCfg {
  /// Whether the engine listener is enabled.
  pub enabled: Option<bool>,
  /// Plaintext listener address.
  pub plain_listen: Option<String>,
  /// Dedicated TLS listener address.
  pub tls_listen: Option<String>,
  /// Largest value stored inline before it moves to the chunk path.
  pub inline_value_max_byte: Option<usize>,
  /// Versions reclaimed by one background GC drain.
  pub gc_batch_size: Option<usize>,
  /// Upper bound of the logical database space; zero keeps the sparse `u64` set.
  pub max_databases: Option<u64>,
  /// Per-org logical memory limit in bytes; zero disables the limit.
  pub maxmemory: Option<u64>,
  /// Eviction policy name applied when the org limit is reached.
  pub maxmemory_policy: Option<String>,
  /// Keyspace notification classes, as passed to `notify-keyspace-events`.
  pub notify_keyspace_events: Option<String>,
}

/// Nested `.nt` keys of the storage runtime and QoS retry policy.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct StorageFileCfg {
  /// Local storage directory path.
  pub data_dir: Option<String>,
  /// Comma separated peer node endpoints for cluster assembly.
  pub peer_endpoint_li: Option<String>,
  /// Whether read-committed retries perform a fresh latest timestamp check.
  pub enable_rc_check_ts: Option<bool>,
  /// External QoS resource group.
  pub resource_group_external: Option<String>,
  /// Internal QoS resource group.
  pub resource_group_internal: Option<String>,
  /// First retry backoff in milliseconds.
  pub backoff_base_ms: Option<u64>,
  /// Maximum retry backoff in milliseconds.
  pub backoff_max_ms: Option<u64>,
  /// Maximum retry attempts.
  pub backoff_max_attempt: Option<u32>,
}

/// Nested `.nt` keys of the auto-increment cache.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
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
#[serde(default, deny_unknown_fields)]
pub struct UsageFileCfg {
  /// Milliseconds between flushes.
  pub flush_interval_ms: Option<u64>,
  /// Hourly retention in days.
  pub hourly_retention_day: Option<u32>,
  /// Daily retention in months.
  pub daily_retention_month: Option<u32>,
}

/// Whole `.nt` configuration file.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct FileCfg {
  /// Service configuration directory containing `dns.nt` and `mail.nt`.
  pub conf_dir: Option<String>,
  /// API v2 keyspace prefix shared by every engine.
  pub keyspace_prefix: Option<String>,
  /// Local storage directory path.
  pub data_dir: Option<String>,
  /// Comma separated cluster peer endpoints.
  pub peer_endpoint_li: Option<String>,
  /// Globally unique compute-node identifier.
  pub node_id: Option<u32>,
  /// Register missing keyspaces on startup.
  pub auto_create_keyspace: Option<bool>,
  /// SQL worker cores.
  pub worker_core_cnt: Option<usize>,
  /// Comma separated CPU ids.
  pub pin_cpu_li: Option<String>,
  /// Creation-time org timeout template in milliseconds.
  pub default_org_timeout: Option<u64>,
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
  pub valkey: Option<ValkeyFileCfg>,
  /// Directory of the local PostgreSQL socket.
  pub uds_dir: Option<String>,
  /// Local 0600 admin UDS socket path (`init` / `recover-root`).
  pub admin_uds: Option<String>,
  /// Node private key path used to verify `recover-root` HMAC signatures.
  pub node_key: Option<String>,
  /// Drain grace period in milliseconds.
  pub shutdown_grace_ms: Option<u64>,
  /// Storage runtime section.
  pub storage: Option<StorageFileCfg>,
  /// Auto-increment section.
  pub autoid: Option<AutoIdFileCfg>,
  /// Usage flushing section.
  pub usage: Option<UsageFileCfg>,
}

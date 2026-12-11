//! Nested `.nt` file sections.

use serde::Deserialize;

/// Nested `.nt` keys shared by the PostgreSQL, MariaDB and Oracle sections.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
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
#[serde(default)]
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
  pub valkey: Option<ValkeyFileCfg>,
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

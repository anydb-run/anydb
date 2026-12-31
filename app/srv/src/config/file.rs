//! Nested `.nt` file sections.

pub use anydb_runtime_meta::{
  AutoIdFileCfg, EndpointDirCfg, NvmeFileCfg, PgCryptoFileCfg, PluginFileCfg, StorageFileCfg,
  UsageFileCfg,
};
use serde::Deserialize;

/// Nested `.nt` keys shared by the PostgreSQL, MariaDB, Oracle and Valkey sections.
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

/// Nested `.nt` keys configuring multi-role node storage, peers, and protocol toggles.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct NodeFileCfg {
  /// Internal QUIC peer RPC listener address (KV/Obj/Consensus).
  pub peer_listen: Option<String>,
  /// Additional internal peer RPC listener addresses.
  pub peer_listen_li: Option<Vec<String>>,
  /// Advertised multi-plane endpoints of this node.
  pub advertise_endpoint_li: Option<Vec<EndpointDirCfg>>,
  /// HTTP S3 gateway listener address.
  pub s3_listen: Option<String>,
  /// Explicit S3 gateway enable flag.
  pub s3_enabled: Option<bool>,
  /// Explicit DNS service enable flag.
  pub dns_enabled: Option<bool>,
  /// Explicit Mail SMTP service enable flag.
  pub mail_enabled: Option<bool>,
  /// Remote KV RPC endpoints (`host:port` list).
  pub kv_peer_li: Option<Vec<String>>,
  /// Remote Object RPC endpoints (`host:port` list).
  pub obj_peer_li: Option<Vec<String>>,
  /// Witness cluster peers (`node_id@host:port` list).
  pub consensus_peer_li: Option<Vec<String>>,
  /// Globally unique non-zero consensus cluster identifier.
  pub cluster_id: Option<u64>,
  /// Boot witness replica as a non-voting catch-up candidate (`open_learner`).
  pub consensus_learner: Option<bool>,
  /// Explicit virtual shard count in the cluster.
  pub shard_count: Option<u32>,
  /// Explicit virtual shard IDs owned by this node on boot.
  pub init_shard_li: Option<Vec<u64>>,
  /// NVMe devices backing local `DiskObjStore` / `PoolCluster`.
  pub nvme_li: Option<Vec<NvmeFileCfg>>,
  /// Background compaction poll interval in milliseconds.
  pub compact_poll_ms: Option<u64>,
}

/// Whole `.nt` configuration intermediate representation.
///
/// Production deployments load `--conf-dir` files via `dir` into this schema,
/// while internal unit and integration suites construct or parse it directly.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct FileCfg {
  /// Service configuration directory containing `dns.nt` and `mail.nt`.
  pub conf_dir: Option<String>,
  /// Logical isolation prefix shared by every engine.
  pub keyspace_prefix: Option<String>,
  /// Local storage directory path.
  pub data_dir: Option<String>,
  /// Comma separated cluster peer endpoints.
  pub peer_endpoint_li: Option<String>,
  /// Globally unique compute-node identifier.
  pub node_id: Option<u32>,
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
  pub valkey: Option<EngineFileCfg>,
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
  /// Enabled node roles (`sql`, `kv`, `obj`, `s3`, `consensus`, `worker`, `cron`, `compact`, `dns`, `mail`).
  pub role_li: Option<Vec<String>>,
  /// Multi-role node transport, device, and peer settings.
  pub node: Option<NodeFileCfg>,
  /// Node-level plugin configuration.
  pub plugin: Option<PluginFileCfg>,
}

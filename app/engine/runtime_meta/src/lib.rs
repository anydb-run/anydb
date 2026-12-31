//! Lightweight protocol-neutral configuration, metrics and node identity types.
//!
//! This crate carries no storage, catalog, DDL, CDC, tenant, SQL, or `hio`
//! executor runtime dependencies, so server shells and storage roles can share
//! configuration and counter types without pulling SQL/DDL crates.

pub mod config;
pub mod dir_cfg;
pub mod error;
pub mod metric;
pub mod node;
pub mod reload_policy;

pub use config::{
  AnyDbConfig, NodePluginCfg, PgCryptoCfg, RetryCfg, SharedEngineCfg, TlsPolicy, ValidatedConfig,
};
pub use dir_cfg::{
  AutoIdFileCfg, COMPACT_STAGING_SUBDIR, CompactDirCfg, CompactModuleCfg, ConsensusDirCfg,
  CronDirCfg, DEFAULT_COMPACT_BOTTOMMOST_LEVEL, DEFAULT_COMPACT_GC_GRACE_MS,
  DEFAULT_COMPACT_HEARTBEAT_MS, DEFAULT_COMPACT_LEASE_TIMEOUT_MS, DEFAULT_COMPACT_MAX_JOB_CNT,
  DEFAULT_COMPACT_POLL_MS, DEFAULT_CONF_DIR, DEFAULT_EC_MAX_WIDTH, DEFAULT_ENDPOINT_WEIGHT,
  DEFAULT_POOL_STRIPE_BYTE, DEFAULT_POOL_TIER, DEFAULT_POOL_WEIGHT, ENV_CONF_DIR, EndpointDirCfg,
  HARD_EC_MAX_WIDTH, NodeDirCfg, NvmeFileCfg, ObjDirCfg, PgCryptoFileCfg, PgDirCfg, PluginFileCfg,
  PoolCfg, PoolDirCfg, ProtocolDirCfg, ResolvedPeerMtlsCfg, ResolvedTlsCfg, S3DirCfg,
  S3StorageClassDirCfg, StorageFileCfg, TlsSectionCfg, UsageFileCfg, ValkeyDirCfg, WorkerDirCfg,
  compact_staging_dir, infer_net_class, parse_ec_km, parse_net_class, parse_pin_cpu_li,
  parse_plane_mask, parse_sock, parse_tls_mode, resolve_conf_dir, resolve_conf_dir_from,
};
pub use error::{Error, PeerEndpointErr, PeerMtlsErr, Result};
pub use metric::{ActiveGuard, RuntimeMetric};
pub use node::{pid_node_field, unique_node_id};
pub use reload_policy::{
  ConfDirSnapshot, ImmutableField, ReloadPolicyErr, validate_compact_reload, validate_node_reload,
  validate_obj_reload,
};

//! Multi-file `.nt` configuration directory schemas and resolved service types (`P07`).

#[path = "dir_types/services.rs"]
mod services;

pub use anydb_runtime_meta::{
  ConsensusDirCfg, DEFAULT_EC_MAX_WIDTH, DEFAULT_ENDPOINT_WEIGHT, DEFAULT_POOL_STRIPE_BYTE,
  DEFAULT_POOL_TIER, DEFAULT_POOL_WEIGHT, HARD_EC_MAX_WIDTH, NodeDirCfg, ObjDirCfg, PgDirCfg,
  PoolCfg, PoolDirCfg, ResolvedTlsCfg, S3DirCfg, S3StorageClassDirCfg, TlsSectionCfg, ValkeyDirCfg,
  parse_ec_km,
};
pub use services::{
  CompactDirCfg, CompactModuleCfg, ConfDirCfg, ConfDirServicesCfg, CronDirCfg, CronModuleCfg,
  OptionalNtText, ProtocolDirCfg, S3ModuleCfg, WorkerDirCfg, WorkerModuleCfg,
};

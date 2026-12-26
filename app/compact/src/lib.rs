//! Configuration and asynchronous runtime library for `anydb-compactd`.

#![forbid(unsafe_code)]

mod config;
mod worker;

pub use config::{
  AutoIdFileCfg, CompactCfg, CompactFileCfg, ConfigErr, ConsensusFileCfg, DEFAULT_BOTTOMMOST_LEVEL,
  DEFAULT_CONF_DIR, DEFAULT_SHUTDOWN_GRACE_MS, ENV_CONF_DIR, NodeFileCfg, TlsFileCfg, UsageFileCfg,
  load_conf_dir, parse_conf_pair, resolve_conf_dir, validate_config,
};
pub use worker::{
  FailoverObjClient, ObjClientHandle, RunExit, SharedObj, WorkerErr, connect_and_probe_obj,
  discover_scopes, local_bind_for_seed, run_service_loop,
};

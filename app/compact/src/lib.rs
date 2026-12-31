//! Configuration and asynchronous runtime library for `anydb-compactd`.

#![forbid(unsafe_code)]
#![recursion_limit = "256"]

mod config;
mod rt;
mod worker;

pub use config::{
  CompactCfg, ConfigErr, DEFAULT_BOTTOMMOST_LEVEL, DEFAULT_CONF_DIR, DEFAULT_SHUTDOWN_GRACE_MS,
  ENV_CONF_DIR, load_conf_dir, parse_conf_pair, resolve_conf_dir, validate_config,
};
pub use rt::CompactRuntime;
pub use worker::{
  EndpointFeed, FailoverObjClient, ObjClientHandle, RunExit, SharedObj, TopoRefreshCfg,
  TopoRefreshHandle, WorkerErr, connect_and_probe_obj, connect_bulk_endpoints, discover_scopes,
  local_bind_for_seed, local_bind_for_seed_li, merge_bulk_endpoints, run_service_loop,
  run_service_loop_with_refresh, spawn_topo_refresh_task,
};

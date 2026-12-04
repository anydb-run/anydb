//! `anydbd` per-core shared-nothing server daemon.
//!
//! The crate is a thin process shell: [`config`] resolves CLI and `.nt` values,
//! [`server`] assembles the enabled engine listeners on the worker core, and
//! the PostgreSQL feature additionally exports Prometheus metrics plus
//! `/healthz` and `/livez`.

// The CLI wire client is used by the PostgreSQL integration tests.
#[cfg(feature = "pg")]
use anydb_cli as _;

#[cfg(feature = "pg")]
pub mod admin;
pub mod app;
pub mod config;
pub mod error;
#[cfg(feature = "pg")]
pub mod net_tune;
pub mod server;

#[cfg(feature = "pg")]
pub use admin::{CoreStatReport, MetricsSnapshot, route, route_with_health};
pub use anydb_plugin_spi::{
  PgPlugin, PluginCallCtx, PluginFuncDef, PluginGucDef, PluginManifest, PluginOpDef, PluginSet,
  PluginTypeDef, PluginVolatility, Result as PluginResult, plugin_err,
};
pub use app::ServerApp;
pub use config::{DaemonCfg, build_cfg, configure_cmd, load_file_cfg, parse_arg};
pub use error::{Error, Result};
pub use server::{
  run, run_topology, run_topology_until, run_topology_until_with_plugins,
  run_topology_with_plugins, run_with_plugins, serve, serve_with_plugins,
};

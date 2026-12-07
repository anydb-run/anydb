//! `anydbd` per-core shared-nothing server daemon.
//!
//! The crate is a thin process shell: [`config`] resolves CLI and `.nt` values,
//! [`server`] assembles the enabled engine listeners on the worker core, and
//! [`admin`] exposes Prometheus metrics plus `/healthz` and `/livez` for every
//! compiled protocol engine.

pub mod admin;
pub mod app;
pub mod config;
pub mod error;
pub mod net_tune;
pub mod server;

pub use admin::{CoreStatReport, MetricsSnapshot, route, route_with_health};
pub use app::ServerApp;
pub use config::{DaemonCfg, build_cfg, configure_cmd, load_file_cfg, parse_arg};
pub use error::{Error, Result};
pub use server::{run, run_topology, run_topology_until, serve};
#[cfg(feature = "pg")]
pub use server::{
  run_topology_until_with_plugin_set, run_topology_with_plugin_set, run_with_plugin_set,
  serve_with_plugin_set,
};

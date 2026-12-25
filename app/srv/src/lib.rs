#![recursion_limit = "256"]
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
#[cfg(feature = "role-sql")]
pub mod net_tune;
pub mod reload;
pub mod role;
pub mod server;
#[cfg(any(feature = "dns", feature = "mail_send"))]
pub mod service;
#[cfg(feature = "role-worker")]
pub mod worker;
#[cfg(feature = "role-worker")]
pub mod worker_deploy;
#[cfg(all(feature = "role-sql", feature = "worker_workerd"))]
pub mod worker_host;
#[cfg(all(feature = "role-sql", feature = "worker_workerd"))]
pub mod worker_runtime;

pub use config::DaemonCfg;

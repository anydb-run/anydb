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
pub mod reload;
#[cfg(any(feature = "dns", feature = "mail_send"))]
pub mod service;
pub mod server;
pub mod worker;
#[cfg(any(feature = "worker_workerd", feature = "worker_mock"))]
pub mod worker_deploy;
#[cfg(any(feature = "worker_workerd", feature = "worker_mock"))]
pub mod worker_host;
#[cfg(any(feature = "worker_workerd", feature = "worker_mock", feature = "mail_send"))]
pub mod worker_obj;
#[cfg(feature = "worker_workerd")]
pub mod worker_runtime;

pub use config::DaemonCfg;

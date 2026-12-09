//! Per-core MariaDB 13 protocol server.
//!
//! The crate binds the MariaDB front ends into the shared static-dispatch
//! contracts: [`anydb_engine_spi::EngineModuleSpi`] for module registration,
//! [`anydb_engine_spi::ProtocolServerSpi`] for the listener seam,
//! [`anydb_engine_spi::EngineAuthSpi`] for `'user'@'host'` login resolution and
//! [`anydb_engine_spi::IdleSessionSpi`] for idle dehydration. The generic
//! `anydb_net::CoreServer` drives acceptance and parking.

#![cfg_attr(docsrs, feature(doc_cfg))]

mod acl;
mod auth;
mod command;
pub mod engine;
mod error;
mod exec;
mod host;
mod idle;
mod module;
mod server;
mod session;
mod sysview;
mod wire;

pub use auth::{MariaDbAuth, MariaDbLogin, MariaDbTenantStore};
pub use error::{Error, Result};
pub use host::host_match;
pub use idle::MariaDbIdle;
pub use module::{LISTEN_PORT, MariaDbCore, MariaDbModule, parser, psm, sysview};
pub use server::{MariaDbConn, MariaDbHook, MariaDbServer, core_cfg};
pub use session::{IsolationKind, MAX_USERLAND_OVERLAY_BYTE, MariaDbSession, Prepared, SessionVar};

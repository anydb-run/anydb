//! Per-core MariaDB 13 protocol server.
//!
//! The crate binds the MariaDB front ends into the shared static-dispatch
//! contracts: [`anydb_engine_spi::EngineModuleSpi`] for module registration,
//! [`anydb_engine_spi::ProtocolServerSpi`] for the listener seam and
//! [`anydb_engine_spi::IdleSessionSpi`] for idle dehydration. The generic
//! `anydb_net::CoreServer` drives acceptance and parking.

#![cfg_attr(docsrs, feature(doc_cfg))]

mod auth;
mod error;
mod module;
mod server;

pub use auth::MariaDbAuth;
pub use error::{Error, Result};
pub use module::{LISTEN_PORT, MariaDbCore, MariaDbModule, parser, psm, sysview};
pub use server::{MariaDbConn, MariaDbIdle, MariaDbServer, core_cfg};

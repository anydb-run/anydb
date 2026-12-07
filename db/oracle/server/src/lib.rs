//! Per-core Oracle TNS protocol server.
//!
//! The crate binds the Oracle front ends into the shared static-dispatch
//! contracts: [`anydb_engine_spi::EngineModuleSpi`] for module registration,
//! [`anydb_engine_spi::ProtocolServerSpi`] for the listener seam and
//! [`anydb_engine_spi::IdleSessionSpi`] for idle dehydration. The generic
//! `anydb_net::CoreServer` drives acceptance and parking.

#![cfg_attr(docsrs, feature(doc_cfg))]
#![forbid(unsafe_code)]

mod auth;
mod error;
mod module;
mod server;

pub use auth::{OracleAuth, OracleUser};
pub use error::{Error, Result};
pub use module::{DIALECT, LISTEN_PORT, OracleCore, OracleModule, parser, plsql, sysview};
pub use server::{OracleConn, OracleIdle, OracleServer, core_cfg};

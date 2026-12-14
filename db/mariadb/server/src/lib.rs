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
mod bootstrap;
mod command;
pub mod engine;
mod error;
mod exec;
mod hook;
mod host;
mod idle;
mod module;
mod server;
mod session;
mod sysview;
mod wire;

use anydb_kv::KvClient;
pub use auth::{MariaDbAuth, MariaDbAuthPlane, MariaDbLogin, MariaDbTenantStore};
pub use bootstrap::{
  DEFAULT_MARIADB_DATABASE, DEFAULT_MARIADB_ROLE, MariaDbBootstrapReq, bootstrap_default_mariadb,
  ensure_default_database, mysql_native_credential,
};
pub use error::{Error, Result};
pub use exec::Outcome as ExecOutcome;
pub use hook::MariaDbHook;
pub use host::host_match;
pub use idle::MariaDbIdle;
pub use module::{LISTEN_PORT, MariaDbCore, MariaDbModule, parser, psm, sysview};
pub use server::{MariaDbConn, MariaDbServer, core_cfg};
pub use session::{MAX_USERLAND_OVERLAY_BYTE, MariaDbSession, Prepared};

/// Parses and executes one SQL statement against an attached session engine.
///
/// This is the embedded entry point used by tests and in-process callers that
/// already own a [`MariaDbSession`], so the statement runs through the exact
/// parser, binder and executor path the wire listener uses.
///
/// # Errors
///
/// Returns the parse, catalog, planner, execution or storage failure.
pub async fn execute_sql<B: KvClient>(
  session: &mut MariaDbSession<B>,
  sql: &str,
  abort: &hio_sync::AbortToken,
) -> Result<ExecOutcome> {
  let mut stmt_li = anydb_mariadb_parser::parse_native(sql)?;
  if stmt_li.len() != 1 {
    return Err(Error::Protocol("exactly one SQL statement is expected"));
  }
  let stmt = stmt_li.remove(0);
  exec::run(session, &stmt, sql, abort).await
}

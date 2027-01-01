//! `anydbd` daemon entry point.

use std::process::ExitCode;

#[cfg(feature = "role-sql")]
use anydb_srv::app::PgModule;
use anydb_srv::app::ServerApp;
use rusty_alloc_api::RustyAlloc;

#[global_allocator]
static ALLOC: RustyAlloc = RustyAlloc;

/// Resolves the configuration and boots `anydbd` with enabled built-in extensions.
fn main() -> ExitCode {
  let app = ServerApp::new();
  #[cfg(feature = "role-sql")]
  let app = app.with_module(PgModule);
  app.run_cli()
}

//! `anydbd` daemon entry point.

use std::process::ExitCode;

use anydb_srv::ServerApp;

/// Resolves the configuration and boots `anydbd` with enabled built-in extensions.
fn main() -> ExitCode {
  ServerApp::new().run_cli()
}

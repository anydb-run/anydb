//! `anydb` interactive shell and operations CLI.
//!
//! The crate is a pure Rust PostgreSQL v3 client with direct PD API v2 access.
//! It deliberately does not depend on `app/embed`, so the interactive terminal
//! and the operational commands build independently of the embedded engine.

use std::{io::Write, path::PathBuf};

// The manifest is shared with the other Wave workers, so keep every
// pre-registered dependency pinned even when the CLI does not name it.
use anydb_catalog as _;
use anydb_kv_proto as _;
use clap_args::clap::ArgMatches;

use crate::{cfg::GlobalCfg, error::Result};

pub mod cfg;
pub mod cli;
pub mod command;
pub mod error;
pub mod format;
pub mod http;
pub mod keyspace;
pub mod sql;
pub mod wire;

/// Loads the configuration, resolves every global value and runs one command.
pub async fn run(matches: &ArgMatches, out: &mut dyn Write) -> Result<()> {
  let path = matches.get_one::<String>("config").map(PathBuf::from);
  let file = cli::load_file_cfg(path.as_deref())?;
  let cfg = cli::build_cfg(matches, file)?;
  command::dispatch(matches, &cfg, out).await
}

/// Resolves the global configuration without running a command.
pub fn resolve_cfg(matches: &ArgMatches) -> Result<GlobalCfg> {
  let path = matches.get_one::<String>("config").map(PathBuf::from);
  let file = cli::load_file_cfg(path.as_deref())?;
  cli::build_cfg(matches, file)
}

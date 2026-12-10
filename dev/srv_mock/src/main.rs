//! `anydbd-mock` entry point.
//!
//! The binary mirrors the production command line but always drives the
//! deterministic in-process cluster, so a developer can start every enabled
//! protocol engine without a PD/TiKV deployment.

use std::{path::PathBuf, process::ExitCode};

use anydb_srv::config;
use hio::Runtime;

/// Program name reported by the mock daemon.
const PROJECT: &str = "anydbd-mock";

/// Resolves the command line and boots the deterministic daemon.
fn main() -> ExitCode {
  log_init::init();
  let Some(matches) = clap_args::parse(PROJECT, config::VERSION, config::configure_cmd) else {
    return ExitCode::SUCCESS;
  };
  let path = matches.get_one::<String>("config").map(PathBuf::from);
  let cfg = match config::load_file_cfg(path.as_deref())
    .and_then(|file| config::build_cfg(&matches, file))
  {
    Ok(cfg) => cfg,
    Err(error) => {
      log::error!("error: {error}");
      return ExitCode::FAILURE;
    }
  };
  let runtime = match Runtime::new() {
    Ok(runtime) => runtime,
    Err(error) => {
      log::error!("error: {error}");
      return ExitCode::FAILURE;
    }
  };
  match runtime.block_on(anydb_srv_mock::run(cfg)) {
    Ok(()) => ExitCode::SUCCESS,
    Err(error) => {
      log::error!("error: {error}");
      ExitCode::FAILURE
    }
  }
}

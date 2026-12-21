//! Entrypoint for the standalone stateless compaction daemon `anydb-compactd`.

use std::{
  env,
  future::pending,
  io::{self, Write},
  path::PathBuf,
  process::ExitCode,
};

use anydb_compact::{DEFAULT_CONFIG_PATH, load_config, validate_config};

fn main() -> ExitCode {
  #[cfg(not(feature = "role-compact"))]
  {
    let _ = io::stderr().write_all(b"anydb-compactd built without role-compact feature\n");
    return ExitCode::FAILURE;
  }

  #[cfg(feature = "role-compact")]
  run_main()
}

#[cfg(feature = "role-compact")]
fn run_main() -> ExitCode {
  let mut cfg_path = PathBuf::from(DEFAULT_CONFIG_PATH);
  let mut check_only = false;

  let mut arg_iter = env::args().skip(1);
  while let Some(arg) = arg_iter.next() {
    match arg.as_str() {
      "--config" => {
        let Some(val) = arg_iter.next() else {
          let _ = io::stderr().write_all(b"missing path after --config\n");
          return ExitCode::FAILURE;
        };
        cfg_path = PathBuf::from(val);
      }
      "--check" => check_only = true,
      "--help" | "-h" => {
        let _ = io::stdout().write_all(b"usage: anydb-compactd [--config <path>] [--check]\n");
        return ExitCode::SUCCESS;
      }
      other => {
        let msg = format!("unknown argument: {other}\n");
        let _ = io::stderr().write_all(msg.as_bytes());
        return ExitCode::FAILURE;
      }
    }
  }

  let cfg = match load_config(&cfg_path) {
    Ok(cfg) => cfg,
    Err(err) => {
      let msg = format!("config error: {err}\n");
      let _ = io::stderr().write_all(msg.as_bytes());
      return ExitCode::FAILURE;
    }
  };
  if let Err(err) = validate_config(&cfg) {
    let msg = format!("config invalid: {err}\n");
    let _ = io::stderr().write_all(msg.as_bytes());
    return ExitCode::FAILURE;
  }

  if check_only {
    let _ = io::stdout().write_all(b"ok\n");
    return ExitCode::SUCCESS;
  }

  let rt = match hio::Runtime::new() {
    Ok(rt) => rt,
    Err(err) => {
      let msg = format!("hio runtime init failed: {err}\n");
      let _ = io::stderr().write_all(msg.as_bytes());
      return ExitCode::FAILURE;
    }
  };
  rt.block_on(async move {
    let msg = format!(
      "anydb-compactd ready node={} listen={} endpoint={}\n",
      cfg.node_id, cfg.listen_addr, cfg.obj_endpoint
    );
    let _ = io::stdout().write_all(msg.as_bytes());
    // Remote RPC client wiring attaches in obj/server (0_arch_p1_04b).
    pending::<()>().await;
  });
  ExitCode::SUCCESS
}

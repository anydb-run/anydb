//! Entrypoint for the standalone stateless compaction daemon `anydb-compactd`.

use std::{
  env,
  ffi::OsString,
  io::{self, Write},
  path::PathBuf,
  process::ExitCode,
  thread,
  time::Duration,
};

use anydb_compact::{DEFAULT_CONFIG_PATH, load_config, validate_config};
use sd_reload::{
  DrainGate, Signal, install, notify_ready, notify_reloading, notify_status, notify_stopping,
  reexec, take,
};

const DEFAULT_BIN_PATH: &str = "/opt/bin/anydb-compactd";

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
  let raw_arg_li: Vec<OsString> = env::args_os().collect();
  let mut bin_path = raw_arg_li
    .first()
    .map(PathBuf::from)
    .filter(|p| p.is_file())
    .unwrap_or_else(|| PathBuf::from(DEFAULT_BIN_PATH));
  let orig_arg_li: Vec<OsString> = raw_arg_li.into_iter().skip(1).collect();

  let mut cfg_path = PathBuf::from(DEFAULT_CONFIG_PATH);
  let mut check_only = false;

  let mut idx = 0_usize;
  while idx < orig_arg_li.len() {
    let Some(arg) = orig_arg_li[idx].to_str() else {
      let _ = io::stderr().write_all(b"non-utf8 argument\n");
      return ExitCode::FAILURE;
    };
    match arg {
      "--config" => {
        let Some(val) = orig_arg_li.get(idx + 1) else {
          let _ = io::stderr().write_all(b"missing path after --config\n");
          return ExitCode::FAILURE;
        };
        cfg_path = PathBuf::from(val);
        idx += 2;
      }
      "--bin-path" => {
        let Some(val) = orig_arg_li.get(idx + 1) else {
          let _ = io::stderr().write_all(b"missing path after --bin-path\n");
          return ExitCode::FAILURE;
        };
        bin_path = PathBuf::from(val);
        idx += 2;
      }
      "--check" => {
        check_only = true;
        idx += 1;
      }
      "--help" | "-h" => {
        let _ = io::stdout()
          .write_all(b"usage: anydb-compactd [--config <path>] [--bin-path <path>] [--check]\n");
        return ExitCode::SUCCESS;
      }
      other => {
        let msg = format!("unknown argument: {other}\n");
        let _ = io::stderr().write_all(msg.as_bytes());
        return ExitCode::FAILURE;
      }
    }
  }

  let mut cfg = match load_config(&cfg_path) {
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

  if let Err(err) = install() {
    let msg = format!("signal handler install failed: {err}\n");
    let _ = io::stderr().write_all(msg.as_bytes());
    return ExitCode::FAILURE;
  }

  let gate = DrainGate::new();
  let _ = notify_status("ready");
  let _ = notify_ready();
  let ready_msg = format!(
    "anydb-compactd ready node={} listen={} endpoint={}\n",
    cfg.node_id, cfg.listen_addr, cfg.obj_endpoint
  );
  let _ = io::stdout().write_all(ready_msg.as_bytes());

  // Poll lifecycle signals until graceful shutdown or in-place binary reload.
  loop {
    let wait_ms = cfg.poll_ms.clamp(10, 200);
    let drain_timeout = Duration::from_millis(cfg.lease_timeout_ms);
    if let Some(sig) = take() {
      match sig {
        Signal::Reload => {
          let _ = notify_reloading();
          if let Err(err) = gate.wait_drained(drain_timeout) {
            let msg = format!("reload drain warning: {err}\n");
            let _ = io::stderr().write_all(msg.as_bytes());
          }
          match load_config(&cfg_path) {
            Ok(next_cfg) => {
              cfg = next_cfg;
              if let Err(err) = reexec(&bin_path, &orig_arg_li) {
                let msg = format!("reexec failed, staying online: {err}\n");
                let _ = io::stderr().write_all(msg.as_bytes());
                gate.cancel_drain();
                let _ = notify_ready();
              }
            }
            Err(err) => {
              let msg = format!("reload config invalid, staying online: {err}\n");
              let _ = io::stderr().write_all(msg.as_bytes());
              gate.cancel_drain();
              let _ = notify_ready();
            }
          }
        }
        Signal::Shutdown => {
          let _ = notify_stopping();
          let _ = gate.wait_drained(drain_timeout);
          return ExitCode::SUCCESS;
        }
      }
    }
    thread::sleep(Duration::from_millis(wait_ms));
  }
}

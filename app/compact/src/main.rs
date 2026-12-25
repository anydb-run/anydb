//! Entrypoint for the standalone stateless compaction daemon `anydb-compactd`.

#![forbid(unsafe_code)]

use std::{
  env,
  ffi::OsString,
  fs::OpenOptions,
  io::{self, Write},
  path::{Path, PathBuf},
  process::ExitCode,
};

use anydb_compact::{
  ENV_CONF_DIR, RunExit, connect_and_probe_obj, load_conf_dir, resolve_conf_dir, run_service_loop,
};
use hio::Runtime;
use log::{error, warn};
use sd_reload::{GracefulReload, platform};

const DEFAULT_BIN_PATH: &str = "/opt/bin/anydb-compactd";

fn strip_deleted_suffix(path: &Path) -> Option<PathBuf> {
  #[cfg(unix)]
  {
    use std::os::unix::ffi::{OsStrExt, OsStringExt};

    path
      .as_os_str()
      .as_bytes()
      .strip_suffix(b" (deleted)")
      .map(|trimmed| PathBuf::from(OsString::from_vec(trimmed.to_vec())))
  }
  #[cfg(not(unix))]
  {
    path
      .to_str()
      .and_then(|s| s.strip_suffix(" (deleted)"))
      .map(PathBuf::from)
  }
}

fn usable_bin_path(path: PathBuf) -> Option<PathBuf> {
  if path.is_file() {
    return Some(path);
  }
  strip_deleted_suffix(&path).filter(|candidate| candidate.is_file())
}

fn resolve_reexec_bin(cli_bin_path: Option<PathBuf>) -> PathBuf {
  cli_bin_path
    .and_then(usable_bin_path)
    .or_else(|| {
      env::args_os()
        .next()
        .map(PathBuf::from)
        .filter(|p| p.is_file())
    })
    .or_else(|| env::current_exe().ok().and_then(usable_bin_path))
    .unwrap_or_else(|| PathBuf::from(DEFAULT_BIN_PATH))
}

fn main() -> ExitCode {
  run()
}

struct CliArgs {
  conf_dir: Option<PathBuf>,
  bin_path: Option<PathBuf>,
  check_only: bool,
  show_help: bool,
  show_version: bool,
}

fn parse_cli() -> Result<CliArgs, String> {
  let mut conf_dir: Option<PathBuf> = None;
  let mut bin_path: Option<PathBuf> = None;
  let mut check_only = false;
  let mut show_help = false;
  let mut show_version = false;

  let mut arg_li = env::args_os().skip(1);
  while let Some(arg) = arg_li.next() {
    let raw = arg.to_string_lossy();
    if raw == "--conf-dir" {
      let val = arg_li
        .next()
        .ok_or_else(|| String::from("missing value after --conf-dir"))?;
      conf_dir = Some(PathBuf::from(val));
    } else if let Some(val) = raw.strip_prefix("--conf-dir=") {
      conf_dir = Some(PathBuf::from(val));
    } else if raw == "--bin-path" {
      let val = arg_li
        .next()
        .ok_or_else(|| String::from("missing value after --bin-path"))?;
      bin_path = Some(PathBuf::from(val));
    } else if let Some(val) = raw.strip_prefix("--bin-path=") {
      bin_path = Some(PathBuf::from(val));
    } else if raw == "--check" {
      check_only = true;
    } else if raw == "-h" || raw == "--help" {
      show_help = true;
    } else if raw == "-V" || raw == "--version" {
      show_version = true;
    } else if raw == "--config" || raw.starts_with("--config=") {
      return Err(String::from(
        "legacy --config flag is unsupported; use --conf-dir <dir>",
      ));
    } else {
      return Err(format!("unknown argument: {raw}"));
    }
  }

  Ok(CliArgs {
    conf_dir,
    bin_path,
    check_only,
    show_help,
    show_version,
  })
}

fn run() -> ExitCode {
  let cli = match parse_cli() {
    Ok(cli) => cli,
    Err(msg) => {
      let _ = writeln!(io::stderr(), "error: {msg}");
      return ExitCode::FAILURE;
    }
  };
  if cli.show_help {
    let _ = writeln!(
      io::stdout(),
      "usage: anydb-compactd [--conf-dir <dir>] [--bin-path <path>] [--check]"
    );
    return ExitCode::SUCCESS;
  }
  if cli.show_version {
    let _ = writeln!(io::stdout(), "anydb-compactd {}", env!("CARGO_PKG_VERSION"));
    return ExitCode::SUCCESS;
  }

  let env_dir = match env::var(ENV_CONF_DIR) {
    Ok(val) => Some(val),
    Err(env::VarError::NotPresent) => None,
    Err(env::VarError::NotUnicode(_)) => {
      let _ = writeln!(
        io::stderr(),
        "config error: {ENV_CONF_DIR} contains invalid UTF-8"
      );
      return ExitCode::FAILURE;
    }
  };
  let conf_dir = resolve_conf_dir(cli.conf_dir.as_deref(), env_dir.as_deref());
  let cfg = match load_conf_dir(&conf_dir) {
    Ok(cfg) => cfg,
    Err(err) => {
      let _ = writeln!(io::stderr(), "config error: {err}");
      return ExitCode::FAILURE;
    }
  };

  if cli.check_only {
    let _ = writeln!(
      io::stdout(),
      "compact config ok (node={} enabled={})",
      cfg.node_id,
      cfg.enabled
    );
    return ExitCode::SUCCESS;
  }

  log_init::init();

  if !cfg.enabled {
    let _ = writeln!(
      io::stdout(),
      "anydb-compactd disabled via compact.nt (enabled: false)"
    );
    return ExitCode::SUCCESS;
  }

  let reload = platform();
  let mut active_cfg = cfg;
  loop {
    let rt = match Runtime::new() {
      Ok(rt) => rt,
      Err(err) => {
        error!("failed to create hio runtime: {err}");
        let _ = writeln!(io::stderr(), "runtime init failed: {err}");
        return ExitCode::FAILURE;
      }
    };

    let exit_res = rt.block_on(async {
      let obj_conn = connect_and_probe_obj(&active_cfg).await?;
      let seed = obj_conn.connected_seed();
      run_service_loop(obj_conn.store(), &active_cfg, || {
        let _ = reload.notify_ready();
        if let Some(ready_path) = env::var_os("ANYDB_READY_FILE") {
          match OpenOptions::new()
            .create(true)
            .append(true)
            .open(&ready_path)
          {
            Ok(mut file) => {
              if let Err(err) = writeln!(file, "ready node={} seed={seed}", active_cfg.node_id) {
                warn!(
                  "failed to write ANYDB_READY_FILE {}: {err}",
                  ready_path.to_string_lossy()
                );
              }
            }
            Err(err) => {
              warn!(
                "failed to open ANYDB_READY_FILE {}: {err}",
                ready_path.to_string_lossy()
              );
            }
          }
        }
        let _ = writeln!(
          io::stdout(),
          "anydb-compactd ready node={} peer_listen={} seed={seed}",
          active_cfg.node_id,
          active_cfg.peer_listen
        );
        let _ = io::stdout().flush();
      })
      .await
    });
    drop(rt);

    match exit_res {
      Ok(RunExit::Shutdown) => {
        let _ = reload.notify_stopping();
        return ExitCode::SUCCESS;
      }
      Ok(RunExit::Reload) => {
        let _ = reload.notify_reloading();
        let bin_path = resolve_reexec_bin(cli.bin_path.clone());
        let reexec_args = vec![
          OsString::from("--conf-dir"),
          conf_dir.as_os_str().to_os_string(),
          OsString::from("--bin-path"),
          bin_path.as_os_str().to_os_string(),
        ];
        match reload.reexec(&bin_path, &reexec_args) {
          Ok(()) => return ExitCode::SUCCESS,
          Err(sd_reload::Error::UnsupportedPlatform) => {
            active_cfg = match load_conf_dir(&conf_dir) {
              Ok(next_cfg) => next_cfg,
              Err(err) => {
                error!("reload config invalid: {err}");
                let _ = writeln!(io::stderr(), "reload config error: {err}");
                return ExitCode::FAILURE;
              }
            };
            if !active_cfg.enabled {
              let _ = writeln!(
                io::stdout(),
                "anydb-compactd disabled via compact.nt (enabled: false)"
              );
              return ExitCode::SUCCESS;
            }
          }
          Err(err) => {
            error!("graceful re-exec failed: {err}");
            let _ = writeln!(io::stderr(), "reload failed: {err}");
            return ExitCode::FAILURE;
          }
        }
      }
      Err(err) => {
        error!("anydb-compactd failed: {err}");
        let _ = writeln!(io::stderr(), "startup/runtime failed: {err}");
        return ExitCode::FAILURE;
      }
    }
  }
}

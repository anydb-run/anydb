//! Entrypoint for the standalone stateless compaction daemon `anydb-compactd`.

#![forbid(unsafe_code)]

use std::{
  env::{self, VarError},
  ffi::OsString,
  fs::OpenOptions,
  io::{self, ErrorKind, Write},
  path::{Path, PathBuf},
  process::ExitCode,
};

use anydb_compact::{
  CompactRuntime, ENV_CONF_DIR, RunExit, connect_and_probe_obj, load_conf_dir, resolve_conf_dir,
  run_service_loop_with_refresh,
};
use log::{error, warn};
use rusty_alloc_api::RustyAlloc;
use sd_reload::{Error as SdReloadError, GracefulReload, platform, resolve_reexec_bin};

#[global_allocator]
static ALLOC: RustyAlloc = RustyAlloc;

const DEFAULT_BIN_PATH: &str = "/opt/bin/anydb-compactd";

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

fn write_stdout_line(line: &str) -> io::Result<()> {
  let mut out = io::stdout().lock();
  writeln!(out, "{line}")?;
  out.flush()
}

fn write_stderr_line(line: &str) -> io::Result<()> {
  let mut err = io::stderr().lock();
  writeln!(err, "{line}")?;
  err.flush()
}

fn exit_cli_err(line: &str) -> ExitCode {
  if write_stderr_line(line).is_err() {
    return ExitCode::FAILURE;
  }
  ExitCode::FAILURE
}

fn exit_cli_ok(line: &str) -> ExitCode {
  match write_stdout_line(line) {
    Ok(()) => ExitCode::SUCCESS,
    Err(_) => ExitCode::FAILURE,
  }
}

fn report_stderr(line: &str) {
  if let Err(err) = write_stderr_line(line)
    && err.kind() != ErrorKind::BrokenPipe
  {
    warn!("failed to write stderr diagnostic: {err}");
  }
}

fn run() -> ExitCode {
  let cli = match parse_cli() {
    Ok(cli) => cli,
    Err(msg) => return exit_cli_err(&format!("error: {msg}")),
  };
  if cli.show_help {
    return exit_cli_ok("usage: anydb-compactd [--conf-dir <dir>] [--bin-path <path>] [--check]");
  }
  if cli.show_version {
    return exit_cli_ok(&format!("anydb-compactd {}", env!("CARGO_PKG_VERSION")));
  }

  let env_dir = match env::var(ENV_CONF_DIR) {
    Ok(val) => Some(val),
    Err(VarError::NotPresent) => None,
    Err(VarError::NotUnicode(_)) => {
      return exit_cli_err(&format!(
        "config error: {ENV_CONF_DIR} contains invalid UTF-8"
      ));
    }
  };
  let conf_dir = resolve_conf_dir(cli.conf_dir.as_deref(), env_dir.as_deref());
  let cfg = match load_conf_dir(&conf_dir) {
    Ok(cfg) => cfg,
    Err(err) => return exit_cli_err(&format!("config error: {err}")),
  };

  if cli.check_only {
    return exit_cli_ok(&format!(
      "compact config ok (node={} enabled={})",
      cfg.node_id, cfg.enabled
    ));
  }

  log_init::init();

  if !cfg.enabled {
    return exit_cli_ok("anydb-compactd disabled via compact.nt (enabled: false)");
  }

  let reload = platform();
  let mut active_cfg = cfg;
  loop {
    let rt = match CompactRuntime::new() {
      Ok(rt) => rt,
      Err(err) => {
        error!("failed to create hio runtime: {err}");
        report_stderr(&format!("runtime init failed: {err}"));
        return ExitCode::FAILURE;
      }
    };

    let exit_res = rt.block_on(Box::pin(async {
      let obj_conn = connect_and_probe_obj(&active_cfg).await?;
      let seed = obj_conn.connected_seed();
      run_service_loop_with_refresh(&obj_conn, &active_cfg, None, || {
        if let Err(err) = reload.notify_ready() {
          warn!("systemd notify_ready failed: {err}");
        }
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
        if let Err(err) = write_stdout_line(&format!(
          "anydb-compactd ready node={} peer_listen={} seed={seed}",
          active_cfg.node_id, active_cfg.peer_listen
        )) && err.kind() != ErrorKind::BrokenPipe
        {
          warn!("failed to write ready banner to stdout: {err}");
        }
      })
      .await
    }));
    drop(rt);

    match exit_res {
      Ok(RunExit::Shutdown) => {
        if let Err(err) = reload.notify_stopping() {
          warn!("systemd notify_stopping failed: {err}");
        }
        return ExitCode::SUCCESS;
      }
      Ok(RunExit::Reload) => {
        let validated = match load_conf_dir(&conf_dir) {
          Ok(next_cfg) => match active_cfg.validate_reload(&next_cfg) {
            Ok(()) => Some(next_cfg),
            Err(err) => {
              error!("reload rejected, staying online with active config: {err}");
              report_stderr(&format!("reload rejected: {err}"));
              None
            }
          },
          Err(err) => {
            error!("reload config invalid, staying online with active config: {err}");
            report_stderr(&format!("reload config error: {err}"));
            None
          }
        };
        let Some(pre_validated_cfg) = validated else {
          continue;
        };

        if let Err(err) = reload.notify_reloading() {
          warn!("systemd notify_reloading failed: {err}");
        }
        let bin_path = resolve_reexec_bin(cli.bin_path.clone(), Path::new(DEFAULT_BIN_PATH));
        let reexec_args = vec![
          OsString::from("--conf-dir"),
          conf_dir.as_os_str().to_os_string(),
          OsString::from("--bin-path"),
          bin_path.as_os_str().to_os_string(),
        ];
        match reload.reexec(&bin_path, &reexec_args) {
          Ok(()) => return ExitCode::SUCCESS,
          Err(SdReloadError::UnsupportedPlatform) => {
            let next_cfg = match load_conf_dir(&conf_dir) {
              Ok(next_cfg) => match active_cfg.validate_reload(&next_cfg) {
                Ok(()) => next_cfg,
                Err(err) => {
                  error!("reload rejected in fallback, staying online: {err}");
                  report_stderr(&format!("reload rejected: {err}"));
                  continue;
                }
              },
              Err(err) => {
                error!("reload config invalid in fallback, staying online: {err}");
                report_stderr(&format!("reload config error: {err}"));
                let _ = pre_validated_cfg;
                continue;
              }
            };
            active_cfg = next_cfg;
            if !active_cfg.enabled {
              if let Err(err) =
                write_stdout_line("anydb-compactd disabled via compact.nt (enabled: false)")
              {
                warn!("failed to write disabled status to stdout: {err}");
                return ExitCode::FAILURE;
              }
              return ExitCode::SUCCESS;
            }
          }
          Err(err) => {
            error!("graceful re-exec failed: {err}");
            report_stderr(&format!("reload failed: {err}"));
            return ExitCode::FAILURE;
          }
        }
      }
      Err(err) => {
        error!("anydb-compactd failed: {err}");
        report_stderr(&format!("startup/runtime failed: {err}"));
        return ExitCode::FAILURE;
      }
    }
  }
}

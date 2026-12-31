//! `anydb-dns-verify` standalone configuration validation entry point.

#![forbid(unsafe_code)]

use std::{
  env,
  ffi::OsString,
  fs,
  io::{self, Write as _},
  path::PathBuf,
  process::ExitCode,
};

use anydb_dns_verify::{load_verify_config, parse_verify_config};

const DEFAULT_CONFIG_PATH: &str = "/etc/anydb/dns-verify.nt";

enum CliConfigPath {
  Default(PathBuf),
  Explicit(PathBuf),
}

fn set_explicit(slot: &mut Option<PathBuf>, raw: OsString) -> Result<(), String> {
  if raw.is_empty() {
    return Err(String::from("config path must not be empty"));
  }
  if slot.is_some() {
    return Err(String::from("duplicate config path argument"));
  }
  *slot = Some(PathBuf::from(raw));
  Ok(())
}

fn parse_config_arg<I>(args: I) -> Result<CliConfigPath, String>
where
  I: IntoIterator<Item = OsString>,
{
  let mut iter = args.into_iter();
  let mut explicit = None;
  while let Some(arg) = iter.next() {
    if arg == "--config" {
      let val = iter
        .next()
        .ok_or_else(|| String::from("missing path after --config"))?;
      set_explicit(&mut explicit, val)?;
    } else if let Some(raw) = arg.to_str()
      && let Some(val) = raw.strip_prefix("--config=")
    {
      set_explicit(&mut explicit, OsString::from(val))?;
    } else if arg.to_string_lossy().starts_with('-') {
      return Err(format!("unsupported argument: {}", arg.to_string_lossy()));
    } else {
      set_explicit(&mut explicit, arg)?;
    }
  }
  Ok(match explicit {
    Some(path) => CliConfigPath::Explicit(path),
    None => CliConfigPath::Default(PathBuf::from(DEFAULT_CONFIG_PATH)),
  })
}

fn run_with_args<I>(args: I) -> Result<(), String>
where
  I: IntoIterator<Item = OsString>,
{
  match parse_config_arg(args)? {
    CliConfigPath::Explicit(path) => {
      let text = fs::read_to_string(&path)
        .map_err(|err| format!("failed to read config {}: {err}", path.display()))?;
      parse_verify_config(&text)
        .map(|_| ())
        .map_err(|err| format!("invalid config {}: {err}", path.display()))
    }
    CliConfigPath::Default(path) => load_verify_config(&path)
      .map(|_| ())
      .map_err(|err| format!("failed to load config {}: {err}", path.display())),
  }
}

fn main() -> ExitCode {
  match run_with_args(env::args_os().skip(1)) {
    Ok(()) => ExitCode::SUCCESS,
    Err(msg) => {
      let _ = writeln!(io::stderr().lock(), "anydb-dns-verify: {msg}");
      ExitCode::FAILURE
    }
  }
}

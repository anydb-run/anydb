//! In-place executable replacement preserving PID for systemd `ExecReload`.

use std::{
  env,
  ffi::OsString,
  path::{Path, PathBuf},
};

use crate::error::{Error, Result};

/// Strips Linux's ` (deleted)` suffix from an overwritten executable path.
#[must_use]
pub fn strip_deleted_suffix(path: &Path) -> Option<PathBuf> {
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

/// Validates an executable path, stripping trailing ` (deleted)` when replaced in place.
#[must_use]
pub fn usable_bin_path(path: PathBuf) -> Option<PathBuf> {
  if path.is_file() {
    Some(path)
  } else {
    strip_deleted_suffix(&path).filter(|candidate| candidate.is_file())
  }
}

/// Resolves target `reexec` executable (`cli_bin_path` -> absolute `argv0` -> `current_exe` -> `fallback`).
#[must_use]
pub fn resolve_reexec_bin_from(
  cli_bin_path: Option<PathBuf>,
  argv0: Option<PathBuf>,
  current_exe: Option<PathBuf>,
  fallback: &Path,
) -> PathBuf {
  match cli_bin_path
    .and_then(usable_bin_path)
    .or_else(|| argv0.filter(|p| p.is_absolute()).and_then(usable_bin_path))
    .or_else(|| current_exe.and_then(usable_bin_path))
  {
    Some(path) => path,
    None => fallback.to_path_buf(),
  }
}

/// Resolves target `reexec` executable (`cli_bin_path`, absolute `argv[0]`, `current_exe`, then `fallback`).
#[must_use]
pub fn resolve_reexec_bin(cli_bin_path: Option<PathBuf>, fallback: &Path) -> PathBuf {
  let argv0 = env::args_os().next().map(PathBuf::from);
  let exe = env::current_exe().ok();
  resolve_reexec_bin_from(cli_bin_path, argv0, exe, fallback)
}

/// Replaces the current process image with `bin_path` and `arg_li`.
///
/// On Unix this calls `execve`, preserving `$MAINPID` so systemd continues
/// tracking the reloaded daemon without spawning a new supervisor tree.
/// Returns an error only when validation or `execve` fails.
pub fn reexec(bin_path: &Path, arg_li: &[OsString]) -> Result<()> {
  if bin_path.as_os_str().is_empty() || !bin_path.is_file() {
    return Err(Error::InvalidBinPath);
  }
  exec_platform(bin_path, arg_li)
}

#[cfg(unix)]
fn exec_platform(bin_path: &Path, arg_li: &[OsString]) -> Result<()> {
  use std::{os::unix::process::CommandExt, process::Command};

  let err = Command::new(bin_path).args(arg_li).exec();
  Err(Error::Io(err))
}

#[cfg(not(unix))]
fn exec_platform(_bin_path: &Path, _arg_li: &[OsString]) -> Result<()> {
  Err(Error::UnsupportedPlatform)
}

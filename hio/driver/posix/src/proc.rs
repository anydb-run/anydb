//! Portable POSIX child-process environment and signal helpers.
//!
//! Both the Linux `fork`/`execve` spawner and the Darwin `posix_spawn` path must
//! encode the child environment before they start the child, because neither the
//! child nor the spawn attribute list may allocate. These helpers do that work
//! on the calling thread and deliver the standard termination signals.

use std::{
  env,
  ffi::CString,
  os::{
    fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
    unix::ffi::OsStrExt,
  },
};

use hio_trait::{IoResult, PathView, ProcSignal, TXT_ENV_KEY};
use ihash::{HashMap, HashMapExt};
use libc::{F_DUPFD_CLOEXEC, SIGCONT, SIGINT, SIGKILL, SIGSTOP, SIGTERM, fcntl, kill, pid_t};

use crate::err::{invalid_input, last_os_err, retry_eintr};

/// Message returned for a rejected environment value.
const TXT_ENV_VAL: &str = "environment value contains an interior NUL byte";

/// Message returned for a pid outside the kernel range.
const TXT_PID_RANGE: &str = "process pid out of valid range";

/// Encodes one `KEY=VALUE` environment entry.
///
/// # Errors
/// Returns [`std::io::ErrorKind::InvalidInput`] for an empty key, a key carrying
/// `=` and either half carrying an interior NUL byte.
pub fn encode_env_pair(key: &[u8], val: &[u8]) -> IoResult<CString> {
  check_env_key(key)?;
  check_env_val(val)?;
  Ok(encode_env_pair_valid(key, val))
}

/// Rejects an empty key, a key carrying `=` and any interior NUL byte.
///
/// One pass covers both byte tests, so a rejected key is scanned only once.
#[inline]
fn check_env_key(key: &[u8]) -> IoResult<()> {
  if key.is_empty() || key.iter().any(|&b| b == b'=' || b == 0) {
    return Err(invalid_input(TXT_ENV_KEY));
  }
  Ok(())
}

/// Rejects a value carrying an interior NUL byte.
#[inline]
fn check_env_val(val: &[u8]) -> IoResult<()> {
  if val.contains(&0) {
    return Err(invalid_input(TXT_ENV_VAL));
  }
  Ok(())
}

/// Encodes one pair whose key and value were already validated.
///
/// The caller must prove neither half carries an interior NUL byte.
fn encode_env_pair_valid(key: &[u8], val: &[u8]) -> CString {
  let mut pair = Vec::with_capacity(key.len() + 1 + val.len());
  pair.extend_from_slice(key);
  pair.push(b'=');
  pair.extend_from_slice(val);
  // SAFETY: callers verified neither key nor val contains an interior NUL byte.
  unsafe { CString::from_vec_unchecked(pair) }
}

/// Merges `env_li` over the host environment into one C-string list.
///
/// A pair named by `env_li` replaces the host entry with the same key. When a
/// key repeats inside `env_li`, the last value wins and the key appears once, in
/// the position of its first occurrence. The result is fully allocated before
/// the caller forks or builds the spawn attributes.
///
/// # Errors
/// Returns [`std::io::ErrorKind::InvalidInput`] for an empty key, a key containing
/// `=` and any entry with an interior NUL byte.
pub fn build_envp(env_li: &[(PathView<'_>, PathView<'_>)]) -> IoResult<Vec<CString>> {
  let mut envp_li = Vec::new();
  if env_li.is_empty() {
    for (key, val) in env::vars_os() {
      envp_li.push(encode_env_pair(
        key.as_os_str().as_bytes(),
        val.as_os_str().as_bytes(),
      )?);
    }
    return Ok(envp_li);
  }
  // Validate each override once and keep only its last value. The map also
  // answers the host lookup in constant time, so the merge costs O(E + K)
  // instead of rescanning the overrides for every host entry.
  let mut override_map = HashMap::with_capacity(env_li.len());
  for &(key, val) in env_li {
    let key = key.as_bytes();
    check_env_key(key)?;
    let val = val.as_bytes();
    check_env_val(val)?;
    override_map.insert(key, val);
  }
  for (key, val) in env::vars_os() {
    let key = key.as_os_str().as_bytes();
    if !override_map.contains_key(key) {
      envp_li.push(encode_env_pair(key, val.as_os_str().as_bytes())?);
    }
  }
  // Removing on the first occurrence emits every overridden key exactly once,
  // carrying the last value the map retained.
  for &(key, _) in env_li {
    let key = key.as_bytes();
    if let Some(val) = override_map.remove(key) {
      envp_li.push(encode_env_pair_valid(key, val));
    }
  }
  Ok(envp_li)
}

/// Moves `fd` at or above `min_fd` so no later `dup2` can clobber it.
///
/// # Errors
/// Returns the `fcntl` failure if duplicating `fd` above `min_fd` fails.
pub fn lift_fd(fd: OwnedFd, min_fd: RawFd) -> IoResult<OwnedFd> {
  if fd.as_raw_fd() >= min_fd {
    return Ok(fd);
  }
  let raw = retry_eintr(|| {
    // SAFETY: `fd` is live and `min_fd` is a valid lower bound.
    unsafe { fcntl(fd.as_raw_fd(), F_DUPFD_CLOEXEC, min_fd) }
  })?;
  // SAFETY: the successful call returned one fresh descriptor owned here; the
  // original `fd` closes when it drops at the end of this call.
  Ok(unsafe { OwnedFd::from_raw_fd(raw) })
}

/// Delivers one standard termination signal to `pid`.
///
/// # Errors
/// Returns [`std::io::ErrorKind::InvalidInput`] for a zero or out-of-range pid, and the
/// kernel failure otherwise (`ESRCH` for a reaped child, `EPERM` for a foreign
/// process).
pub fn proc_kill(pid: u32, sig: ProcSignal) -> IoResult<()> {
  let raw_pid = pid_t::try_from(pid)
    .ok()
    .filter(|&pid| pid > 0)
    .ok_or_else(|| invalid_input(TXT_PID_RANGE))?;
  let sig_num = match sig {
    ProcSignal::Interrupt => SIGINT,
    ProcSignal::Terminate => SIGTERM,
    ProcSignal::Kill => SIGKILL,
    ProcSignal::Suspend => SIGSTOP,
    ProcSignal::Resume => SIGCONT,
  };
  // SAFETY: `raw_pid` is positive and `sig_num` is a standard signal number.
  if unsafe { kill(raw_pid, sig_num) } < 0 {
    Err(last_os_err())
  } else {
    Ok(())
  }
}

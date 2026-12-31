//! Async-signal-safe `SIGHUP` (reload) and `SIGTERM`/`SIGINT` (shutdown) capture.

use std::sync::atomic::{AtomicU8, Ordering};

use crate::error::Result;

const SIG_NONE: u8 = 0;
const SIG_RELOAD: u8 = 1;
const SIG_SHUTDOWN: u8 = 2;

static PENDING: AtomicU8 = AtomicU8::new(SIG_NONE);

/// Normalized lifecycle signal received by the process.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Signal {
  /// Graceful configuration/binary reload (`SIGHUP`).
  Reload,
  /// Graceful shutdown (`SIGTERM` or `SIGINT`).
  Shutdown,
}

impl Signal {
  fn from_code(code: u8) -> Option<Self> {
    match code {
      SIG_RELOAD => Some(Self::Reload),
      SIG_SHUTDOWN => Some(Self::Shutdown),
      _ => None,
    }
  }
}

/// Installs signal handlers for `SIGHUP`, `SIGTERM`, and `SIGINT`.
#[cfg(unix)]
pub fn install() -> Result<()> {
  use std::io;

  for sig in [libc::SIGHUP, libc::SIGTERM, libc::SIGINT] {
    if !register(sig, on_signal) {
      return Err(io::Error::last_os_error().into());
    }
  }
  Ok(())
}

/// No-op handler registration on non-Unix platforms.
#[cfg(not(unix))]
pub fn install() -> Result<()> {
  Ok(())
}

/// Inspects the highest-priority pending signal without clearing it.
pub fn poll() -> Option<Signal> {
  Signal::from_code(PENDING.load(Ordering::Acquire))
}

/// Takes and clears the highest-priority pending signal.
pub fn take() -> Option<Signal> {
  Signal::from_code(PENDING.swap(SIG_NONE, Ordering::AcqRel))
}

/// Clears any pending signal state.
pub fn clear() {
  PENDING.store(SIG_NONE, Ordering::Release);
}

#[cfg(unix)]
extern "C" fn on_signal(sig: libc::c_int) {
  let code = if sig == libc::SIGHUP {
    SIG_RELOAD
  } else {
    SIG_SHUTDOWN
  };
  // Never downgrade a pending Shutdown back to Reload.
  let _ = PENDING.fetch_max(code, Ordering::AcqRel);
}

#[cfg(unix)]
fn register(sig: libc::c_int, handler: extern "C" fn(libc::c_int)) -> bool {
  use std::{mem, ptr};

  // SAFETY: `libc::sigaction` is a plain C struct where all-zero bytes are valid.
  let mut act: libc::sigaction = unsafe { mem::zeroed() };
  act.sa_sigaction = handler as *const () as libc::sighandler_t;
  act.sa_flags = 0;
  // SAFETY: `act.sa_mask` and `act` are valid initialized `libc` structs for the duration of the calls.
  unsafe {
    libc::sigemptyset(&raw mut act.sa_mask);
    libc::sigaction(sig, &raw const act, ptr::null_mut()) == 0
  }
}

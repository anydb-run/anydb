//! Platform-abstracted graceful reload trait with Linux systemd support and warning fallback.

use std::{ffi::OsString, path::Path};

use log::warn;

use crate::{
  drain::DrainGate,
  error::{Error, Result},
  signal::Signal,
  socket::ListenFd,
};
#[cfg(target_os = "linux")]
use crate::{exec, notify, signal, socket};

/// Cross-platform lifecycle and graceful reload interface.
///
/// Linux uses [`LinuxReload`] backed by `sd_notify`, inherited listen descriptors,
/// POSIX signals, and in-place `execve`. Other platforms default to [`WarnReload`],
/// which emits `log::warn!` until a platform-specific implementation is plugged in.
pub trait GracefulReload {
  /// Installs reload and shutdown signal handlers.
  fn install_signals(&self) -> Result<()>;

  /// Inspects the highest-priority pending signal without clearing it.
  fn poll_signal(&self) -> Option<Signal>;

  /// Takes and clears the highest-priority pending signal.
  fn take_signal(&self) -> Option<Signal>;

  /// Clears any pending signal state.
  fn clear_signal(&self);

  /// Notifies the supervisor that service startup finished (`READY=1`).
  fn notify_ready(&self) -> Result<bool>;

  /// Notifies the supervisor that reload started (`RELOADING=1`).
  fn notify_reloading(&self) -> Result<bool>;

  /// Notifies the supervisor that graceful shutdown started (`STOPPING=1`).
  fn notify_stopping(&self) -> Result<bool>;

  /// Updates the supervisor status text (`STATUS=...`).
  fn notify_status(&self, text: &str) -> Result<bool>;

  /// Sends a watchdog keep-alive ping (`WATCHDOG=1`).
  fn notify_watchdog(&self) -> Result<bool>;

  /// Returns pre-opened socket descriptors inherited from the supervisor.
  fn listen_fd_li(&self) -> Vec<ListenFd>;

  /// Replaces the current process image with `bin_path` and `arg_li`.
  fn reexec(&self, bin_path: &Path, arg_li: &[OsString]) -> Result<()>;

  /// Coordinates reload notification, non-blocking drain check, caller preflight, and in-place re-exec.
  ///
  /// When `prepare` or `reexec` returns an error, the drain gate is reopened and
  /// `READY=1` is NOT emitted, preventing false readiness after bind/handover failures.
  fn reload_with_drain<F>(
    &self,
    gate: &DrainGate,
    bin_path: &Path,
    arg_li: &[OsString],
    prepare: F,
  ) -> Result<()>
  where
    F: FnOnce() -> Result<()>,
  {
    let _ = self.notify_reloading();
    gate.begin_drain();
    if let Err(err) = gate.try_drained() {
      warn!("sd_reload: active work remains before reload: {err}");
    }
    if let Err(err) = prepare() {
      gate.cancel_drain();
      return Err(err);
    }
    if let Err(err) = self.reexec(bin_path, arg_li) {
      gate.cancel_drain();
      return Err(err);
    }
    Ok(())
  }

  /// Notifies stopping and checks whether all active in-flight guards have drained.
  fn shutdown_with_drain(&self, gate: &DrainGate) -> Result<()> {
    let _ = self.notify_stopping();
    gate.begin_drain();
    gate.try_drained()
  }
}

/// Linux implementation backed by systemd notify, POSIX signals, and `execve`.
#[cfg(target_os = "linux")]
#[derive(Debug, Clone, Copy, Default)]
pub struct LinuxReload;

#[cfg(target_os = "linux")]
impl GracefulReload for LinuxReload {
  fn install_signals(&self) -> Result<()> {
    signal::install()
  }

  fn poll_signal(&self) -> Option<Signal> {
    signal::poll()
  }

  fn take_signal(&self) -> Option<Signal> {
    signal::take()
  }

  fn clear_signal(&self) {
    signal::clear();
  }

  fn notify_ready(&self) -> Result<bool> {
    notify::notify_ready()
  }

  fn notify_reloading(&self) -> Result<bool> {
    notify::notify_reloading()
  }

  fn notify_stopping(&self) -> Result<bool> {
    notify::notify_stopping()
  }

  fn notify_status(&self, text: &str) -> Result<bool> {
    notify::notify_status(text)
  }

  fn notify_watchdog(&self) -> Result<bool> {
    notify::notify_watchdog()
  }

  fn listen_fd_li(&self) -> Vec<ListenFd> {
    socket::listen_fd_li()
  }

  fn reexec(&self, bin_path: &Path, arg_li: &[OsString]) -> Result<()> {
    exec::reexec(bin_path, arg_li)
  }
}

/// Fallback implementation that logs warnings instead of invoking Linux-specific hooks.
#[derive(Debug, Clone, Copy, Default)]
pub struct WarnReload;

impl GracefulReload for WarnReload {
  fn install_signals(&self) -> Result<()> {
    warn!("sd_reload: install_signals is not implemented on this platform; skipping");
    Ok(())
  }

  fn poll_signal(&self) -> Option<Signal> {
    warn!("sd_reload: poll_signal is not implemented on this platform; skipping");
    None
  }

  fn take_signal(&self) -> Option<Signal> {
    warn!("sd_reload: take_signal is not implemented on this platform; skipping");
    None
  }

  fn clear_signal(&self) {
    warn!("sd_reload: clear_signal is not implemented on this platform; skipping");
  }

  fn notify_ready(&self) -> Result<bool> {
    warn!("sd_reload: notify_ready is not implemented on this platform; skipping");
    Ok(false)
  }

  fn notify_reloading(&self) -> Result<bool> {
    warn!("sd_reload: notify_reloading is not implemented on this platform; skipping");
    Ok(false)
  }

  fn notify_stopping(&self) -> Result<bool> {
    warn!("sd_reload: notify_stopping is not implemented on this platform; skipping");
    Ok(false)
  }

  fn notify_status(&self, _text: &str) -> Result<bool> {
    warn!("sd_reload: notify_status is not implemented on this platform; skipping");
    Ok(false)
  }

  fn notify_watchdog(&self) -> Result<bool> {
    warn!("sd_reload: notify_watchdog is not implemented on this platform; skipping");
    Ok(false)
  }

  fn listen_fd_li(&self) -> Vec<ListenFd> {
    warn!("sd_reload: listen_fd_li is not implemented on this platform; skipping");
    Vec::new()
  }

  fn reexec(&self, _bin_path: &Path, _arg_li: &[OsString]) -> Result<()> {
    warn!("sd_reload: reexec is not implemented on this platform; skipping");
    Err(Error::UnsupportedPlatform)
  }
}

/// Default [`GracefulReload`] implementation for the target OS.
#[cfg(target_os = "linux")]
pub type PlatformReload = LinuxReload;

/// Default [`GracefulReload`] implementation for the target OS.
#[cfg(not(target_os = "linux"))]
pub type PlatformReload = WarnReload;

/// Returns the default [`GracefulReload`] implementation for the current platform.
#[inline]
pub const fn platform() -> PlatformReload {
  #[cfg(target_os = "linux")]
  {
    LinuxReload
  }
  #[cfg(not(target_os = "linux"))]
  {
    WarnReload
  }
}

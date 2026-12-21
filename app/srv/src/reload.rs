//! Cross-platform graceful reload controller backed by `sd_reload::GracefulReload`.
//!
//! Linux uses `LinuxReload` (systemd notifications, POSIX signals, and in-place
//! `execve`). Other platforms use `WarnReload`, emitting a single clear startup
//! warning without interrupting service boot or tests.

use core::time::Duration;
use std::{env, ffi::OsString, path::PathBuf};

use anydb_net::Shutdown;
use log::warn;
use sd_reload::{DrainGate, Error as ReloadErr, GracefulReload, PlatformReload, Signal, platform};

use crate::server::bootstrap::StopTx;

const DEFAULT_BIN_PATH: &str = "/opt/bin/anydbd";
#[cfg(target_os = "linux")]
const SIGNAL_POLL_INTERVAL: Duration = Duration::from_millis(100);

/// Binary location, original argv, and drain grace window used during reload.
#[derive(Debug, Clone)]
pub struct ReloadCfg {
  /// Executable path passed to in-place `reexec`.
  pub bin_path: PathBuf,
  /// Original CLI arguments excluding `argv[0]`.
  pub arg_li: Vec<OsString>,
  /// Maximum time spent waiting for in-flight requests to drain.
  pub drain_timeout: Duration,
}

impl ReloadCfg {
  /// Resolves `bin_path` and `arg_li` from the current process environment.
  pub fn from_env(drain_timeout: Duration) -> Self {
    let mut args = env::args_os();
    let bin_path = args
      .next()
      .map(PathBuf::from)
      .filter(|p| p.is_file())
      .or_else(|| env::current_exe().ok())
      .unwrap_or_else(|| PathBuf::from(DEFAULT_BIN_PATH));
    Self {
      bin_path,
      arg_li: args.collect(),
      drain_timeout,
    }
  }
}

/// Outcome of a single [`ReloadController::poll_once`] inspection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReloadOutcome {
  /// No pending reload or shutdown signal.
  Idle,
  /// Graceful drain, handoff preflight, and in-place `reexec` succeeded.
  Reloaded,
  /// Reload aborted after drain or handoff error; gate reopened and service remains online.
  ReloadAborted(Box<str>),
  /// Shutdown signal received and drain initiated.
  Shutdown,
}

/// Stateful controller coordinating `GracefulReload` signals with [`DrainGate`].
pub struct ReloadController<R: GracefulReload> {
  backend: R,
  gate: DrainGate,
  cfg: ReloadCfg,
}

impl<R: GracefulReload> ReloadController<R> {
  /// Builds a controller over an explicit [`GracefulReload`] backend.
  pub fn new(backend: R, cfg: ReloadCfg) -> Self {
    Self {
      backend,
      gate: DrainGate::new(),
      cfg,
    }
  }

  /// Exposes the shared [`DrainGate`] guarding listener admission.
  #[inline]
  pub fn gate(&self) -> &DrainGate {
    &self.gate
  }

  /// Installs signal handlers and emits initial status + ready notification.
  pub fn arm_and_ready(&self, status: &str) -> Result<bool, ReloadErr> {
    self.backend.install_signals()?;
    let _ = self.backend.notify_status(status);
    self.backend.notify_ready()
  }

  /// Inspects pending lifecycle signals and executes drain/reload/shutdown transitions.
  pub fn poll_once<F>(&self, prepare_handoff: F) -> ReloadOutcome
  where
    F: FnOnce() -> Result<(), ReloadErr>,
  {
    match self.backend.take_signal() {
      None => ReloadOutcome::Idle,
      Some(Signal::Reload) => match self.backend.reload_with_drain(
        &self.gate,
        self.cfg.drain_timeout,
        &self.cfg.bin_path,
        &self.cfg.arg_li,
        prepare_handoff,
      ) {
        Ok(()) => ReloadOutcome::Reloaded,
        Err(err) => ReloadOutcome::ReloadAborted(err.to_string().into()),
      },
      Some(Signal::Shutdown) => {
        let _ = self
          .backend
          .shutdown_with_drain(&self.gate, self.cfg.drain_timeout);
        ReloadOutcome::Shutdown
      }
    }
  }
}

impl ReloadController<PlatformReload> {
  /// Builds a controller using the compiled target OS [`GracefulReload`] implementation.
  pub fn for_platform(cfg: ReloadCfg) -> Self {
    Self::new(platform(), cfg)
  }
}

/// Arms `sd_reload` readiness and spawns the Linux signal watcher loop.
///
/// On non-Linux platforms `WarnReload` emits its startup warning once without
/// spinning a periodic timer loop that would spam warning logs.
pub fn spawn_reload_watcher(stop: Shutdown, stop_tx_li: Vec<StopTx>, drain_timeout: Duration) {
  let controller = ReloadController::for_platform(ReloadCfg::from_env(drain_timeout));
  if let Err(err) = controller.arm_and_ready("ready") {
    warn!("anydbd: graceful reload initialization failed: {err}");
  }

  #[cfg(target_os = "linux")]
  {
    hio::spawn_local(async move {
      loop {
        match hio::select(hio::time::sleep(SIGNAL_POLL_INTERVAL), stop.wait()).await {
          hio::Either::Left(()) => match controller.poll_once(|| Ok(())) {
            ReloadOutcome::Idle => {}
            ReloadOutcome::Reloaded => break,
            ReloadOutcome::ReloadAborted(reason) => {
              warn!("anydbd: graceful reload aborted, staying online: {reason}");
            }
            ReloadOutcome::Shutdown => {
              stop.trigger();
              for tx in &stop_tx_li {
                let _ = tx.try_send(());
              }
              break;
            }
          },
          hio::Either::Right(()) => break,
        }
      }
    });
  }

  #[cfg(not(target_os = "linux"))]
  {
    let _ = (stop, stop_tx_li, controller);
  }
}

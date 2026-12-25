//! Cross-platform graceful reload controller backed by `sd_reload::GracefulReload`.
//!
//! Linux uses `LinuxReload` (systemd notifications, POSIX signals, and in-place
//! `execve`). Other platforms use `WarnReload`, emitting a single clear startup
//! warning without interrupting service boot or tests.

use core::{
  cell::{Cell, RefCell},
  future::Future,
  time::Duration,
};
use std::{
  env,
  ffi::OsString,
  io,
  path::{Path, PathBuf},
  rc::Rc,
  thread::{self, JoinHandle as ThreadJoinHandle},
  time::Instant,
};

use anydb_net::Shutdown;
#[cfg(target_os = "linux")]
use hio::{Either, select, spawn_local};
use hio::topo::{Topology, probe as probe_topo};
use hio_chan::{
  MTx, mpmc,
  oneshot::{self, OneshotTx},
};
use hio_conn::CoreStat as ServerStat;
#[cfg(target_os = "linux")]
use hio_exec::sleep;
use log::warn;
use sd_reload::{DrainGate, Error as ReloadErr, GracefulReload, PlatformReload, Signal, platform};

use crate::{
  error::{Error, Result as SrvResult},
  server::bootstrap::StopTx,
};

const DEFAULT_BIN_PATH: &str = "/opt/bin/anydbd";
#[cfg(target_os = "linux")]
const SIGNAL_POLL_INTERVAL: Duration = Duration::from_millis(100);
const DRAIN_POLL_STEP: Duration = Duration::from_millis(5);

enum ReexecCmd {
  Exec {
    bin_path: PathBuf,
    arg_li: Vec<OsString>,
    reply: OneshotTx<Result<(), ReloadErr>>,
  },
  ProbeCpuCnt {
    reply: OneshotTx<Result<usize, String>>,
  },
}

/// Cloneable client sending `reexec` requests to the unpinned reload thread.
#[derive(Clone)]
pub struct UnpinnedReexecClient {
  tx: MTx<mpmc::Ring<ReexecCmd>>,
}

impl UnpinnedReexecClient {
  /// Executes `PlatformReload::reexec` on the unpinned thread so `execve`
  /// preserves the full process CPU affinity mask instead of a 1-CPU worker mask.
  pub async fn reexec(&self, bin_path: PathBuf, arg_li: Vec<OsString>) -> Result<(), ReloadErr> {
    let (reply_tx, reply_rx) = oneshot::channel();
    if self
      .tx
      .try_send(ReexecCmd::Exec {
        bin_path,
        arg_li,
        reply: reply_tx,
      })
      .is_err()
    {
      return Err(ReloadErr::Io(io::Error::other(
        "unpinned reexec worker is unavailable",
      )));
    }
    match reply_rx.await {
      Ok(res) => res,
      Err(_) => Err(ReloadErr::Io(io::Error::other(
        "unpinned reexec worker closed before replying",
      ))),
    }
  }

  /// Queries how many CPUs the unpinned reload thread can see via `PlatTopo::probe`.
  pub async fn probe_allowed_cpu_cnt(&self) -> Result<usize, String> {
    let (reply_tx, reply_rx) = oneshot::channel();
    self
      .tx
      .try_send(ReexecCmd::ProbeCpuCnt { reply: reply_tx })
      .map_err(|_| String::from("unpinned reexec worker is unavailable"))?;
    reply_rx
      .await
      .map_err(|_| String::from("unpinned reexec worker closed before replying"))?
  }
}

/// RAII guard owning the unpinned `anydb-reexec` helper thread spawned before
/// worker cores apply `sched_setaffinity`.
pub struct UnpinnedReexecGuard {
  tx: Option<MTx<mpmc::Ring<ReexecCmd>>>,
  thread: Option<ThreadJoinHandle<()>>,
}

impl UnpinnedReexecGuard {
  /// Spawns the unpinned reload helper thread inheriting the caller's full CPU mask.
  pub fn spawn() -> SrvResult<Self> {
    let (tx, rx) = mpmc::bounded_block::<ReexecCmd>(4);
    let thread = thread::Builder::new()
      .name(String::from("anydb-reexec"))
      .spawn(move || {
        while let Ok(cmd) = rx.recv() {
          match cmd {
            ReexecCmd::Exec {
              bin_path,
              arg_li,
              reply,
            } => {
              let res = platform().reexec(&bin_path, &arg_li);
              let _ = reply.send(res);
            }
            ReexecCmd::ProbeCpuCnt { reply } => {
              let res = probe_topo()
                .map(|topo| topo.allowed_cpu_li().len())
                .map_err(|err| err.to_string());
              let _ = reply.send(res);
            }
          }
        }
      })
      .map_err(|err| Error::Server(format!("failed to spawn unpinned reexec thread: {err}")))?;
    Ok(Self {
      tx: Some(tx),
      thread: Some(thread),
    })
  }

  /// Returns a cloneable client targeting this unpinned helper thread.
  pub fn client(&self) -> SrvResult<UnpinnedReexecClient> {
    self
      .tx
      .as_ref()
      .map(|tx| UnpinnedReexecClient { tx: tx.clone() })
      .ok_or_else(|| Error::Server(String::from("unpinned reexec client requested after drop")))
  }
}

impl Drop for UnpinnedReexecGuard {
  fn drop(&mut self) {
    drop(self.tx.take());
    if let Some(handle) = self.thread.take() {
      let _ = handle.join();
    }
  }
}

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

  /// Installs signal handlers without emitting `READY=1`.
  pub fn arm(&self) -> Result<(), ReloadErr> {
    self.backend.install_signals()
  }

  /// Emits initial status and `READY=1` notification.
  pub fn notify_ready(&self, status: &str) -> Result<bool, ReloadErr> {
    let _ = self.backend.notify_status(status);
    self.backend.notify_ready()
  }

  /// Installs signal handlers and emits initial status + ready notification.
  pub fn arm_and_ready(&self, status: &str) -> Result<bool, ReloadErr> {
    self.arm()?;
    self.notify_ready(status)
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
        &self.cfg.bin_path,
        &self.cfg.arg_li,
        prepare_handoff,
      ) {
        Ok(()) => ReloadOutcome::Reloaded,
        Err(err) => ReloadOutcome::ReloadAborted(err.to_string().into()),
      },
      Some(Signal::Shutdown) => {
        let _ = self.backend.shutdown_with_drain(&self.gate);
        ReloadOutcome::Shutdown
      }
    }
  }

  /// Asynchronous lifecycle signal poll that waits for wired in-flight work to drain
  /// up to `drain_timeout` before invoking `reexec_with`.
  pub async fn poll_once_async<F, W, Fut>(
    &self,
    stop: &Shutdown,
    active_inflight: F,
    reexec_with: W,
  ) -> ReloadOutcome
  where
    F: Fn() -> usize,
    W: FnOnce(&R, &Path, &[OsString]) -> Fut,
    Fut: Future<Output = Result<(), ReloadErr>>,
  {
    match self.backend.take_signal() {
      None => ReloadOutcome::Idle,
      Some(Signal::Reload) => {
        let _ = self.backend.notify_reloading();
        self.gate.begin_drain();
        let deadline = Instant::now() + self.cfg.drain_timeout;
        if self.gate.in_flight() > 0 {
          let rem = deadline.saturating_duration_since(Instant::now());
          if matches!(
            hio::select(stop.wait(), hio_exec::timeout(rem, self.gate.drained())).await,
            hio::Either::Left(())
          ) {
            self.gate.cancel_drain();
            return ReloadOutcome::Shutdown;
          }
        }
        while active_inflight() > 0 {
          if stop.hit() {
            self.gate.cancel_drain();
            return ReloadOutcome::Shutdown;
          }
          let rem = deadline.saturating_duration_since(Instant::now());
          if rem.is_zero() {
            break;
          }
          let step = rem.min(DRAIN_POLL_STEP);
          if matches!(
            hio::select(stop.wait(), hio_exec::sleep(step)).await,
            hio::Either::Left(())
          ) {
            self.gate.cancel_drain();
            return ReloadOutcome::Shutdown;
          }
        }
        let remaining = self.gate.in_flight().saturating_add(active_inflight());
        if remaining > 0 {
          warn!("sd_reload: active work remains before reload: remaining={remaining}");
        }
        match reexec_with(&self.backend, &self.cfg.bin_path, &self.cfg.arg_li).await {
          Ok(()) => ReloadOutcome::Reloaded,
          Err(err) => {
            self.gate.cancel_drain();
            ReloadOutcome::ReloadAborted(err.to_string().into())
          }
        }
      }
      Some(Signal::Shutdown) => {
        let _ = self.backend.shutdown_with_drain(&self.gate);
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

trait ReadyBridge {
  fn gate(&self) -> &DrainGate;
  fn notify_ready(&self, status: &str) -> Result<bool, ReloadErr>;
}

impl<R: GracefulReload> ReadyBridge for ReloadController<R> {
  fn gate(&self) -> &DrainGate {
    Self::gate(self)
  }

  fn notify_ready(&self, status: &str) -> Result<bool, ReloadErr> {
    Self::notify_ready(self, status)
  }
}

/// Armed reload watcher handle separating early signal installation from `READY=1`.
pub struct ReloadHandle {
  controller: Rc<dyn ReadyBridge>,
  ready_sent: Cell<bool>,
}

impl ReloadHandle {
  /// Wraps a [`ReloadController`] inside [`ReloadHandle`] for readiness emission.
  #[must_use]
  pub fn from_controller<R: GracefulReload + 'static>(controller: Rc<ReloadController<R>>) -> Self {
    Self {
      controller,
      ready_sent: Cell::new(false),
    }
  }

  /// Exposes the shared [`DrainGate`] guarding listener admission.
  #[inline]
  #[must_use]
  pub fn gate(&self) -> &DrainGate {
    self.controller.gate()
  }

  /// Emits `STATUS=<status>` and `READY=1` at most once after startup completes.
  pub fn mark_ready(&self, status: &str) -> Result<bool, ReloadErr> {
    if self.ready_sent.replace(true) {
      return Ok(false);
    }
    self.controller.notify_ready(status)
  }
}

/// Arms `sd_reload` signal handlers and spawns the Linux signal watcher loop
/// without emitting `READY=1` prematurely.
#[must_use]
pub fn arm_reload_watcher(
  stop: Shutdown,
  stop_tx_li: Vec<StopTx>,
  drain_timeout: Duration,
  reexec: Option<UnpinnedReexecClient>,
  stat_li: Option<Rc<RefCell<Vec<ServerStat>>>>,
) -> ReloadHandle {
  let controller = Rc::new(ReloadController::for_platform(ReloadCfg::from_env(drain_timeout)));
  if let Err(err) = controller.arm() {
    warn!("anydbd: graceful reload initialization failed: {err}");
  }

  #[cfg(target_os = "linux")]
  {
    let ctrl = Rc::clone(&controller);
    spawn_local(async move {
      loop {
        match select(sleep(SIGNAL_POLL_INTERVAL), stop.wait()).await {
          Either::Left(()) => {
            let active_inflight = || {
              stat_li.as_ref().map_or(0usize, |li| {
                li.borrow()
                  .iter()
                  .map(ServerStat::active)
                  .sum::<u64>()
                  .try_into()
                  .unwrap_or(usize::MAX)
              })
            };
            let outcome = ctrl
              .poll_once_async(&stop, active_inflight, |backend, bin_path, arg_li| {
                let pending = match reexec.as_ref() {
                  Some(client) => Ok((client.clone(), bin_path.to_path_buf(), arg_li.to_vec())),
                  None => Err(backend.reexec(bin_path, arg_li)),
                };
                async move {
                  match pending {
                    Ok((client, bin_path, arg_li)) => client.reexec(bin_path, arg_li).await,
                    Err(res) => res,
                  }
                }
              })
              .await;
            match outcome {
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
            }
          }
          Either::Right(()) => break,
        }
      }
    });
  }

  #[cfg(not(target_os = "linux"))]
  {
    let _ = (stop, stop_tx_li, reexec, stat_li);
  }

  ReloadHandle::from_controller(controller)
}

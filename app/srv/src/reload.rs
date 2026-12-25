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
use hio::spawn_local;
use hio::{
  Either, select,
  topo::{Topology, probe as probe_topo},
};
use hio_chan::{
  MAsyncRx, MAsyncTx, MTx, mpmc,
  oneshot::{self, OneshotTx},
};
use hio_conn::CoreStat as ServerStat;
use hio_exec::{Deadline, sleep, timeout_at};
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

  /// Emits status notification without duplicating `READY=1`.
  pub fn notify_status(&self, status: &str) -> Result<bool, ReloadErr> {
    self.backend.notify_status(status)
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
    self
      .poll_once_with_peers_async(stop, &[], active_inflight, reexec_with)
      .await
  }

  /// Asynchronous lifecycle signal poll coordinating [`DrainGate`] across core 0 and all peer
  /// worker cores plus aggregated [`ServerStat`] in-flight counters up to `drain_timeout`.
  pub async fn poll_once_with_peers_async<F, W, Fut>(
    &self,
    stop: &Shutdown,
    drain_tx_li: &[DrainTx],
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
        let mut peer_rx_li = Vec::with_capacity(drain_tx_li.len());
        for tx in drain_tx_li {
          let (reply_tx, reply_rx) = oneshot::channel();
          if tx
            .try_send(CoreDrainCmd::BeginDrain {
              deadline,
              reply: reply_tx,
            })
            .is_ok()
          {
            peer_rx_li.push(reply_rx);
          }
        }
        if self.gate.in_flight() > 0
          && matches!(
            select(
              stop.wait(),
              timeout_at(Deadline::Instant(deadline), self.gate.drained())
            )
            .await,
            Either::Left(())
          )
        {
          cancel_peer_drains(&self.gate, drain_tx_li);
          return ReloadOutcome::Shutdown;
        }
        while active_inflight() > 0 {
          if stop.hit() {
            cancel_peer_drains(&self.gate, drain_tx_li);
            return ReloadOutcome::Shutdown;
          }
          let rem = deadline.saturating_duration_since(Instant::now());
          if rem.is_zero() {
            break;
          }
          let step = rem.min(DRAIN_POLL_STEP);
          if matches!(select(stop.wait(), sleep(step)).await, Either::Left(())) {
            cancel_peer_drains(&self.gate, drain_tx_li);
            return ReloadOutcome::Shutdown;
          }
        }
        let mut peer_remaining = 0usize;
        for rx in peer_rx_li {
          match select(stop.wait(), timeout_at(Deadline::Instant(deadline), rx)).await {
            Either::Left(()) => {
              cancel_peer_drains(&self.gate, drain_tx_li);
              return ReloadOutcome::Shutdown;
            }
            Either::Right(Ok(Ok(cnt))) => {
              peer_remaining = peer_remaining.saturating_add(cnt);
            }
            Either::Right(Ok(Err(_)) | Err(_)) => {}
          }
        }
        let remaining = self
          .gate
          .in_flight()
          .saturating_add(peer_remaining)
          .saturating_add(active_inflight());
        if remaining > 0 {
          warn!("sd_reload: active work remains before reload: remaining={remaining}");
        }
        match reexec_with(&self.backend, &self.cfg.bin_path, &self.cfg.arg_li).await {
          Ok(()) => ReloadOutcome::Reloaded,
          Err(err) => {
            cancel_peer_drains(&self.gate, drain_tx_li);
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

fn cancel_peer_drains(gate: &DrainGate, drain_tx_li: &[DrainTx]) {
  gate.cancel_drain();
  for tx in drain_tx_li {
    let _ = tx.try_send(CoreDrainCmd::CancelDrain);
  }
}

/// Command sent from core 0 reload controller to worker cores to coordinate graceful drain.
pub enum CoreDrainCmd {
  BeginDrain {
    deadline: Instant,
    reply: OneshotTx<usize>,
  },
  CancelDrain,
}

/// Sender half for forwarding drain commands from core 0 to a worker core.
pub type DrainTx = MAsyncTx<mpmc::Ring<CoreDrainCmd>>;

/// Receiver half for a worker core's drain listener.
pub type DrainRx = MAsyncRx<mpmc::Ring<CoreDrainCmd>>;

/// Creates paired per-worker drain control channels (`core 0 -> worker cores`).
#[must_use]
pub fn drain_bus(worker_cnt: usize) -> (Vec<DrainTx>, Vec<DrainRx>) {
  let mut tx_li = Vec::with_capacity(worker_cnt);
  let mut rx_li = Vec::with_capacity(worker_cnt);
  for _ in 0..worker_cnt {
    let (tx, rx) = mpmc::bounded_async::<CoreDrainCmd>(4);
    tx_li.push(tx);
    rx_li.push(rx);
  }
  (tx_li, rx_li)
}

fn sum_stat_active(stat_li: &Rc<RefCell<Vec<ServerStat>>>) -> usize {
  stat_li
    .borrow()
    .iter()
    .map(ServerStat::active)
    .sum::<u64>()
    .try_into()
    .unwrap_or(usize::MAX)
}

/// Spawns a per-core drain listener driving that core's [`DrainGate`] and [`ServerStat`] active
/// counters on reload/cancel.
pub fn spawn_core_drain_agent(
  gate: DrainGate,
  stat_li: Option<Rc<RefCell<Vec<ServerStat>>>>,
  rx: DrainRx,
  stop: Shutdown,
) {
  hio::spawn_local(async move {
    loop {
      let cmd = match select(stop.wait(), rx.recv()).await {
        Either::Left(()) | Either::Right(Err(_)) => break,
        Either::Right(Ok(cmd)) => cmd,
      };
      match cmd {
        CoreDrainCmd::BeginDrain { deadline, reply } => {
          gate.begin_drain();
          let mut cancelled = false;
          let mut stopped = false;
          if gate.in_flight() > 0 {
            let drain_wait = timeout_at(Deadline::Instant(deadline), gate.drained());
            match select(stop.wait(), select(rx.recv(), drain_wait)).await {
              Either::Left(()) | Either::Right(Either::Left(Err(_))) => stopped = true,
              Either::Right(Either::Left(Ok(CoreDrainCmd::CancelDrain))) => cancelled = true,
              Either::Right(Either::Left(Ok(CoreDrainCmd::BeginDrain { reply: prev, .. }))) => {
                let _ = prev.send(gate.in_flight());
              }
              Either::Right(Either::Right(_)) => {}
            }
          }
          if !cancelled && !stopped {
            while stat_li.as_ref().is_some_and(|li| sum_stat_active(li) > 0) {
              let rem = deadline.saturating_duration_since(Instant::now());
              if rem.is_zero() {
                break;
              }
              let step = rem.min(DRAIN_POLL_STEP);
              match select(stop.wait(), select(rx.recv(), sleep(step))).await {
                Either::Left(()) | Either::Right(Either::Left(Err(_))) => {
                  stopped = true;
                  break;
                }
                Either::Right(Either::Left(Ok(CoreDrainCmd::CancelDrain))) => {
                  cancelled = true;
                  break;
                }
                Either::Right(Either::Left(Ok(CoreDrainCmd::BeginDrain {
                  reply: prev, ..
                }))) => {
                  let _ = prev.send(gate.in_flight());
                }
                Either::Right(Either::Right(())) => {}
              }
            }
          }
          let active = stat_li.as_ref().map_or(0, sum_stat_active);
          if cancelled || stopped {
            gate.cancel_drain();
          }
          let _ = reply.send(gate.in_flight().saturating_add(active));
          if stopped {
            break;
          }
        }
        CoreDrainCmd::CancelDrain => {
          gate.cancel_drain();
        }
      }
    }
  });
}

impl ReloadController<PlatformReload> {
  /// Builds a controller using the compiled target OS [`GracefulReload`] implementation.
  pub fn for_platform(cfg: ReloadCfg) -> Self {
    Self::new(platform(), cfg)
  }
}

/// Armed reload watcher handle separating early signal installation from `READY=1`.
pub struct ReloadHandle {
  controller: Rc<ReloadController<PlatformReload>>,
  ready_sent: Cell<bool>,
}

impl ReloadHandle {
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

  /// Emits `STATUS=<status>` and `READY=1` once, or updates `STATUS=<status>` if `READY=1`
  /// was already sent during pre-init boot.
  pub fn notify_status_ready(&self, status: &str) -> Result<bool, ReloadErr> {
    if self.ready_sent.replace(true) {
      return self.controller.notify_status(status);
    }
    self.controller.notify_ready(status)
  }

  /// Emits `STATUS=awaiting-init` and `READY=1` once when `admin_uds` is enabled and the node
  /// has not yet finished cluster initialization.
  pub(crate) fn notify_pre_init_if_needed(
    &self,
    has_admin_uds: bool,
    boot_ready: bool,
    stop: &Shutdown,
  ) {
    if has_admin_uds && !boot_ready && !stop.hit() {
      let _ = self.mark_ready("awaiting-init");
    }
  }
}

/// Arms `sd_reload` signal handlers and spawns the Linux signal watcher loop
/// without emitting `READY=1` prematurely.
#[must_use]
pub fn arm_reload_watcher(
  stop: Shutdown,
  stop_tx_li: Vec<StopTx>,
  drain_tx_li: Vec<DrainTx>,
  drain_timeout: Duration,
  reexec: Option<UnpinnedReexecClient>,
  stat_li: Option<Rc<RefCell<Vec<ServerStat>>>>,
) -> ReloadHandle {
  let controller = Rc::new(ReloadController::for_platform(ReloadCfg::from_env(
    drain_timeout,
  )));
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
            let active_inflight = || stat_li.as_ref().map_or(0usize, sum_stat_active);
            let outcome = ctrl
              .poll_once_with_peers_async(
                &stop,
                &drain_tx_li,
                active_inflight,
                |backend, bin_path, arg_li| {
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
                },
              )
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
    let _ = (stop, stop_tx_li, drain_tx_li, reexec, stat_li);
  }

  ReloadHandle {
    controller,
    ready_sent: Cell::new(false),
  }
}

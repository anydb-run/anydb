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
use hio::{
  Either, select,
  signal::{Control, ControlEvent},
  topo::{Topology, probe as probe_topo},
};
#[cfg(target_os = "linux")]
use hio::{signal::open_control, spawn_local};
use hio_chan::{
  CloseHandle, MAsyncRx, MAsyncTx, MTx, TrySendErr, mpmc,
  oneshot::{self, OneshotRx, OneshotTx},
};
use hio_conn::CoreStat as ServerStat;
use hio_exec::{Deadline, sleep, timeout_at};
use hio_trait::SignalDriver;
use log::warn;
use sd_reload::{DrainGate, Error as ReloadErr, GracefulReload, PlatformReload, Signal, platform};

use crate::{
  error::{Error, Result as SrvResult},
  server::bootstrap::StopTx,
};

const DEFAULT_BIN_PATH: &str = "/opt/bin/anydbd";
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
  async fn call<T>(
    &self,
    make_cmd: impl FnOnce(OneshotTx<T>) -> ReexecCmd,
  ) -> Result<T, io::Error> {
    let (reply_tx, reply_rx) = oneshot::channel();
    if self.tx.try_send(make_cmd(reply_tx)).is_err() {
      return Err(io::Error::other("unpinned reexec worker is unavailable"));
    }
    reply_rx
      .await
      .map_err(|_| io::Error::other("unpinned reexec worker closed before replying"))
  }

  /// Executes `PlatformReload::reexec` on the unpinned thread so `execve`
  /// preserves the full process CPU affinity mask instead of a 1-CPU worker mask.
  pub async fn reexec(&self, bin_path: PathBuf, arg_li: Vec<OsString>) -> Result<(), ReloadErr> {
    self
      .call(|reply| ReexecCmd::Exec {
        bin_path,
        arg_li,
        reply,
      })
      .await
      .map_err(ReloadErr::Io)?
  }

  /// Queries how many CPUs the unpinned reload thread can see via `PlatTopo::probe`.
  pub async fn probe_allowed_cpu_cnt(&self) -> Result<usize, String> {
    self
      .call(|reply| ReexecCmd::ProbeCpuCnt { reply })
      .await
      .map_err(|err| err.to_string())?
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
              let _ = reply.send(platform().reexec(&bin_path, &arg_li));
            }
            ReexecCmd::ProbeCpuCnt { reply } => {
              let _ = reply.send(
                probe_topo()
                  .map(|t| t.allowed_cpu_li().len())
                  .map_err(|e| e.to_string()),
              );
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

/// Resolves target `reexec` executable (`cli_bin_path` -> `argv0` -> `current_exe` -> `fallback`).
#[must_use]
pub fn resolve_reexec_bin_from(
  cli_bin_path: Option<PathBuf>,
  argv0: Option<PathBuf>,
  current_exe: Option<PathBuf>,
  fallback: &Path,
) -> PathBuf {
  cli_bin_path
    .and_then(usable_bin_path)
    .or_else(|| argv0.and_then(usable_bin_path))
    .or_else(|| current_exe.and_then(usable_bin_path))
    .unwrap_or_else(|| fallback.to_path_buf())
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
  /// Resolves `bin_path` and `arg_li` from the current process environment,
  /// stripping any trailing ` (deleted)` suffix after an in-place upgrade.
  pub fn from_env(drain_timeout: Duration) -> Self {
    let mut args = env::args_os();
    let argv0 = args.next().map(PathBuf::from);
    let bin_path = resolve_reexec_bin_from(
      None,
      argv0,
      env::current_exe().ok(),
      Path::new(DEFAULT_BIN_PATH),
    );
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
      Some(signal) => {
        self
          .handle_signal_async(signal, stop, drain_tx_li, active_inflight, reexec_with)
          .await
      }
    }
  }

  /// Processes an explicit lifecycle [`Signal`] asynchronously across core 0
  /// and all peer worker cores up to `drain_timeout`.
  pub async fn handle_signal_async<F, W, Fut>(
    &self,
    signal: Signal,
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
    if matches!(signal, Signal::Shutdown) {
      let _ = self.backend.shutdown_with_drain(&self.gate);
      return ReloadOutcome::Shutdown;
    }
    let _ = self.backend.notify_reloading();
    self.gate.begin_drain();
    let deadline = Instant::now() + self.cfg.drain_timeout;
    let peer_rx_li: Vec<_> = drain_tx_li
      .iter()
      .map(|tx| (tx.begin_drain(deadline), tx))
      .collect();
    if !matches!(
      wait_gate_and_inflight_until(&self.gate, stop, None, deadline, &active_inflight).await,
      DrainWaitOutcome::Finished
    ) {
      cancel_peer_drains(&self.gate, drain_tx_li);
      return ReloadOutcome::Shutdown;
    }
    let mut peer_remaining = 0usize;
    for (rx, tx) in peer_rx_li {
      let done = select(rx, tx.alive_rx.recv());
      match select(stop.wait(), timeout_at(Deadline::Instant(deadline), done)).await {
        Either::Left(()) => {
          cancel_peer_drains(&self.gate, drain_tx_li);
          return ReloadOutcome::Shutdown;
        }
        Either::Right(Ok(Either::Left(Ok(cnt)))) => {
          peer_remaining = peer_remaining.saturating_add(cnt);
        }
        Either::Right(Ok(Either::Left(Err(_)) | Either::Right(_)) | Err(_)) => {}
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
}

fn cancel_peer_drains(gate: &DrainGate, drain_tx_li: &[DrainTx]) {
  gate.cancel_drain();
  for tx in drain_tx_li {
    tx.cancel_drain();
  }
}

enum CoreDrainCmd {
  BeginDrain {
    deadline: Instant,
    reply: OneshotTx<usize>,
  },
  CancelDrain,
}

/// Non-lossy state-coalescing sender half forwarding the latest drain state
/// (`BeginDrain` or `CancelDrain`) from core 0 to a worker core.
#[derive(Clone)]
pub struct DrainTx {
  cmd_tx: MAsyncTx<mpmc::One<CoreDrainCmd>>,
  cmd_evict: MAsyncRx<mpmc::One<CoreDrainCmd>>,
  alive_rx: MAsyncRx<mpmc::Null>,
}

impl DrainTx {
  /// Returns `true` while the target worker core's [`DrainRx`] is still open.
  #[must_use]
  pub fn is_alive(&self) -> bool {
    !self.alive_rx.is_closed()
  }

  fn push(&self, mut cmd: CoreDrainCmd) -> bool {
    if !self.is_alive() {
      return false;
    }
    loop {
      match self.cmd_tx.try_send(cmd) {
        Ok(()) => return true,
        Err(TrySendErr::Full(returned)) => {
          // Evict unread stale command so the latest authoritative transition replaces it.
          let _ = self.cmd_evict.try_recv();
          cmd = returned;
        }
        Err(TrySendErr::Closed(_)) => return false,
      }
    }
  }

  /// Transitions the target worker core into draining until `deadline`.
  #[must_use]
  pub fn begin_drain(&self, deadline: Instant) -> OneshotRx<usize> {
    let (reply_tx, reply_rx) = oneshot::channel();
    let _ = self.push(CoreDrainCmd::BeginDrain {
      deadline,
      reply: reply_tx,
    });
    reply_rx
  }

  /// Transitions the target worker core back to open (`cancel_drain`).
  pub fn cancel_drain(&self) {
    let _ = self.push(CoreDrainCmd::CancelDrain);
  }
}

/// Receiver half for a worker core's coalesced drain state listener.
#[derive(Clone)]
pub struct DrainRx {
  cmd_rx: MAsyncRx<mpmc::One<CoreDrainCmd>>,
  _alive_guard: CloseHandle<mpmc::Null>,
}

/// Creates paired per-worker coalescing drain state channels (`core 0 -> worker cores`).
#[must_use]
pub fn drain_bus(worker_cnt: usize) -> (Vec<DrainTx>, Vec<DrainRx>) {
  (0..worker_cnt)
    .map(|_| {
      let (cmd_tx, cmd_rx) = mpmc::one_async::<CoreDrainCmd>();
      let (alive_guard, alive_rx) = mpmc::null_async();
      (
        DrainTx {
          cmd_tx,
          cmd_evict: cmd_rx.clone(),
          alive_rx,
        },
        DrainRx {
          cmd_rx,
          _alive_guard: alive_guard,
        },
      )
    })
    .unzip()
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

enum DrainWaitOutcome {
  Finished,
  Stopped,
  Cmd(CoreDrainCmd),
}

async fn await_drain_or_preempt<F, T>(
  stop: &Shutdown,
  rx: Option<&DrainRx>,
  step: F,
) -> Option<DrainWaitOutcome>
where
  F: Future<Output = T>,
{
  let next_cmd = async {
    match rx {
      Some(peer_rx) => peer_rx.cmd_rx.recv().await.ok(),
      None => core::future::pending().await,
    }
  };
  match select(stop.wait(), select(next_cmd, step)).await {
    Either::Left(()) | Either::Right(Either::Left(None)) => Some(DrainWaitOutcome::Stopped),
    Either::Right(Either::Left(Some(cmd))) => Some(DrainWaitOutcome::Cmd(cmd)),
    Either::Right(Either::Right(_)) => None,
  }
}

async fn wait_gate_and_inflight_until<F>(
  gate: &DrainGate,
  stop: &Shutdown,
  rx: Option<&DrainRx>,
  deadline: Instant,
  active_inflight: &F,
) -> DrainWaitOutcome
where
  F: Fn() -> usize,
{
  if stop.hit() {
    return DrainWaitOutcome::Stopped;
  }
  if gate.in_flight() > 0
    && let Some(early) = await_drain_or_preempt(
      stop,
      rx,
      timeout_at(Deadline::Instant(deadline), gate.drained()),
    )
    .await
  {
    return early;
  }
  while active_inflight() > 0 {
    if stop.hit() {
      return DrainWaitOutcome::Stopped;
    }
    let rem = deadline.saturating_duration_since(Instant::now());
    if rem.is_zero() {
      break;
    }
    if let Some(early) = await_drain_or_preempt(stop, rx, sleep(rem.min(DRAIN_POLL_STEP))).await {
      return early;
    }
  }
  DrainWaitOutcome::Finished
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
    let active_fn = || stat_li.as_ref().map_or(0, sum_stat_active);
    loop {
      let Either::Right(Ok(cmd)) = select(stop.wait(), rx.cmd_rx.recv()).await else {
        break;
      };
      match cmd {
        CoreDrainCmd::BeginDrain {
          mut deadline,
          mut reply,
        } => {
          gate.begin_drain();
          let (release_gate, stopped) = loop {
            match wait_gate_and_inflight_until(&gate, &stop, Some(&rx), deadline, &active_fn).await
            {
              DrainWaitOutcome::Finished => break (false, false),
              DrainWaitOutcome::Stopped => break (true, true),
              DrainWaitOutcome::Cmd(CoreDrainCmd::CancelDrain) => break (true, false),
              DrainWaitOutcome::Cmd(CoreDrainCmd::BeginDrain {
                deadline: next_deadline,
                reply: next_reply,
              }) => {
                let _ = reply.send(gate.in_flight().saturating_add(active_fn()));
                deadline = next_deadline;
                reply = next_reply;
              }
            }
          };
          if release_gate {
            gate.cancel_drain();
          }
          let _ = reply.send(gate.in_flight().saturating_add(active_fn()));
          if stopped {
            break;
          }
        }
        CoreDrainCmd::CancelDrain => gate.cancel_drain(),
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

/// Shared coordinator references passed to [`run_reload_watcher_loop`].
pub struct ReloadWatcherCtx<'a> {
  /// Process-wide shutdown latch.
  pub stop: &'a Shutdown,
  /// Per-core stop bus fanout targets.
  pub stop_tx_li: &'a [StopTx],
  /// Per-core coalesced drain channels.
  pub drain_tx_li: &'a [DrainTx],
  /// Core 0 active connection metrics inspected during drain.
  pub stat_li: Option<&'a Rc<RefCell<Vec<ServerStat>>>>,
}

/// Awaits reload and shutdown events from `sig_ctrl` without idle timer polling.
pub async fn run_reload_watcher_loop<R, D, W, Fut>(
  ctrl: &ReloadController<R>,
  mut sig_ctrl: Control<D>,
  ctx: ReloadWatcherCtx<'_>,
  mut reexec_with: W,
) where
  R: GracefulReload,
  D: SignalDriver,
  W: FnMut(&R, &Path, &[OsString]) -> Fut,
  Fut: Future<Output = Result<(), ReloadErr>>,
{
  let active_inflight = || ctx.stat_li.map_or(0usize, sum_stat_active);
  loop {
    let ev = match select(sig_ctrl.recv(), ctx.stop.wait()).await {
      Either::Left(Ok(ev)) => ev,
      Either::Left(Err(err)) => {
        warn!("anydbd: graceful reload signal stream closed: {err}");
        break;
      }
      Either::Right(()) => break,
    };
    let sig = match ev {
      ControlEvent::Reload => Signal::Reload,
      ControlEvent::Shutdown(_) => Signal::Shutdown,
    };
    let out = ctrl
      .handle_signal_async(
        sig,
        ctx.stop,
        ctx.drain_tx_li,
        active_inflight,
        |b, p, a| reexec_with(b, p, a),
      )
      .await;
    match out {
      ReloadOutcome::Idle => {}
      ReloadOutcome::Reloaded => break,
      ReloadOutcome::ReloadAborted(reason) => {
        warn!("anydbd: graceful reload aborted, staying online: {reason}");
      }
      ReloadOutcome::Shutdown => {
        ctx.stop.trigger();
        ctx.stop_tx_li.iter().for_each(|tx| drop(tx.try_send(())));
        break;
      }
    }
  }
  if let Err(err) = sig_ctrl.close() {
    warn!("anydbd: failed to close reload signal watcher: {err}");
  }
}

/// Arms event-driven signal handlers and spawns the Linux signal watcher loop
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

  #[cfg(target_os = "linux")]
  match open_control() {
    Ok(sig_ctrl) => {
      let ctrl = Rc::clone(&controller);
      spawn_local(async move {
        let ctx = ReloadWatcherCtx {
          stop: &stop,
          stop_tx_li: &stop_tx_li,
          drain_tx_li: &drain_tx_li,
          stat_li: stat_li.as_ref(),
        };
        run_reload_watcher_loop(&ctrl, sig_ctrl, ctx, |backend, bin_path, arg_li| {
          let direct = reexec.is_none().then(|| backend.reexec(bin_path, arg_li));
          let client = reexec.clone();
          let (path, args) = (bin_path.to_path_buf(), arg_li.to_vec());
          async move {
            match client {
              Some(c) => c.reexec(path, args).await,
              None => direct.unwrap_or(Err(ReloadErr::UnsupportedPlatform)),
            }
          }
        })
        .await;
      });
    }
    Err(err) => warn!("anydbd: graceful reload signal watcher unavailable: {err}"),
  }

  #[cfg(not(target_os = "linux"))]
  {
    if let Err(err) = controller.arm() {
      warn!("anydbd: graceful reload initialization failed: {err}");
    }
    let _ = (stop, stop_tx_li, drain_tx_li, reexec, stat_li);
  }

  ReloadHandle {
    controller,
    ready_sent: Cell::new(false),
  }
}

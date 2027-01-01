//! Cross-platform graceful reload controller backed by `sd_reload::GracefulReload`.
//!
//! Linux uses `LinuxReload` (systemd notifications, POSIX signals, and in-place
//! `execve`). Other platforms use `WarnReload`, emitting a single clear startup
//! warning without interrupting service boot or tests.

use core::{
  cell::{Cell, RefCell},
  future::{Future, pending},
  time::Duration,
};
use std::{
  env,
  ffi::OsString,
  path::{Path, PathBuf},
  rc::Rc,
  time::Instant,
};

use anydb_net::Shutdown;
use hio_chan::{
  CloseHandle, MAsyncRx, MAsyncTx, TrySendErr, mpmc,
  oneshot::{self, OneshotRx, OneshotTx},
};
use hio_conn::{CoreStat as ServerStat, CoreStatZeroGuard};
use hio_exec::{Deadline, Either, select, timeout, timeout_at, try_now_ns};
#[cfg(target_os = "linux")]
use hio_exec::{cold_pin, spawn_local};
#[cfg(target_os = "linux")]
use hio_signal::SignalError;
use hio_signal::{Control, ControlEvent};
use hio_trait::SignalDriver;
use log::warn;
use sd_reload::{DrainGate, Error as ReloadErr, GracefulReload, PlatformReload, Signal, platform};
pub use sd_reload::{resolve_reexec_bin_from, strip_deleted_suffix, usable_bin_path};

mod reexec;
pub use reexec::{UnpinnedReexecClient, UnpinnedReexecGuard};

pub use crate::config::ConfReloadGuard;
use crate::{
  role::CompiledRoleMask,
  server::{bootstrap::StopTx, hook::GateIdleWake},
};

const DEFAULT_BIN_PATH: &str = "/opt/bin/anydbd";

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
  /// Resolves `bin_path` and `arg_li` from the environment, stripping ` (deleted)` suffixes.
  pub fn from_env(drain_timeout: Duration) -> Self {
    let mut args = env::args_os();
    let argv0 = args.next().map(PathBuf::from);
    let exe = env::current_exe().ok();
    let bin_path = resolve_reexec_bin_from(None, argv0, exe, Path::new(DEFAULT_BIN_PATH));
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
  Idle,
  Reloaded,
  ReloadAborted(Box<str>),
  Shutdown,
}

/// Stateful controller coordinating `GracefulReload` signals with [`DrainGate`].
pub struct ReloadController<R: GracefulReload> {
  backend: R,
  gate: DrainGate,
  cfg: ReloadCfg,
  stat_li: Option<CoreStatLi>,
  conf_guard: Option<ConfReloadGuard>,
  conf_guard_err: Option<String>,
}

impl<R: GracefulReload> ReloadController<R> {
  /// Builds a controller over an explicit [`GracefulReload`] backend.
  pub fn new(backend: R, cfg: ReloadCfg) -> Self {
    Self {
      backend,
      gate: DrainGate::new(),
      cfg,
      stat_li: None,
      conf_guard: None,
      conf_guard_err: None,
    }
  }

  /// Attaches a `--conf-dir` baseline guard to validate reloads before draining or `reexec`.
  #[must_use]
  pub fn with_conf_reload_guard(mut self, guard: ConfReloadGuard) -> Self {
    self.conf_guard = Some(guard);
    self.conf_guard_err = None;
    self
  }

  #[must_use]
  fn with_conf_reload_error(mut self, err: String) -> Self {
    self.conf_guard_err = Some(err);
    self
  }

  fn check_conf_guard(&self) -> Option<ReloadOutcome> {
    if let Some(reason) = &self.conf_guard_err {
      warn!("anydbd: graceful reload rejected, staying online: {reason}");
      return Some(ReloadOutcome::ReloadAborted(reason.as_str().into()));
    }
    if let Some(guard) = &self.conf_guard
      && let Err(reason) = guard.validate_reload()
    {
      warn!("anydbd: graceful reload rejected, staying online: {reason}");
      return Some(ReloadOutcome::ReloadAborted(reason.into()));
    }
    None
  }

  /// Attaches a per-core [`ServerStat`] list so zero-transitions wake the drain
  /// wait directly without waiting for a post-park hook.
  #[must_use]
  pub fn with_stat_li(mut self, stat_li: CoreStatLi) -> Self {
    self.stat_li = Some(stat_li);
    self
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

  /// Inspects pending lifecycle signals and executes drain/reload/shutdown transitions.
  pub fn poll_once<F>(&self, prepare_handoff: F) -> ReloadOutcome
  where
    F: FnOnce() -> Result<(), ReloadErr>,
  {
    match self.backend.take_signal() {
      None => ReloadOutcome::Idle,
      Some(Signal::Reload) => {
        if let Some(aborted) = self.check_conf_guard() {
          return aborted;
        }
        match self.backend.reload_with_drain(
          &self.gate,
          &self.cfg.bin_path,
          &self.cfg.arg_li,
          prepare_handoff,
        ) {
          Ok(()) => ReloadOutcome::Reloaded,
          Err(err) => ReloadOutcome::ReloadAborted(err.to_string().into()),
        }
      }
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
    self
      .handle_signal_with_stat_async(
        signal,
        SignalDrainCtx {
          stop,
          drain_tx_li,
          stat_li: self.stat_li.as_ref(),
        },
        active_inflight,
        reexec_with,
      )
      .await
  }

  async fn handle_signal_with_stat_async<F, W, Fut>(
    &self,
    signal: Signal,
    ctx: SignalDrainCtx<'_>,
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
    if let Some(aborted) = self.check_conf_guard() {
      return aborted;
    }
    let _ = self.backend.notify_reloading();
    self.gate.begin_drain();
    let drain_timeout = self.cfg.drain_timeout;
    let deadline_ns = try_now_ns()
      .ok()
      .map(|now| now.saturating_add(u64::try_from(drain_timeout.as_nanos()).unwrap_or(u64::MAX)));
    let deadline = Instant::now() + drain_timeout;
    let peer_rx_li: Vec<_> = ctx
      .drain_tx_li
      .iter()
      .map(|t| (t.begin_drain(deadline), t))
      .collect();
    let target = DrainWaitTarget {
      gate: &self.gate,
      stop: ctx.stop,
      rx: None,
      stat_li: ctx.stat_li,
    };
    if !matches!(
      wait_gate_and_inflight_for(target, drain_timeout, &active_inflight).await,
      DrainWaitOutcome::Finished
    ) {
      cancel_peer_drains(&self.gate, ctx.drain_tx_li);
      return ReloadOutcome::Shutdown;
    }
    let mut peer_rem = 0usize;
    for (rx, tx) in peer_rx_li {
      let done = select(rx, tx.alive_rx.recv());
      let timed_done = async {
        match deadline_ns {
          Some(ns) => timeout_at(Deadline::Ns(ns), done).await,
          None => timeout_at(Deadline::Instant(deadline), done).await,
        }
      };
      match select(ctx.stop.wait(), timed_done).await {
        Either::Left(()) => {
          cancel_peer_drains(&self.gate, ctx.drain_tx_li);
          return ReloadOutcome::Shutdown;
        }
        Either::Right(Ok(Either::Left(Ok(cnt)))) => peer_rem = peer_rem.saturating_add(cnt),
        Either::Right(Ok(Either::Left(Err(_)) | Either::Right(_)) | Err(_)) => {}
      }
    }
    let rem = self
      .gate
      .in_flight()
      .saturating_add(peer_rem)
      .saturating_add(active_inflight());
    if rem > 0 {
      warn!("sd_reload: active work remains before reload: remaining={rem}");
    }
    match reexec_with(&self.backend, &self.cfg.bin_path, &self.cfg.arg_li).await {
      Ok(()) => ReloadOutcome::Reloaded,
      Err(err) => {
        cancel_peer_drains(&self.gate, ctx.drain_tx_li);
        ReloadOutcome::ReloadAborted(err.to_string().into())
      }
    }
  }
}

struct SignalDrainCtx<'a> {
  stop: &'a Shutdown,
  drain_tx_li: &'a [DrainTx],
  stat_li: Option<&'a CoreStatLi>,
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

/// Shared per-core active session counter list observed during graceful drain.
pub type CoreStatLi = Rc<RefCell<Vec<ServerStat>>>;

fn sum_stat_active(stat_li: &CoreStatLi) -> usize {
  usize::try_from(stat_li.borrow().iter().map(ServerStat::active).sum::<u64>())
    .unwrap_or(usize::MAX)
}

enum DrainWaitOutcome {
  Finished,
  Stopped,
  Cmd(CoreDrainCmd),
}

fn attach_zero_guards(
  stat_li: Option<&CoreStatLi>,
  gate: &DrainGate,
  guards: &mut Vec<CoreStatZeroGuard>,
) {
  let Some(li) = stat_li else {
    return;
  };
  let borrowed = li.borrow();
  for stat in borrowed.iter().skip(guards.len()) {
    let notify_gate = gate.clone();
    guards.push(stat.on_active_zero(Rc::new(move || {
      notify_gate.notify_idle_progress();
    })));
  }
}

struct DrainWaitTarget<'a> {
  gate: &'a DrainGate,
  stop: &'a Shutdown,
  rx: Option<&'a DrainRx>,
  stat_li: Option<&'a CoreStatLi>,
}

async fn wait_gate_and_inflight_for<F>(
  target: DrainWaitTarget<'_>,
  drain_timeout: Duration,
  active_inflight: &F,
) -> DrainWaitOutcome
where
  F: Fn() -> usize,
{
  if target.stop.hit() {
    return DrainWaitOutcome::Stopped;
  }
  let wait_body = async {
    if target.gate.in_flight() > 0 {
      target.gate.drained().await;
    }
    if active_inflight() == 0 {
      return;
    }
    let mut zero_guards = Vec::new();
    attach_zero_guards(target.stat_li, target.gate, &mut zero_guards);
    if active_inflight() == 0 {
      return;
    }
    // Keep a post-park wake fallback for uninstrumented external counters; the
    // single outer `timeout` bounds the entire wait with zero baseline drift.
    let wake = GateIdleWake::register(target.gate);
    loop {
      attach_zero_guards(target.stat_li, target.gate, &mut zero_guards);
      if active_inflight() == 0 {
        return;
      }
      match select(target.gate.wait_idle(active_inflight), wake.wait()).await {
        Either::Left(()) => return,
        Either::Right(()) => {
          if active_inflight() == 0 {
            return;
          }
          hio_exec::yield_now().await;
        }
      }
    }
  };
  let next_cmd = async {
    if let Some(peer_rx) = target.rx {
      peer_rx.cmd_rx.recv().await.ok()
    } else {
      pending().await
    }
  };
  match select(
    target.stop.wait(),
    select(next_cmd, timeout(drain_timeout, wait_body)),
  )
  .await
  {
    Either::Left(()) | Either::Right(Either::Left(None)) => DrainWaitOutcome::Stopped,
    Either::Right(Either::Left(Some(cmd))) => DrainWaitOutcome::Cmd(cmd),
    Either::Right(Either::Right(Ok(()) | Err(_))) => DrainWaitOutcome::Finished,
  }
}

/// Spawns a per-core drain listener driving that core's [`DrainGate`] and [`ServerStat`] active
/// counters on reload/cancel.
pub fn spawn_core_drain_agent(
  gate: DrainGate,
  stat_li: Option<Rc<RefCell<Vec<ServerStat>>>>,
  rx: DrainRx,
  stop: Shutdown,
) {
  hio_exec::spawn_local(async move {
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
            let drain_timeout = deadline.saturating_duration_since(Instant::now());
            let target = DrainWaitTarget {
              gate: &gate,
              stop: &stop,
              rx: Some(&rx),
              stat_li: stat_li.as_ref(),
            };
            match wait_gate_and_inflight_for(target, drain_timeout, &active_fn).await {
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

  /// Emits `STATUS=awaiting-init` and `READY=1` once prior to cluster init when `admin_uds` is set.
  pub(crate) fn notify_pre_init_if_needed(&self, has_uds: bool, ready: bool, stop: &Shutdown) {
    if has_uds && !ready && !stop.hit() {
      let _ = self.mark_ready("awaiting-init");
    }
  }
}

/// Shared coordinator references passed to [`run_reload_watcher_loop`].
pub struct ReloadWatcherCtx<'a> {
  pub stop: &'a Shutdown,
  pub stop_tx_li: &'a [StopTx],
  pub drain_tx_li: &'a [DrainTx],
  pub stat_li: Option<&'a CoreStatLi>,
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
    match ctrl
      .handle_signal_with_stat_async(
        sig,
        SignalDrainCtx {
          stop: ctx.stop,
          drain_tx_li: ctx.drain_tx_li,
          stat_li: ctx.stat_li.or(ctrl.stat_li.as_ref()),
        },
        active_inflight,
        |b, p, a| reexec_with(b, p, a),
      )
      .await
    {
      ReloadOutcome::Idle => {}
      ReloadOutcome::Reloaded => break,
      ReloadOutcome::ReloadAborted(reason) => {
        warn!("anydbd: graceful reload aborted, staying online: {reason}");
      }
      ReloadOutcome::Shutdown => {
        ctx.stop.trigger();
        for tx in ctx.stop_tx_li {
          let _ = tx.try_send(());
        }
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
  let reload_cfg = ReloadCfg::from_env(drain_timeout);
  let mut controller = ReloadController::for_platform(reload_cfg.clone());
  match ConfReloadGuard::capture_from_args(&reload_cfg.arg_li, CompiledRoleMask::current()) {
    Ok(Some(guard)) => controller = controller.with_conf_reload_guard(guard),
    Ok(None) => {}
    Err(err) => {
      warn!("anydbd: reload baseline capture failed: {err}");
      controller = controller.with_conf_reload_error(err.to_string());
    }
  }
  let controller = Rc::new(controller);

  #[cfg(target_os = "linux")]
  match hio::try_current_driver()
    .ok_or(SignalError::NoRuntime)
    .and_then(Control::open)
  {
    Ok(sig_ctrl) => {
      let ctrl = Rc::clone(&controller);
      spawn_local(cold_pin(move || async move {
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
              None => match direct {
                Some(res) => res,
                None => Err(ReloadErr::UnsupportedPlatform),
              },
            }
          }
        })
        .await;
      }));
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

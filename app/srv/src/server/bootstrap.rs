//! Shared daemon lifecycle: admin endpoint, shutdown fan-out and drain.
//!
//! Every engine combination runs through this one skeleton. The single event
//! loop mode (`serve`) and the pinned core mode (`topology_until`) differ only
//! in how they schedule workers; the admin endpoint, the signal fan-out, the
//! per-core stat publication and the bounded drain all come from here.

use core::{
  cell::RefCell,
  future::{Future, poll_fn},
  net::SocketAddr,
  pin::{Pin, pin},
  task::Poll,
  time::Duration,
};
use std::rc::Rc;

use anydb_net::Shutdown;
use anydb_runtime::RuntimeMetric;
use hio::{Either, JoinHandle, select, spawn_local};
use hio_chan::{MAsyncRx, MAsyncTx, mpmc};
use hio_conn::CoreStat as ServerStat;
use hio_exec::timeout;

use crate::{
  admin::{
    CoreStatReport, MetricsSnapshot,
    http::{AdminState, serve_with_report_and_usage},
  },
  config::DaemonCfg,
  error::{Error, Result},
};

/// Extra wait granted beyond `shutdown_grace_ms` for the inner drain to finish.
const DRAIN_HEADROOM_MS: u64 = 2_000;
/// Stat bus capacity reserved per worker core.
const STAT_BUS_SLOT_PER_WORKER: usize = 16;

/// One spawned listener task and the result it reports.
pub type ListenerHandle = JoinHandle<Result<()>>;

/// One spawned worker task whose failure is recorded through its bootstrap.
pub type WorkerHandle = JoinHandle<()>;

/// Sender half of the internal stop bus.
pub type StopTx = MAsyncTx<mpmc::One<()>>;

/// Receiver half of the internal stop bus.
pub type StopRx = MAsyncRx<mpmc::One<()>>;

/// Sender half of the per-core stat bus.
pub type StatTx = MAsyncTx<mpmc::Ring<CoreStatReport>>;

/// Receiver half of the per-core stat bus.
pub type StatRx = MAsyncRx<mpmc::Ring<CoreStatReport>>;

/// Shared lifecycle state of one daemon topology.
pub struct ServerBootstrap {
  /// Configured worker core count.
  worker_cnt: usize,
  /// Shutdown latch shared by every task of the topology.
  stop: Shutdown,
  /// Runtime counters of the owning core.
  metric: Rc<RuntimeMetric>,
  /// Per-listener connection counters shared with the admin endpoint.
  stat_li: Rc<RefCell<Vec<ServerStat>>>,
  /// First fatal admin failure.
  admin_error: Rc<RefCell<Option<Error>>>,
  /// First fatal worker failure.
  failure: Rc<RefCell<Option<Error>>>,
  /// Task serving the admin endpoint, awaited during the shutdown drain.
  admin_handle: RefCell<Option<JoinHandle<()>>>,
  /// Creation-time org timeout template, if configured.
  default_org_timeout_ms: Option<u64>,
  /// Grace period before a drain aborts sessions.
  shutdown_grace_ms: u64,
}

impl ServerBootstrap {
  /// Builds the shared lifecycle of `cfg` on the given shutdown latch.
  pub fn new(cfg: &DaemonCfg, stop: Shutdown, metric: Rc<RuntimeMetric>) -> Self {
    let ms = cfg.engine.default_org_timeout.statement_ms;
    Self {
      worker_cnt: cfg.engine.worker_core_cnt.max(1),
      stop,
      metric,
      stat_li: Rc::new(RefCell::new(Vec::new())),
      admin_error: Rc::new(RefCell::new(None)),
      failure: Rc::new(RefCell::new(None)),
      admin_handle: RefCell::new(None),
      default_org_timeout_ms: (ms != 0).then_some(ms),
      shutdown_grace_ms: cfg.shutdown_grace_ms,
    }
  }

  /// Overrides the worker core count using the resolved topology CPU count (`IF01`).
  #[must_use]
  pub fn with_worker_cnt(mut self, worker_cnt: usize) -> Self {
    self.worker_cnt = worker_cnt.max(1);
    self
  }

  /// Configured worker core count.
  #[inline]
  pub fn worker_cnt(&self) -> usize {
    self.worker_cnt
  }

  /// Shutdown latch shared by every task of the topology.
  #[inline]
  pub fn stop(&self) -> &Shutdown {
    &self.stop
  }

  /// Runtime counters of the owning core.
  #[inline]
  pub fn metric(&self) -> &Rc<RuntimeMetric> {
    &self.metric
  }

  /// Per-listener connection counters shared with the admin endpoint.
  #[inline]
  pub fn stat_li(&self) -> &Rc<RefCell<Vec<ServerStat>>> {
    &self.stat_li
  }

  /// Failure slot every worker records its first error into.
  #[inline]
  pub fn failure_handle(&self) -> Rc<RefCell<Option<Error>>> {
    Rc::clone(&self.failure)
  }

  /// Builds the metrics snapshot of `node_id` for the admin endpoint.
  pub fn snapshot(&self, node_id: u32, infra_core_cnt: usize) -> Rc<RefCell<MetricsSnapshot>> {
    Rc::new(RefCell::new(MetricsSnapshot {
      node_id,
      infra_core_cnt,
      worker_core_cnt: self.worker_cnt,
      default_org_timeout_ms: self.default_org_timeout_ms,
      ..MetricsSnapshot::default()
    }))
  }

  /// Spawns the admin listener and records its first fatal failure.
  pub fn spawn_admin(&self, addr: SocketAddr, state: AdminState) {
    let handle = spawn_admin_task(addr, state, self.stop.clone(), Rc::clone(&self.admin_error));
    *self.admin_handle.borrow_mut() = Some(handle);
  }

  /// First fatal admin failure, if any.
  pub fn take_admin_error(&self) -> Option<Error> {
    self.admin_error.borrow_mut().take()
  }

  /// First fatal worker failure, if any.
  pub fn take_failure(&self) -> Option<Error> {
    self.failure.borrow_mut().take()
  }

  /// Awaits every worker and, within the shutdown grace, the admin drain.
  pub async fn drain_under_grace(&self, handle_li: Vec<WorkerHandle>) {
    let stop = self.stop.clone();
    let failure = Rc::clone(&self.failure);
    let admin_handle = self.admin_handle.borrow_mut().take();
    let drain = async move {
      for handle in handle_li {
        if let Err(err) = handle.await {
          stop.trigger();
          let mut slot = failure.borrow_mut();
          if slot.is_none() {
            *slot = Some(Error::Server(err.to_string()));
          }
        }
      }
      // The admin endpoint exits only after its accept loop stops and every
      // in-flight request finishes, so awaiting it here keeps `/metrics`
      // responses from being truncated by runtime destruction.
      if let Some(handle) = admin_handle
        && let Err(err) = handle.await
      {
        stop.trigger();
        let mut slot = failure.borrow_mut();
        if slot.is_none() {
          *slot = Some(Error::Server(err.to_string()));
        }
      }
    };
    let mut drain = pin!(drain);
    if matches!(select(self.stop.wait(), &mut drain).await, Either::Left(())) {
      // `Server::shutdown_drain` gets its own grace window; the outer wait adds
      // headroom so `abort_all`, `ABORT_DRAIN` and the active-task cancellation
      // always finish before the daemon gives up on a core.
      let grace = self
        .shutdown_grace_ms
        .max(1)
        .saturating_add(DRAIN_HEADROOM_MS);
      if timeout(Duration::from_millis(grace), drain).await.is_err() {
        log::warn!(
          "anydbd: shutdown grace of {} ms expired with sessions still active",
          self.shutdown_grace_ms
        );
      }
    }
  }
}

/// Builds the internal stop bus shared by every worker core.
pub fn stop_bus(worker_cnt: usize) -> (Vec<StopTx>, Vec<StopRx>) {
  let mut tx_li = Vec::with_capacity(worker_cnt);
  let mut rx_li = Vec::with_capacity(worker_cnt);
  for _ in 0..worker_cnt {
    let (tx, rx) = mpmc::one_async::<()>();
    tx_li.push(tx);
    rx_li.push(rx);
  }
  (tx_li, rx_li)
}

/// Builds the per-core admin stat bus.
pub fn stat_bus(worker_cnt: usize) -> (StatTx, StatRx) {
  mpmc::bounded_async(worker_cnt.saturating_mul(STAT_BUS_SLOT_PER_WORKER).max(16))
}

/// Merges one core's outcome and wakes every sibling before returning.
///
/// An admin bind failure is taken first, so a core whose admin endpoint never
/// started still broadcasts a stop and its siblings leave `hio::run_each_with`.
pub fn finalize_core_outcome(
  boot: &ServerBootstrap,
  result: Result<()>,
  stop_tx_li: &[StopTx],
) -> Result<()> {
  let admin_error = boot.take_admin_error();
  let failure = boot.take_failure().or(admin_error);
  let outcome = match (result, failure) {
    (Err(err), _) => Err(err),
    (Ok(()), Some(err)) => Err(err),
    (Ok(()), None) => Ok(()),
  };
  if outcome.is_err() {
    for tx in stop_tx_li {
      let _ = tx.try_send(());
    }
  }
  outcome
}

/// Returns the first fatal failure of one single-event-loop serve.
pub fn finish_serve(boot: &ServerBootstrap) -> Result<()> {
  match boot.take_failure().or_else(|| boot.take_admin_error()) {
    Some(err) => Err(err),
    None => Ok(()),
  }
}

/// Spawns the admin listener and records its first fatal failure.
pub fn spawn_admin_task(
  addr: SocketAddr,
  state: AdminState,
  stop: Shutdown,
  error: Rc<RefCell<Option<Error>>>,
) -> JoinHandle<()> {
  spawn_local(async move {
    if let Err(err) = serve_with_report_and_usage(addr, state, stop.clone()).await {
      {
        let mut slot = error.borrow_mut();
        if slot.is_none() {
          *slot = Some(err);
        }
      }
      stop.trigger();
    }
  })
}

/// Arms one process signal watch and fans a real signal out to every worker.
///
/// The watch observes the owning core's latch too, so a programmatic stop
/// releases the signal descriptor and the send channels immediately instead of
/// keeping them alive for the whole drain.
pub fn spawn_signal_fanout(stop: Shutdown, stop_tx_li: Vec<StopTx>) {
  spawn_local(async move {
    let signal = Shutdown::new();
    if let Err(err) = signal.arm() {
      log::warn!("anydbd: SIGTERM handling is unavailable: {err}");
    }
    if matches!(select(signal.wait(), stop.wait()).await, Either::Left(())) {
      for tx in &stop_tx_li {
        let _ = tx.try_send(());
      }
    }
  });
}

/// Bridges the external stop source and this worker's internal stop bus.
pub fn spawn_stop_bridge(stop: Shutdown, internal: Option<StopRx>, external: MAsyncRx<mpmc::Null>) {
  spawn_local(async move {
    let wait_bus = async {
      match internal {
        Some(rx) => {
          select(rx.recv(), async {
            let _ = external.recv().await;
          })
          .await;
        }
        None => {
          let _ = external.recv().await;
        }
      }
    };
    if matches!(select(stop.wait(), wait_bus).await, Either::Right(())) {
      stop.trigger();
    }
  });
}

/// Maximum time given to sibling listener tasks to unwind after one fails.
const LISTENER_FAIL_UNWIND_GRACE: Duration = Duration::from_millis(200);

/// Awaits one listener set concurrently and reports the first failure.
///
/// The first failing listener immediately triggers `stop` and bounds how long
/// sibling listeners may keep running so a stuck task never wedges shutdown.
pub async fn await_listener_li(stop: &Shutdown, mut handle_li: Vec<ListenerHandle>) -> Result<()> {
  let mut failure: Option<Error> = None;
  poll_fn(|cx| {
    let mut idx = 0;
    while idx < handle_li.len() {
      match Pin::new(&mut handle_li[idx]).poll(cx) {
        Poll::Ready(outcome) => {
          drop(handle_li.swap_remove(idx));
          match outcome {
            Ok(Ok(())) => {}
            Ok(Err(err)) => {
              stop.trigger();
              failure.get_or_insert(err);
              return Poll::Ready(());
            }
            Err(err) => {
              stop.trigger();
              failure.get_or_insert_with(|| Error::Server(err.to_string()));
              return Poll::Ready(());
            }
          }
        }
        Poll::Pending => idx += 1,
      }
    }
    if handle_li.is_empty() {
      Poll::Ready(())
    } else {
      Poll::Pending
    }
  })
  .await;

  if let Some(err) = failure {
    if !handle_li.is_empty() {
      let drain_res = timeout(
        LISTENER_FAIL_UNWIND_GRACE,
        poll_fn(|cx| {
          let mut idx = 0;
          while idx < handle_li.len() {
            match Pin::new(&mut handle_li[idx]).poll(cx) {
              Poll::Ready(outcome) => {
                drop(outcome);
                drop(handle_li.swap_remove(idx));
              }
              Poll::Pending => idx += 1,
            }
          }
          if handle_li.is_empty() {
            Poll::Ready(())
          } else {
            Poll::Pending
          }
        }),
      )
      .await;
      if drain_res.is_err() {
        for handle in handle_li.drain(..) {
          handle.abort();
        }
      }
    }
    return Err(err);
  }
  Ok(())
}

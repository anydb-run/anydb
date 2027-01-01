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
use std::{io::Error as IoError, rc::Rc};

use anydb_net::Shutdown;
use hio_chan::{MAsyncRx, MAsyncTx, mpmc};
use hio_conn::CoreStat as ServerStat;
use hio_exec::{Either, JoinHandle, cold_pin, select, spawn_local, timeout};
#[cfg(all(any(feature = "role-kv", feature = "role-obj"), feature = "quic-mtls"))]
use hio_rpc::PeerRpcSetServer;
#[cfg(any(feature = "role-kv", feature = "role-obj"))]
use hio_rpc::RpcSetServer;
use hio_signal::SignalError;

use crate::{
  RuntimeMetric,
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

/// Graceful drain budget shared by peer RPC servers.
#[cfg(any(feature = "role-kv", feature = "role-obj"))]
const RPC_DRAIN_BUDGET: Duration = Duration::from_secs(5);

/// RPC server that can be awaited until all admitted streams finish.
#[cfg(any(feature = "role-kv", feature = "role-obj"))]
pub(crate) trait RpcDrain {
  /// Waits until every admitted and queued stream finishes, bounded by `budget`.
  fn wait_drained(&self, budget: Duration) -> impl Future<Output = ()>;
}

#[cfg(any(feature = "role-kv", feature = "role-obj"))]
impl<D: hio_trait::UdpDriver + 'static> RpcDrain for RpcSetServer<D> {
  async fn wait_drained(&self, budget: Duration) {
    RpcSetServer::wait_drained(self, budget).await;
  }
}

#[cfg(all(any(feature = "role-kv", feature = "role-obj"), feature = "quic-mtls"))]
impl<D: hio_trait::UdpDriver + 'static> RpcDrain for PeerRpcSetServer<D> {
  async fn wait_drained(&self, budget: Duration) {
    PeerRpcSetServer::wait_drained(self, budget).await;
  }
}

/// Waits for a draining RPC server's in-flight streams within the shared budget.
#[cfg(any(feature = "role-kv", feature = "role-obj"))]
pub(crate) async fn drain_rpc_server<S: RpcDrain>(srv: &S) {
  srv.wait_drained(RPC_DRAIN_BUDGET).await;
}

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
      worker_cnt: cfg.engine.shared.worker_core_cnt.max(1),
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
  pub async fn drain_under_grace(&self, mut handle_li: Vec<WorkerHandle>) {
    let stop = self.stop.clone();
    let failure = Rc::clone(&self.failure);
    let mut admin_handle = self.admin_handle.borrow_mut().take();
    let drain = poll_fn(move |cx| {
      let record_join_err = |err: IoError| {
        stop.trigger();
        let mut slot = failure.borrow_mut();
        if slot.is_none() {
          *slot = Some(Error::Server(err.to_string()));
        }
      };
      let mut idx = 0;
      while idx < handle_li.len() {
        match Pin::new(&mut handle_li[idx]).poll(cx) {
          Poll::Ready(outcome) => {
            drop(handle_li.swap_remove(idx));
            if let Err(err) = outcome {
              record_join_err(err);
            }
          }
          Poll::Pending => idx += 1,
        }
      }
      // The admin endpoint exits only after its accept loop stops and every
      // in-flight request finishes, so awaiting it here keeps `/metrics`
      // responses from being truncated by runtime destruction.
      if let Some(handle) = admin_handle.as_mut()
        && let Poll::Ready(outcome) = Pin::new(handle).poll(cx)
      {
        admin_handle = None;
        if let Err(err) = outcome {
          record_join_err(err);
        }
      }
      if handle_li.is_empty() && admin_handle.is_none() {
        Poll::Ready(())
      } else {
        Poll::Pending
      }
    });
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

/// Returns whether `err` is a shutdown-induced abort rather than a primary failure.
pub fn is_stop_abort_error(err: &Error) -> bool {
  matches!(err, Error::Stopped)
}

/// Prefers the first non-abort error so a stop-induced failure never masks a real cause.
pub fn prefer_primary_error(primary: Error, secondary: Error) -> Error {
  if !is_stop_abort_error(&primary) {
    primary
  } else if !is_stop_abort_error(&secondary) {
    secondary
  } else {
    primary
  }
}

/// Merges two optional failures, preferring a primary cause over a stop-induced abort.
pub fn merge_failures(primary: Option<Error>, secondary: Option<Error>) -> Option<Error> {
  match (primary, secondary) {
    (Some(primary), Some(secondary)) => Some(prefer_primary_error(primary, secondary)),
    (primary, secondary) => primary.or(secondary),
  }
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
  let failure = merge_failures(boot.take_failure(), admin_error);
  let outcome = match (result, failure) {
    (Err(err), Some(fail)) => Err(prefer_primary_error(err, fail)),
    (Err(err), None) => Err(err),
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
  match merge_failures(boot.take_failure(), boot.take_admin_error()) {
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
  // Isolate the 18-route admin HTTP server future on the heap off core 0's startup frame.
  spawn_local(cold_pin(move || async move {
    if let Err(err) = serve_with_report_and_usage(addr, state, stop.clone()).await {
      {
        let mut slot = error.borrow_mut();
        if slot.is_none() {
          *slot = Some(err);
        }
      }
      stop.trigger();
    }
  }))
}

/// Arms one process signal watch and fans a real signal out to every worker.
///
/// The watch observes the owning core's latch too, so a programmatic stop
/// releases the signal descriptor and the send channels immediately instead of
/// keeping them alive for the whole drain.
pub fn spawn_signal_fanout(stop: Shutdown, stop_tx_li: Vec<StopTx>) {
  spawn_local(async move {
    let signal = Shutdown::new();
    if let Err(err) = hio::try_current_driver()
      .ok_or(SignalError::NoRuntime)
      .and_then(|driver| signal.arm_with(driver))
    {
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

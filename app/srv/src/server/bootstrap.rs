//! Shared daemon lifecycle: admin endpoint, shutdown fan-out and drain.
//!
//! Every engine combination runs through this one skeleton. The single event
//! loop mode (`serve`) and the pinned core mode (`topology_until`) differ only
//! in how they schedule workers; the admin endpoint, the signal fan-out, the
//! per-core stat publication and the bounded drain all come from here.

use core::{cell::RefCell, net::SocketAddr, pin::pin, time::Duration};
use std::rc::Rc;

use anydb::RuntimeMetric;
use anydb_net::{CoreStat as ServerStat, Shutdown};
use hio::{
  Either, JoinHandle,
  chan::{MAsyncRx, MAsyncTx, mpmc},
  select, spawn_local,
  time::timeout,
};

use crate::{
  admin::{
    MetricsSnapshot,
    http::{AdminState, serve_with_report_and_usage},
  },
  config::DaemonCfg,
  error::{Error, Result},
};

/// Extra wait granted beyond `shutdown_grace_ms` for the inner drain to finish.
const DRAIN_HEADROOM_MS: u64 = 2_000;

/// One spawned listener task and the result it reports.
pub(crate) type ListenerHandle = JoinHandle<Result<()>>;

/// One spawned worker task whose failure is recorded through its bootstrap.
pub(crate) type WorkerHandle = JoinHandle<()>;

/// Shared lifecycle state of one daemon topology.
pub(crate) struct ServerBootstrap {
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
  /// Creation-time tenant timeout template, if configured.
  default_tenant_timeout_ms: Option<u64>,
  /// Grace period before a drain aborts sessions.
  shutdown_grace_ms: u64,
}

impl ServerBootstrap {
  /// Builds the shared lifecycle of `cfg` on the given shutdown latch.
  pub(crate) fn new(cfg: &DaemonCfg, stop: Shutdown, metric: Rc<RuntimeMetric>) -> Self {
    let ms = cfg.engine.default_tenant_timeout.statement_ms;
    Self {
      worker_cnt: cfg.engine.worker_core_cnt.max(1),
      stop,
      metric,
      stat_li: Rc::new(RefCell::new(Vec::new())),
      admin_error: Rc::new(RefCell::new(None)),
      failure: Rc::new(RefCell::new(None)),
      default_tenant_timeout_ms: (ms != 0).then_some(ms),
      shutdown_grace_ms: cfg.shutdown_grace_ms,
    }
  }

  /// Configured worker core count.
  #[inline]
  pub(crate) fn worker_cnt(&self) -> usize {
    self.worker_cnt
  }

  /// Shutdown latch shared by every task of the topology.
  #[inline]
  pub(crate) fn stop(&self) -> &Shutdown {
    &self.stop
  }

  /// Runtime counters of the owning core.
  #[inline]
  pub(crate) fn metric(&self) -> &Rc<RuntimeMetric> {
    &self.metric
  }

  /// Per-listener connection counters shared with the admin endpoint.
  #[inline]
  pub(crate) fn stat_li(&self) -> &Rc<RefCell<Vec<ServerStat>>> {
    &self.stat_li
  }

  /// Failure slot every worker records its first error into.
  #[inline]
  pub(crate) fn failure_handle(&self) -> Rc<RefCell<Option<Error>>> {
    Rc::clone(&self.failure)
  }

  /// Builds the metrics snapshot of `node_id` for the admin endpoint.
  pub(crate) fn snapshot(
    &self,
    node_id: u32,
    infra_core_cnt: usize,
  ) -> Rc<RefCell<MetricsSnapshot>> {
    Rc::new(RefCell::new(MetricsSnapshot {
      node_id,
      infra_core_cnt,
      worker_core_cnt: self.worker_cnt,
      default_tenant_timeout_ms: self.default_tenant_timeout_ms,
      ..MetricsSnapshot::default()
    }))
  }

  /// Spawns the admin listener and records its first fatal failure.
  pub(crate) fn spawn_admin(&self, addr: SocketAddr, state: AdminState) {
    spawn_admin_task(addr, state, self.stop.clone(), Rc::clone(&self.admin_error));
  }

  /// First fatal admin failure, if any.
  pub(crate) fn take_admin_error(&self) -> Option<Error> {
    self.admin_error.borrow_mut().take()
  }

  /// First fatal worker failure, if any.
  pub(crate) fn take_failure(&self) -> Option<Error> {
    self.failure.borrow_mut().take()
  }

  /// Awaits every worker and bounds the drain by the shutdown grace.
  pub(crate) async fn drain_under_grace(&self, handle_li: Vec<WorkerHandle>) {
    let stop = self.stop.clone();
    let failure = Rc::clone(&self.failure);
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

/// Spawns the admin listener and records its first fatal failure.
pub(crate) fn spawn_admin_task(
  addr: SocketAddr,
  state: AdminState,
  stop: Shutdown,
  error: Rc<RefCell<Option<Error>>>,
) {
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
  });
}

/// Arms one process signal watch and fans the shutdown out to every worker.
pub(crate) fn spawn_signal_fanout(stop_tx_li: Vec<MAsyncTx<mpmc::Ring<()>>>) {
  spawn_local(async move {
    let signal = Shutdown::new();
    if !signal.arm() {
      log::warn!("anydbd: no signal driver; SIGTERM handling is unavailable");
    }
    signal.wait().await;
    for tx in &stop_tx_li {
      let _ = tx.try_send(());
    }
  });
}

/// Bridges the external stop source and this worker's internal stop bus.
pub(crate) fn spawn_stop_bridge(
  stop: Shutdown,
  internal: Option<MAsyncRx<mpmc::Ring<()>>>,
  external: MAsyncRx<mpmc::Null>,
) {
  spawn_local(async move {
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
    stop.trigger();
  });
}

/// Awaits one listener set and reports the first failure.
pub(crate) async fn await_listener_li(
  stop: &Shutdown,
  handle_li: Vec<ListenerHandle>,
) -> Result<()> {
  let mut failure = None;
  for handle in handle_li {
    match handle.await {
      Ok(Ok(())) => {}
      Ok(Err(err)) => {
        stop.trigger();
        failure.get_or_insert(err);
      }
      Err(err) => {
        stop.trigger();
        failure.get_or_insert_with(|| Error::Server(err.to_string()));
      }
    }
  }
  match failure {
    Some(err) => Err(err),
    None => Ok(()),
  }
}

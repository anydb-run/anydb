//! Inter-core buses and explicit per-core boot handoff channels for PG topology.

use anydb_catalog::CatalogInvalidation;
use anydb_pg_engine::cluster::PeerDbReq;
use hio_chan::{CloseHandle, MAsyncRx, MAsyncTx, mpmc};

use super::cancel::{CancelPlan, WorkerCancel};
use crate::{
  error::{Error, Result},
  reload::{DrainRx, DrainTx, UnpinnedReexecClient, drain_bus},
  server::{
    bootstrap::{StatRx, StatTx, StopRx, StopTx, stat_bus, stop_bus},
    pg::worker::PeerDbBus,
  },
};

type OneBoolTx = MAsyncTx<mpmc::One<bool>>;
type OneBoolRx = MAsyncRx<mpmc::One<bool>>;
type RingSignalTx = MAsyncTx<mpmc::Ring<()>>;
type RingSignalRx = MAsyncRx<mpmc::Ring<()>>;
type SlotRx<T> = MAsyncRx<mpmc::One<T>>;

/// Explicit per-SQL-core lifecycle handoff from `TopologyRuntime::boot` to `worker_fn`.
pub(super) struct CoreBootHandoff {
  /// Completion channel for backend listener tasks spawned during core boot.
  pub(super) extra_watch_rx: Option<MAsyncRx<mpmc::One<Result<()>>>>,
  /// Exit signal sent to core 0 coordinator when this worker finishes.
  pub(super) w_exit_tx: Option<RingSignalTx>,
  /// Fires if `boot`-side `core_stop` triggers before or during worker execution.
  pub(super) boot_stop_rx: MAsyncRx<mpmc::One<()>>,
  /// Triggers `boot`-side `core_stop` when worker-side shutdown fires.
  pub(super) worker_stop_tx: MAsyncTx<mpmc::One<()>>,
}

/// Drops a worker-exit permit even if the worker exits early.
pub(super) struct WorkerExitGuard(pub(super) Option<RingSignalTx>);

impl Drop for WorkerExitGuard {
  fn drop(&mut self) {
    if let Some(tx) = self.0.take() {
      let _ = tx.try_send(());
    }
  }
}

/// Packs one item into a single-slot async channel for per-core consumption.
pub(super) fn slot_one<T: Send>(val: T) -> Result<SlotRx<T>> {
  let (tx, rx) = mpmc::one_async::<T>();
  tx.try_send(val)
    .map_err(|_| Error::Server(String::from("core handoff channel rejected item")))?;
  Ok(rx)
}

/// Broadcasts shutdown across every core stop channel.
pub(super) fn send_stop_all(tx_li: &[StopTx], warn_on_reject: bool) {
  for tx in tx_li {
    if tx.try_send(()).is_err() && warn_on_reject {
      log::warn!("anydbd: a worker stop bus rejected the shutdown notice");
    }
  }
}

/// Per-worker channel slices consumed by `worker_fn` after `boot` completes.
pub(super) struct WorkerRoute {
  pub(super) boot_tx_li: Vec<OneBoolTx>,
  pub(super) boot_rx: Option<OneBoolRx>,
  pub(super) ready_tx: Option<OneBoolTx>,
  pub(super) ready_rx_li: Vec<OneBoolRx>,
  pub(super) drain_tx_li: Vec<DrainTx>,
  pub(super) drain_rx: Option<DrainRx>,
  pub(super) reexec: Option<UnpinnedReexecClient>,
}

/// All cross-core control, stat, cancel, peer-DB, and handoff buses for a topology run.
pub(super) struct CoreBuses {
  pub(super) cancel_recv_li: Vec<SlotRx<WorkerCancel>>,
  pub(super) peer_db_slot_li: Vec<SlotRx<PeerDbBus>>,
  pub(super) stop_tx_li: Vec<StopTx>,
  pub(super) stop_rx_slots: Vec<SlotRx<StopRx>>,
  pub(super) core0_err_tx: MAsyncTx<mpmc::One<Error>>,
  pub(super) core0_err_rx: SlotRx<Error>,
  pub(super) src_tx: MAsyncTx<mpmc::Ring<CatalogInvalidation>>,
  pub(super) src_rx: MAsyncRx<mpmc::Ring<CatalogInvalidation>>,
  pub(super) stat_tx: StatTx,
  pub(super) stat_rx: StatRx,
  pub(super) boot_tx_slot: SlotRx<Vec<OneBoolTx>>,
  pub(super) boot_rx_slots: Vec<SlotRx<OneBoolRx>>,
  pub(super) ready_tx_slots: Vec<SlotRx<OneBoolTx>>,
  pub(super) ready_rx_slot: SlotRx<Vec<OneBoolRx>>,
  pub(super) drain_tx_slot: SlotRx<Vec<DrainTx>>,
  pub(super) drain_rx_slots: Vec<SlotRx<DrainRx>>,
  pub(super) infra_stop_slot: SlotRx<CloseHandle<mpmc::Null>>,
  pub(super) infra_stop_rx: MAsyncRx<mpmc::Null>,
  pub(super) worker_exit_slots: Vec<SlotRx<RingSignalTx>>,
  pub(super) worker_exit_rx_slot: SlotRx<RingSignalRx>,
  pub(super) core_boot_tx_slots: Vec<MAsyncTx<mpmc::One<CoreBootHandoff>>>,
  pub(super) core_boot_rx_slots: Vec<SlotRx<CoreBootHandoff>>,
}

impl CoreBuses {
  /// Allocates all topology buses sized for `worker_cnt` SQL workers and `total_cores` total cores.
  pub(super) fn new(worker_cnt: usize, total_cores: usize, mut plan: CancelPlan) -> Result<Self> {
    let mut cancel_recv_li = Vec::with_capacity(worker_cnt);
    for local in 0..worker_cnt {
      let (tx, rx) = mpmc::one_async::<WorkerCancel>();
      tx.try_send(plan.for_worker(local))
        .map_err(|_| Error::Server(String::from("cancel inbox routing failed")))?;
      cancel_recv_li.push(rx);
    }

    let mut peer_db_mailboxes = Vec::with_capacity(worker_cnt);
    for _ in 0..worker_cnt {
      peer_db_mailboxes.push(mpmc::bounded_async::<PeerDbReq>(64));
    }
    let mut peer_db_slot_li = Vec::with_capacity(worker_cnt);
    for local in 0..worker_cnt {
      let peer_tx_li = peer_db_mailboxes
        .iter()
        .enumerate()
        .filter(|(idx, _)| *idx != local)
        .map(|(_, (tx, _))| tx.clone())
        .collect();
      let my_rx = peer_db_mailboxes[local].1.clone();
      let (slot_tx, slot_rx) = mpmc::one_async::<PeerDbBus>();
      slot_tx
        .try_send(PeerDbBus { peer_tx_li, my_rx })
        .map_err(|_| Error::Server(String::from("peer database bus routing failed")))?;
      peer_db_slot_li.push(slot_rx);
    }

    // Allocate one StopRx per physical core (core 0 Infra + SQL workers 1..=worker_cnt)
    // so each core consumes its stop bridge at most once.
    let (stop_tx_li, stop_rx_raw) = stop_bus(total_cores);
    let mut stop_rx_slots = Vec::with_capacity(total_cores);
    for rx in stop_rx_raw {
      stop_rx_slots.push(slot_one(rx)?);
    }
    let (core0_err_tx, core0_err_rx) = mpmc::one_async::<Error>();
    let (src_tx, src_rx) = mpmc::bounded_async::<CatalogInvalidation>(64);
    let (stat_tx, stat_rx) = stat_bus(worker_cnt);

    let sibling_cnt = worker_cnt.saturating_sub(1);
    let mut boot_tx_li = Vec::with_capacity(sibling_cnt);
    let mut boot_rx_slots = Vec::with_capacity(sibling_cnt);
    let mut ready_tx_slots = Vec::with_capacity(sibling_cnt);
    let mut ready_rx_li = Vec::with_capacity(sibling_cnt);
    for _ in 0..sibling_cnt {
      let (tx, rx) = mpmc::one_async::<bool>();
      boot_tx_li.push(tx);
      boot_rx_slots.push(slot_one(rx)?);
      let (r_tx, r_rx) = mpmc::one_async::<bool>();
      ready_tx_slots.push(slot_one(r_tx)?);
      ready_rx_li.push(r_rx);
    }
    let boot_tx_slot = slot_one(boot_tx_li)?;
    let ready_rx_slot = slot_one(ready_rx_li)?;
    let (drain_tx_li, drain_rx_raw) = drain_bus(sibling_cnt);
    let mut drain_rx_slots = Vec::with_capacity(sibling_cnt);
    for rx in drain_rx_raw {
      drain_rx_slots.push(slot_one(rx)?);
    }
    let drain_tx_slot = slot_one(drain_tx_li)?;

    let (infra_stop_tx, infra_stop_rx) = mpmc::null_async();
    let (worker_exit_tx, worker_exit_rx) = mpmc::bounded_async::<()>(worker_cnt.max(1));
    let mut worker_exit_slots = Vec::with_capacity(worker_cnt);
    let mut core_boot_tx_slots = Vec::with_capacity(worker_cnt);
    let mut core_boot_rx_slots = Vec::with_capacity(worker_cnt);
    for _ in 0..worker_cnt {
      worker_exit_slots.push(slot_one(worker_exit_tx.clone())?);
      let (tx, rx) = mpmc::one_async::<CoreBootHandoff>();
      core_boot_tx_slots.push(tx);
      core_boot_rx_slots.push(rx);
    }
    drop(worker_exit_tx);

    Ok(Self {
      cancel_recv_li,
      peer_db_slot_li,
      stop_tx_li,
      stop_rx_slots,
      core0_err_tx,
      core0_err_rx,
      src_tx,
      src_rx,
      stat_tx,
      stat_rx,
      boot_tx_slot,
      boot_rx_slots,
      ready_tx_slots,
      ready_rx_slot,
      drain_tx_slot,
      drain_rx_slots,
      infra_stop_slot: slot_one(infra_stop_tx)?,
      infra_stop_rx,
      worker_exit_slots,
      worker_exit_rx_slot: slot_one(worker_exit_rx)?,
      core_boot_tx_slots,
      core_boot_rx_slots,
    })
  }
}

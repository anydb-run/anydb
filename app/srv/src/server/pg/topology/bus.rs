//! Inter-core buses and explicit per-core boot handoff channels for PG topology.

use anydb_catalog::CatalogInvalidation;
use anydb_pg_engine::cluster::PeerDbReq;
use hio_chan::{CloseHandle, MAsyncRx, MAsyncTx, mpmc};

use super::cancel::{CancelPlan, WorkerCancel};
use crate::{
  error::{Error, Result},
  reload::UnpinnedReexecGuard,
  server::{
    bootstrap::StopTx,
    generic::coord::{CoreCoordBus, SlotRx, slot_one},
    pg::{
      worker::PeerDbBus,
      worker_bg::{PeerAuthInvalReq, PgAuthInvalCtrl},
    },
  },
};

type RingSignalTx = MAsyncTx<mpmc::Ring<()>>;
type RingSignalRx = MAsyncRx<mpmc::Ring<()>>;
pub(super) type BackendBootPair = (MAsyncRx<mpmc::One<()>>, MAsyncTx<mpmc::One<Result<()>>>);
pub(super) type BackendStopPair = (MAsyncTx<mpmc::One<()>>, MAsyncRx<mpmc::One<Result<()>>>);

/// Sender half of the boot-readiness broadcast that closes ready or cancel handles.
pub(super) struct BootReadyTx {
  ready: Option<CloseHandle<mpmc::Null>>,
  cancel: Option<CloseHandle<mpmc::Null>>,
}

impl BootReadyTx {
  /// Builds a boot readiness sender from its ready and cancellation close handles.
  pub(super) fn new(ready: CloseHandle<mpmc::Null>, cancel: CloseHandle<mpmc::Null>) -> Self {
    Self {
      ready: Some(ready),
      cancel: Some(cancel),
    }
  }

  /// Broadcasts boot readiness while retaining the cancellation handle.
  pub(super) fn mark_ready(&mut self) {
    if let Some(ready) = self.ready.take() {
      ready.close();
    }
  }

  /// Broadcasts cancellation before releasing the ready handle.
  pub(super) fn mark_cancelled(&mut self) {
    if let Some(cancel) = self.cancel.take() {
      cancel.close();
    }
    drop(self.ready.take());
  }
}

impl Drop for BootReadyTx {
  fn drop(&mut self) {
    if self.ready.is_some() {
      self.mark_cancelled();
    } else {
      drop(self.cancel.take());
    }
  }
}

/// Explicit per-SQL-core lifecycle handoff from `TopologyRuntime::boot` to `worker_fn`.
pub(super) struct CoreBootHandoff {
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

/// Broadcasts shutdown across every core stop channel.
pub(super) fn send_stop_all(tx_li: &[StopTx], warn_on_reject: bool) {
  for tx in tx_li {
    if tx.try_send(()).is_err() && warn_on_reject {
      log::warn!("anydbd: a worker stop bus rejected the shutdown notice");
    }
  }
}

/// All cross-core control, stat, cancel, peer-DB, and handoff buses for a topology run.
pub(super) struct CoreBuses {
  pub(super) coord: CoreCoordBus,
  pub(super) cancel_recv_li: Vec<SlotRx<WorkerCancel>>,
  pub(super) peer_db_slot_li: Vec<SlotRx<PeerDbBus>>,
  pub(super) auth_inval_rx_slots: Vec<SlotRx<MAsyncRx<mpmc::Ring<PeerAuthInvalReq>>>>,
  pub(super) auth_inval_ctrl_slot: SlotRx<PgAuthInvalCtrl>,
  pub(super) core0_err_tx: MAsyncTx<mpmc::One<Error>>,
  pub(super) core0_err_rx: SlotRx<Error>,
  pub(super) src_tx: MAsyncTx<mpmc::Ring<CatalogInvalidation>>,
  pub(super) src_rx: MAsyncRx<mpmc::Ring<CatalogInvalidation>>,
  pub(super) infra_stop_slot: SlotRx<CloseHandle<mpmc::Null>>,
  pub(super) infra_stop_rx: MAsyncRx<mpmc::Null>,
  pub(super) worker_exit_slots: Vec<SlotRx<RingSignalTx>>,
  pub(super) worker_exit_rx_slot: SlotRx<RingSignalRx>,
  pub(super) core_boot_tx_slots: Vec<MAsyncTx<mpmc::One<CoreBootHandoff>>>,
  pub(super) core_boot_rx_slots: Vec<SlotRx<CoreBootHandoff>>,
  pub(super) backend_boot_slots: Vec<SlotRx<BackendBootPair>>,
  pub(super) backend_stop_slots: Vec<SlotRx<BackendStopPair>>,
  pub(super) backend_booted_tx_li: Vec<MAsyncTx<mpmc::One<()>>>,
  pub(super) backend_booted_rx_li: Vec<MAsyncRx<mpmc::One<()>>>,
  pub(super) boot_ready_rx: MAsyncRx<mpmc::Null>,
  pub(super) boot_cancel_rx: MAsyncRx<mpmc::Null>,
  pub(super) boot_ready_slot: SlotRx<BootReadyTx>,
}

impl CoreBuses {
  /// Allocates all topology buses sized for `worker_cnt` SQL workers and `total_cores` total cores.
  pub(super) fn new(
    worker_cnt: usize,
    total_cores: usize,
    mut plan: CancelPlan,
  ) -> Result<(Self, UnpinnedReexecGuard)> {
    let (coord, reexec_guard) = CoreCoordBus::new(total_cores, worker_cnt, worker_cnt)?;
    let mut cancel_recv_li = Vec::with_capacity(worker_cnt);
    for local in 0..worker_cnt {
      cancel_recv_li.push(slot_one(plan.for_worker(local))?);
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
      peer_db_slot_li.push(slot_one(PeerDbBus { peer_tx_li, my_rx })?);
    }

    let mut auth_inval_tx_li = Vec::with_capacity(worker_cnt);
    let mut auth_inval_rx_slots = Vec::with_capacity(worker_cnt);
    for _ in 0..worker_cnt {
      let (tx, rx) = mpmc::bounded_async::<PeerAuthInvalReq>(16);
      auth_inval_tx_li.push(tx);
      auth_inval_rx_slots.push(slot_one(rx)?);
    }
    let auth_inval_ctrl_slot = slot_one(PgAuthInvalCtrl::new(auth_inval_tx_li))?;

    let (core0_err_tx, core0_err_rx) = mpmc::one_async::<Error>();
    let (src_tx, src_rx) = mpmc::bounded_async::<CatalogInvalidation>(64);

    let (infra_stop_tx, infra_stop_rx) = mpmc::null_async();
    let (boot_ready_tx, boot_ready_rx) = mpmc::null_async();
    let (boot_cancel_tx, boot_cancel_rx) = mpmc::null_async();
    let boot_ready_slot = slot_one(BootReadyTx::new(boot_ready_tx, boot_cancel_tx))?;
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

    let mut backend_boot_slots = Vec::with_capacity(total_cores);
    let mut backend_stop_slots = Vec::with_capacity(total_cores);
    let mut backend_booted_tx_li = Vec::with_capacity(total_cores);
    let mut backend_booted_rx_li = Vec::with_capacity(total_cores);
    for _ in 0..total_cores {
      let (b_stop_tx, b_stop_rx) = mpmc::one_async::<()>();
      let (b_done_tx, b_done_rx) = mpmc::one_async::<Result<()>>();
      let (booted_tx, booted_rx) = mpmc::one_async::<()>();
      backend_boot_slots.push(slot_one((b_stop_rx, b_done_tx))?);
      backend_stop_slots.push(slot_one((b_stop_tx, b_done_rx))?);
      backend_booted_tx_li.push(booted_tx);
      backend_booted_rx_li.push(booted_rx);
    }

    Ok((
      Self {
        coord,
        cancel_recv_li,
        peer_db_slot_li,
        auth_inval_rx_slots,
        auth_inval_ctrl_slot,
        core0_err_tx,
        core0_err_rx,
        src_tx,
        src_rx,
        infra_stop_slot: slot_one(infra_stop_tx)?,
        infra_stop_rx,
        worker_exit_slots,
        worker_exit_rx_slot: slot_one(worker_exit_rx)?,
        core_boot_tx_slots,
        core_boot_rx_slots,
        backend_boot_slots,
        backend_stop_slots,
        backend_booted_tx_li,
        backend_booted_rx_li,
        boot_ready_rx,
        boot_cancel_rx,
        boot_ready_slot,
      },
      reexec_guard,
    ))
  }
}

//! Shared multi-core coordination bus assembly for both generic and PG topologies.
//!
//! Allocates the per-core shutdown, metrics, boot-gate, listener-readiness,
//! graceful-drain, and unpinned re-exec channels once per topology run, routing
//! coordinator vs. sibling channels by core index with explicit error propagation
//! instead of silent `try_recv().unwrap_or_default()` fallbacks.

use hio_chan::{MAsyncRx, MAsyncTx, mpmc};

use crate::{
  error::{Error, Result},
  reload::{DrainRx, DrainTx, UnpinnedReexecClient, UnpinnedReexecGuard, drain_bus},
  server::bootstrap::{StatRx, StatTx, StopRx, StopTx, stat_bus, stop_bus},
};

/// Single-slot async receiver used for one-time cross-thread channel handoff.
pub(crate) type SlotRx<T> = MAsyncRx<mpmc::One<T>>;
/// Sender half of a one-shot boolean control signal.
pub(crate) type OneBoolTx = MAsyncTx<mpmc::One<bool>>;
/// Receiver half of a one-shot boolean control signal.
pub(crate) type OneBoolRx = MAsyncRx<mpmc::One<bool>>;

/// Packs one value into a single-slot async channel for per-core consumption.
pub(crate) fn slot_one<T: Send>(val: T) -> Result<SlotRx<T>> {
  let (tx, rx) = mpmc::one_async::<T>();
  tx.try_send(val)
    .map_err(|_| Error::Server(String::from("core handoff channel rejected item")))?;
  Ok(rx)
}

/// Takes a single-slot handoff item from `rx`, returning an explicit server
/// error if the slot was empty or already consumed.
pub(crate) fn take_single<T: Send>(rx: &SlotRx<T>, label: &str) -> Result<T> {
  rx.try_recv()
    .map_err(|_| Error::Server(format!("{label} slot was empty or already consumed")))
}

/// Takes the single-slot handoff item at `idx` from `slot_li`.
pub(crate) fn take_slot<T: Send>(slot_li: &[SlotRx<T>], idx: usize, label: &str) -> Result<T> {
  let rx = slot_li
    .get(idx)
    .ok_or_else(|| Error::Server(format!("{label} slot missing for index {idx}")))?;
  take_single(rx, label)
}

/// Role-specific control-plane channels routed to one core.
pub(crate) enum CoordControlRoute {
  /// Coordinator core driving bootstrap broadcast, readiness aggregation,
  /// graceful drain fan-out, and unpinned re-exec proxy.
  Coord {
    boot_tx_li: Vec<OneBoolTx>,
    ready_rx_li: Vec<OneBoolRx>,
    drain_tx_li: Vec<DrainTx>,
    reexec: UnpinnedReexecClient,
  },
  /// Sibling worker core receiving boot readiness and drain notifications, and
  /// reporting local readiness back to the coordinator.
  Sibling {
    boot_rx: OneBoolRx,
    ready_tx: OneBoolTx,
    drain_rx: DrainRx,
  },
  /// Auxiliary core outside the SQL worker set (e.g. PG core 0 infra).
  Infra,
}

/// Flattened per-worker control channels unpacked from [`CoordControlRoute`].
pub(crate) struct ControlChannels {
  pub(crate) boot_tx_li: Vec<OneBoolTx>,
  pub(crate) boot_rx: Option<OneBoolRx>,
  pub(crate) ready_tx: Option<OneBoolTx>,
  pub(crate) ready_rx_li: Vec<OneBoolRx>,
  pub(crate) drain_tx_li: Vec<DrainTx>,
  pub(crate) drain_rx: Option<DrainRx>,
  pub(crate) reexec: Option<UnpinnedReexecClient>,
}

impl CoordControlRoute {
  /// Converts a worker-core [`CoordControlRoute`] into [`ControlChannels`],
  /// rejecting [`CoordControlRoute::Infra`].
  pub(crate) fn into_worker_channels(self, context: &str) -> Result<ControlChannels> {
    match self {
      Self::Coord {
        boot_tx_li,
        ready_rx_li,
        drain_tx_li,
        reexec,
      } => Ok(ControlChannels {
        boot_tx_li,
        boot_rx: None,
        ready_tx: None,
        ready_rx_li,
        drain_tx_li,
        drain_rx: None,
        reexec: Some(reexec),
      }),
      Self::Sibling {
        boot_rx,
        ready_tx,
        drain_rx,
      } => Ok(ControlChannels {
        boot_tx_li: Vec::new(),
        boot_rx: Some(boot_rx),
        ready_tx: Some(ready_tx),
        ready_rx_li: Vec::new(),
        drain_tx_li: Vec::new(),
        drain_rx: Some(drain_rx),
        reexec: None,
      }),
      Self::Infra => Err(Error::Server(format!(
        "unexpected infra control route in {context}"
      ))),
    }
  }
}

/// Complete per-core coordination bundle routed to a generic core runner.
pub(crate) struct CoreCoordRoute {
  pub(crate) stop_rx: StopRx,
  pub(crate) stop_tx_li: Vec<StopTx>,
  pub(crate) stat_tx: StatTx,
  pub(crate) stat_rx: StatRx,
  pub(crate) control: CoordControlRoute,
}

/// Shared multi-core control, shutdown, stat, and drain coordination buses.
pub(crate) struct CoreCoordBus {
  stop_tx_li: Vec<StopTx>,
  stop_rx_slots: Vec<SlotRx<StopRx>>,
  stat_tx: StatTx,
  stat_rx: StatRx,
  boot_tx_slot: SlotRx<Vec<OneBoolTx>>,
  boot_rx_slots: Vec<SlotRx<OneBoolRx>>,
  ready_tx_slots: Vec<SlotRx<OneBoolTx>>,
  ready_rx_slot: SlotRx<Vec<OneBoolRx>>,
  drain_tx_slot: SlotRx<Vec<DrainTx>>,
  drain_rx_slots: Vec<SlotRx<DrainRx>>,
  reexec_client: UnpinnedReexecClient,
}

impl CoreCoordBus {
  /// Allocates all coordination buses for `stop_core_cnt` physical stop
  /// endpoints, `stat_worker_cnt` metric reporters, and `coord_worker_cnt`
  /// worker cores (`1` coordinator + `coord_worker_cnt - 1` siblings).
  pub(crate) fn new(
    stop_core_cnt: usize,
    stat_worker_cnt: usize,
    coord_worker_cnt: usize,
  ) -> Result<(Self, UnpinnedReexecGuard)> {
    let reexec_guard = UnpinnedReexecGuard::spawn()?;
    let reexec_client = reexec_guard.client()?;

    let (stop_tx_li, stop_rx_raw) = stop_bus(stop_core_cnt);
    let mut stop_rx_slots = Vec::with_capacity(stop_core_cnt);
    for rx in stop_rx_raw {
      stop_rx_slots.push(slot_one(rx)?);
    }
    let (stat_tx, stat_rx) = stat_bus(stat_worker_cnt);

    let sibling_cnt = coord_worker_cnt.saturating_sub(1);
    let mut boot_tx_li = Vec::with_capacity(sibling_cnt);
    let mut boot_rx_slots = Vec::with_capacity(sibling_cnt);
    let mut ready_tx_slots = Vec::with_capacity(sibling_cnt);
    let mut ready_rx_li = Vec::with_capacity(sibling_cnt);
    for _ in 0..sibling_cnt {
      let ((b_tx, b_rx), (r_tx, r_rx)) = (mpmc::one_async::<bool>(), mpmc::one_async::<bool>());
      boot_tx_li.push(b_tx);
      boot_rx_slots.push(slot_one(b_rx)?);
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

    Ok((
      Self {
        stop_tx_li,
        stop_rx_slots,
        stat_tx,
        stat_rx,
        boot_tx_slot,
        boot_rx_slots,
        ready_tx_slots,
        ready_rx_slot,
        drain_tx_slot,
        drain_rx_slots,
        reexec_client,
      },
      reexec_guard,
    ))
  }

  /// Shared shutdown sender handles cloned to signal fan-out and core workers.
  #[cfg(feature = "role-sql")]
  #[inline]
  pub(crate) fn stop_tx_li(&self) -> &[StopTx] {
    &self.stop_tx_li
  }

  /// Shared metrics sender handle.
  #[cfg(feature = "role-sql")]
  #[inline]
  pub(crate) fn stat_tx(&self) -> &StatTx {
    &self.stat_tx
  }

  /// Shared metrics receiver handle.
  #[cfg(feature = "role-sql")]
  #[inline]
  pub(crate) fn stat_rx(&self) -> &StatRx {
    &self.stat_rx
  }

  /// Extracts the one-shot stop receiver assigned to `core_idx`.
  pub(crate) fn take_stop_rx(&self, core_idx: usize) -> Result<StopRx> {
    take_slot(&self.stop_rx_slots, core_idx, "stop_rx")
  }

  /// Extracts the coordinator or sibling control channels for `worker_local`.
  pub(crate) fn take_control(&self, worker_local: Option<usize>) -> Result<CoordControlRoute> {
    match worker_local {
      None => Ok(CoordControlRoute::Infra),
      Some(0) => Ok(CoordControlRoute::Coord {
        boot_tx_li: take_single(&self.boot_tx_slot, "boot_tx_li")?,
        ready_rx_li: take_single(&self.ready_rx_slot, "ready_rx_li")?,
        drain_tx_li: take_single(&self.drain_tx_slot, "drain_tx_li")?,
        reexec: self.reexec_client.clone(),
      }),
      Some(local) => {
        let sibling_idx = local - 1;
        Ok(CoordControlRoute::Sibling {
          boot_rx: take_slot(&self.boot_rx_slots, sibling_idx, "boot_rx")?,
          ready_tx: take_slot(&self.ready_tx_slots, sibling_idx, "ready_tx")?,
          drain_rx: take_slot(&self.drain_rx_slots, sibling_idx, "drain_rx")?,
        })
      }
    }
  }

  /// Extracts the full per-core coordination bundle for `stop_core_idx`.
  pub(crate) fn take_route(
    &self,
    stop_core_idx: usize,
    worker_local: Option<usize>,
  ) -> Result<CoreCoordRoute> {
    Ok(CoreCoordRoute {
      stop_rx: self.take_stop_rx(stop_core_idx)?,
      stop_tx_li: self.stop_tx_li.clone(),
      stat_tx: self.stat_tx.clone(),
      stat_rx: self.stat_rx.clone(),
      control: self.take_control(worker_local)?,
    })
  }
}

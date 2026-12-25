//! Watcher builder that splits into an origin router and per-core endpoints.

use core::marker::PhantomData;

use hio::rt::tuning::CoreState;
use hio_chan::mpmc;
use hio_mesh::{MeshError, WakeMatrix};
use hio_trait::RemoteWake;

use super::{
  DEFAULT_PENDING_BYTE_CAP, DEFAULT_PENDING_CAP, WatchEvent, WatchRouter, WatchRx, WatchSplit,
  WatchTx, WatchWorker, state::WatchState,
};
use crate::Result;

/// Cross-core key and prefix change watcher before it is split.
pub struct ChangeWatcher<W: RemoteWake> {
  wake: WakeMatrix<W>,
  origin_core: usize,
  ring_cap: usize,
  core_cnt: usize,
  intake_cap: usize,
  pending_cap: usize,
  pending_byte_cap: usize,
}

impl<W: RemoteWake> ChangeWatcher<W> {
  /// Builds a watcher with one wake handle per worker core.
  ///
  /// # Errors
  ///
  /// Rejects an empty core set, a zero ring capacity, an out-of-range
  /// `origin_core` or a wake matrix construction failure.
  pub fn new(origin_core: usize, wake_li: Vec<W>, ring_cap: usize) -> Result<Self> {
    let wake_state_li = wake_li
      .into_iter()
      .map(|remote| (remote, CoreState::new()))
      .collect();
    Self::new_with_state(origin_core, wake_state_li, ring_cap)
  }

  /// Builds a watcher whose gates drive the real executor core states.
  ///
  /// Pass each worker's `executor.core_state().clone()` so a producer-side
  /// notification and the executor park loop share one state machine. A gate
  /// built over a private state would never observe `CORE_SLEEPING` and would
  /// silently swallow every cross-core wake.
  ///
  /// # Errors
  ///
  /// Rejects an empty core set, a zero ring capacity or an out-of-range
  /// `origin_core`.
  pub fn new_with_state(
    origin_core: usize,
    wake_state_li: Vec<(W, CoreState)>,
    ring_cap: usize,
  ) -> Result<Self> {
    let core_cnt = wake_state_li.len();
    if ring_cap == 0 {
      return Err(MeshError::ZeroRingCap.into());
    }
    let wake = WakeMatrix::new_with_state(wake_state_li)?;
    if origin_core >= core_cnt {
      return Err(
        MeshError::InvalidCore {
          core: origin_core,
          core_cnt,
        }
        .into(),
      );
    }
    Ok(Self {
      wake,
      origin_core,
      ring_cap,
      core_cnt,
      intake_cap: DEFAULT_PENDING_CAP,
      pending_cap: DEFAULT_PENDING_CAP,
      pending_byte_cap: DEFAULT_PENDING_BYTE_CAP,
    })
  }

  /// Overrides the intake ring capacity, pending retry entry cap and byte cap.
  #[must_use]
  pub fn with_budget(mut self, intake_cap: usize, pending_cap: usize, byte_cap: usize) -> Self {
    self.intake_cap = intake_cap.max(1);
    self.pending_cap = pending_cap.max(1);
    self.pending_byte_cap = byte_cap.max(1);
    self
  }

  /// Number of worker cores addressed by this watcher.
  #[inline]
  pub const fn core_cnt(&self) -> usize {
    self.core_cnt
  }

  /// Splits the watcher into one owned router and one owned endpoint per worker.
  ///
  /// Every endpoint owns a bounded ring, so a topology launcher can move one
  /// endpoint to each pinned core before it starts running. The origin core
  /// keeps its own receive ring on the router.
  ///
  /// # Errors
  ///
  /// Rejects a watcher whose origin ring cannot be created.
  pub fn split(self) -> Result<WatchSplit<W>> {
    let Self {
      wake,
      origin_core,
      ring_cap,
      core_cnt,
      intake_cap,
      pending_cap,
      pending_byte_cap,
    } = self;
    let mut tx_li: Vec<WatchTx> = Vec::with_capacity(core_cnt);
    let mut worker_li = Vec::with_capacity(core_cnt.saturating_sub(1));
    let mut origin_rx: Option<WatchRx> = None;
    for core in 0..core_cnt {
      let (tx, rx) = mpmc::bounded_async::<WatchEvent>(ring_cap);
      tx_li.push(tx);
      if core == origin_core {
        origin_rx = Some(rx);
      } else {
        worker_li.push(WatchWorker {
          core,
          origin_core,
          rx,
          _no_sync: PhantomData,
        });
      }
    }
    let Some(origin_rx) = origin_rx else {
      return Err(
        MeshError::InvalidCore {
          core: origin_core,
          core_cnt,
        }
        .into(),
      );
    };
    Ok((
      WatchRouter::from_parts(
        origin_core,
        tx_li,
        origin_rx,
        wake,
        WatchState::new(core_cnt, intake_cap, pending_cap, pending_byte_cap),
      ),
      worker_li,
    ))
  }
}

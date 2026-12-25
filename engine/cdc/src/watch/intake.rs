//! Bounded cross-core intake channel, lock-free byte budget, and producer handle.

use anydb_base::Tso;
use hio_chan::{AsyncRx, ByteBudget, MAsyncTx, TrySendErr, mpsc};
use hio_mesh::MeshError;

use super::WatchSourceEvent;
use crate::{Error, Result};

/// Bounded MPSC sender half for cross-core watch producers.
pub(super) type IntakeTx = MAsyncTx<mpsc::Ring<WatchSourceEvent>>;
/// Bounded MPSC receiver half drained by the origin-core router.
pub(super) type IntakeRx = AsyncRx<mpsc::Ring<WatchSourceEvent>>;

/// Creates a bounded intake channel for external watch producers.
pub(super) fn bounded_intake(cap: usize) -> (IntakeTx, IntakeRx) {
  mpsc::bounded_async(cap.max(1))
}

/// Sends an already byte-reserved [`WatchSourceEvent`], releasing `len` if `tx` rejects it.
fn send_reserved(
  core: usize,
  tx: &IntakeTx,
  budget: &ByteBudget,
  event: WatchSourceEvent,
) -> Result<()> {
  let len = event.key.len();
  tx.try_send(event).map_err(|err| {
    budget.release(len);
    match err {
      TrySendErr::Full(_) => Error::Mesh(MeshError::QueueFull { core }),
      TrySendErr::Closed(_) => Error::Mesh(MeshError::ChannelClosed),
    }
  })
}

/// Unified intake admission helper checking intake occupancy and shared byte budget
/// before cloning `key` into a queued event.
pub(super) fn submit_bytes(
  core: usize,
  tx: &IntakeTx,
  budget: &ByteBudget,
  key: &[u8],
  resolved_ts: Tso,
) -> Result<()> {
  if tx.is_full() || !budget.try_reserve(key.len()) {
    return Err(Error::Mesh(MeshError::QueueFull { core }));
  }
  send_reserved(
    core,
    tx,
    budget,
    WatchSourceEvent {
      key: key.to_vec(),
      resolved_ts,
    },
  )
}

/// Unified intake admission helper for a prebuilt [`WatchSourceEvent`].
pub(super) fn submit_event(
  core: usize,
  tx: &IntakeTx,
  budget: &ByteBudget,
  event: WatchSourceEvent,
) -> Result<()> {
  if tx.is_full() || !budget.try_reserve(event.key.len()) {
    return Err(Error::Mesh(MeshError::QueueFull { core }));
  }
  send_reserved(core, tx, budget, event)
}

/// Owned cross-core producer handle backed by a bounded MPSC ring.
#[derive(Clone)]
pub struct WatchProducer {
  core: usize,
  budget: ByteBudget,
  tx: IntakeTx,
}

impl WatchProducer {
  /// Builds a bounded producer handle targeting `core`.
  pub(super) fn new(core: usize, budget: ByteBudget, tx: IntakeTx) -> Self {
    Self { core, budget, tx }
  }

  /// Checks capacity and shared byte budget before copying `key` into the intake ring.
  ///
  /// # Errors
  ///
  /// Returns [`MeshError::QueueFull`] when the bounded intake ring is full or
  /// the shared byte budget is exhausted, or [`MeshError::ChannelClosed`]
  /// after the router has dropped.
  pub fn submit(&self, key: &[u8], resolved_ts: Tso) -> Result<()> {
    submit_bytes(self.core, &self.tx, &self.budget, key, resolved_ts)
  }

  /// Sends a prebuilt [`WatchSourceEvent`] through the bounded intake ring.
  ///
  /// # Errors
  ///
  /// Returns [`MeshError::QueueFull`] when the intake ring is full or the
  /// shared byte budget is exhausted, or [`MeshError::ChannelClosed`] once closed.
  pub fn send(&self, event: WatchSourceEvent) -> Result<()> {
    submit_event(self.core, &self.tx, &self.budget, event)
  }

  /// Number of events currently queued in the intake ring.
  #[inline]
  #[must_use]
  pub fn len(&self) -> usize {
    self.tx.len()
  }

  /// Whether the intake ring currently holds no events.
  #[inline]
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.tx.is_empty()
  }
}

//! Bounded cross-core intake channel and producer handle for `WatchRouter`.

use anydb_base::Tso;
use hio_chan::{AsyncRx, MAsyncTx, TrySendErr, mpsc};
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

/// Owned cross-core producer handle backed by a bounded MPSC ring.
#[derive(Clone)]
pub struct WatchProducer {
  core: usize,
  byte_cap: usize,
  tx: IntakeTx,
}

impl WatchProducer {
  /// Builds a bounded producer handle targeting `core`.
  pub(super) fn new(core: usize, byte_cap: usize, tx: IntakeTx) -> Self {
    Self { core, byte_cap, tx }
  }

  /// Checks capacity and byte budget before copying `key` into the intake ring.
  ///
  /// # Errors
  ///
  /// Returns [`MeshError::QueueFull`] when the bounded intake ring is full or
  /// `key` exceeds the configured byte cap, or [`MeshError::ChannelClosed`]
  /// after the router has dropped.
  pub fn submit(&self, key: &[u8], resolved_ts: Tso) -> Result<()> {
    if key.len() > self.byte_cap || self.tx.is_full() {
      return Err(Error::Mesh(MeshError::QueueFull { core: self.core }));
    }
    self.send(WatchSourceEvent {
      key: key.to_vec(),
      resolved_ts,
    })
  }

  /// Sends a prebuilt [`WatchSourceEvent`] through the bounded intake ring.
  ///
  /// # Errors
  ///
  /// Returns [`MeshError::QueueFull`] when the intake ring is full or the
  /// payload exceeds the byte cap, or [`MeshError::ChannelClosed`] once closed.
  pub fn send(&self, event: WatchSourceEvent) -> Result<()> {
    if event.key.len() > self.byte_cap {
      return Err(Error::Mesh(MeshError::QueueFull { core: self.core }));
    }
    self.tx.try_send(event).map_err(|err| match err {
      TrySendErr::Full(_) => Error::Mesh(MeshError::QueueFull { core: self.core }),
      TrySendErr::Closed(_) => Error::Mesh(MeshError::ChannelClosed),
    })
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

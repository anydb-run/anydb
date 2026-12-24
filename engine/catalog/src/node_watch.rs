//! Event-driven control-plane lease tracking.
//!
//! A node heartbeat and a cross-node cancel signal both live in the `_sys`
//! control plane. Downstream DDL convergence and cancellation listeners used to
//! poll or decode those rows themselves; [`NodeLeaseWatch`] folds the committed
//! CDC stream into one latest-value [`WatchRx`] so every consumer wakes on the
//! newest state and skips intermediate versions for free.

use core::cell::Cell;

use anydb_base::Tso;
use anydb_cdc::CdcChange;
use hio_sync::{WatchRx, WatchTx, watch};

use crate::{
  Error, Result,
  key::node_lease_key,
  lease::{CancelSignal, NodeLease},
};

/// Latest committed view of one node lease row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NodeLeaseState {
  /// Committed lease, or `None` after the row was deleted.
  pub lease: Option<NodeLease>,
  /// Commit watermark that produced this state.
  pub version: Tso,
}

impl Default for NodeLeaseState {
  fn default() -> Self {
    Self {
      lease: None,
      version: Tso::ZERO,
    }
  }
}

impl NodeLeaseState {
  /// Whether the tracked lease is still live at a PD TSO physical millisecond.
  #[inline]
  #[must_use]
  pub fn is_live(&self, now_ms: u64) -> bool {
    self.lease.is_some_and(|lease| lease.is_live(now_ms))
  }
}

/// Tracking state machine for one node heartbeat row.
pub struct NodeLeaseWatch {
  node_id: u64,
  key: Vec<u8>,
  current: Cell<u64>,
  tx: WatchTx<NodeLeaseState>,
}

impl NodeLeaseWatch {
  /// Creates a watcher for `node_id` and its initial receiver.
  #[must_use]
  pub fn new(node_id: u64) -> (Self, WatchRx<NodeLeaseState>) {
    let (tx, rx) = watch::channel(NodeLeaseState::default());
    (
      Self {
        node_id,
        key: node_lease_key(node_id),
        current: Cell::new(Tso::ZERO.get()),
        tx,
      },
      rx,
    )
  }

  /// Node whose lease row this watcher follows.
  #[inline]
  #[must_use]
  pub const fn node_id(&self) -> u64 {
    self.node_id
  }

  /// Newest accepted commit watermark.
  #[inline]
  #[must_use]
  pub fn version(&self) -> u64 {
    self.current.get()
  }

  /// Subscribes a new receiver positioned at the current version.
  #[inline]
  #[must_use]
  pub fn subscribe(&self) -> WatchRx<NodeLeaseState> {
    self.tx.subscribe()
  }

  /// Applies one committed control-plane change.
  ///
  /// Changes for another key and stale commit watermarks are ignored. A put
  /// decodes the after-image, a delete clears the lease, and an after-image
  /// carrying another node id is rejected. Returns whether the published state
  /// advanced.
  ///
  /// # Errors
  ///
  /// Returns [`Error::CorruptValue`] when the after-image is not a valid lease
  /// row for this node.
  pub fn apply_cdc(&self, change: &CdcChange) -> Result<bool> {
    self.apply_change(&change.key, change.value.as_deref(), change.commit_ts)
  }

  /// Applies one changed key, after-image and commit watermark.
  ///
  /// # Errors
  ///
  /// Returns [`Error::CorruptValue`] when the after-image is not a valid lease
  /// row for this node.
  pub fn apply_change(&self, key: &[u8], value: Option<&[u8]>, version: Tso) -> Result<bool> {
    if key != self.key.as_slice() || version.get() <= self.current.get() {
      return Ok(false);
    }
    let lease = value.map(NodeLease::decode).transpose()?;
    self.apply_lease(lease, version)
  }

  /// Applies one decoded lease row and commit watermark directly without
  /// re-encoding the key or payload.
  ///
  /// # Errors
  ///
  /// Returns [`Error::CorruptValue`] when `lease` belongs to a different node.
  pub fn apply_lease(&self, lease: Option<NodeLease>, version: Tso) -> Result<bool> {
    if version.get() <= self.current.get() {
      return Ok(false);
    }
    if let Some(lease) = lease
      && lease.node_id.get() != self.node_id
    {
      return Err(Error::CorruptValue);
    }
    self.current.set(version.get());
    Ok(self.tx.send(NodeLeaseState { lease, version }).is_ok())
  }
}

/// Decodes one cancel-signal row and keeps it only while it is live.
///
/// DDL convergence and cancellation listeners share this filter so an expired
/// control-plane row can never cancel a fresh statement.
///
/// # Errors
///
/// Returns [`Error::CorruptValue`] when `raw` is not a valid cancel signal.
pub fn decode_live_cancel_signal(raw: &[u8], now_ms: u64) -> Result<Option<CancelSignal>> {
  let signal = CancelSignal::decode(raw)?;
  Ok(signal.is_live(now_ms).then_some(signal))
}

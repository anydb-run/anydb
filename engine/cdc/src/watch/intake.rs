//! Bounded cross-core intake channel, shared byte ledger, and producer handle.

use core::hint::spin_loop;

use anydb_base::Tso;
use hio_chan::{AsyncRx, MAsyncRx, MAsyncTx, TryRecvErr, TrySendErr, mpmc, mpsc};
use hio_mesh::MeshError;

use super::WatchSourceEvent;
use crate::{Error, Result};

/// Bounded MPSC sender half for cross-core watch producers.
pub(super) type IntakeTx = MAsyncTx<mpsc::Ring<WatchSourceEvent>>;
/// Bounded MPSC receiver half drained by the origin-core router.
pub(super) type IntakeRx = AsyncRx<mpsc::Ring<WatchSourceEvent>>;

type BudgetTx = MAsyncTx<mpmc::One<usize>>;
type BudgetRx = MAsyncRx<mpmc::One<usize>>;

/// Creates a bounded intake channel for external watch producers.
pub(super) fn bounded_intake(cap: usize) -> (IntakeTx, IntakeRx) {
  mpsc::bounded_async(cap.max(1))
}

struct BudgetTokenGuard<'a> {
  tx: &'a BudgetTx,
  val: usize,
}

impl Drop for BudgetTokenGuard<'_> {
  fn drop(&mut self) {
    let _ = self.tx.try_send(self.val);
  }
}

/// Cross-core shared byte reservation ledger spanning intake ring and pending retry queue.
#[derive(Clone)]
pub(super) struct SharedByteBudget {
  tx: BudgetTx,
  rx: BudgetRx,
  cap: usize,
}

impl SharedByteBudget {
  pub(super) fn new(cap: usize) -> Self {
    let (tx, rx) = mpmc::one_async();
    let _ = tx.try_send(0);
    Self {
      tx,
      rx,
      cap: cap.max(1),
    }
  }

  fn with_used<R>(&self, f: impl FnOnce(usize) -> (usize, R)) -> R {
    let cur = loop {
      match self.rx.try_recv() {
        Ok(val) => break val,
        Err(TryRecvErr::Empty) => spin_loop(),
        Err(TryRecvErr::Closed) => break 0,
      }
    };
    let mut guard = BudgetTokenGuard {
      tx: &self.tx,
      val: cur,
    };
    let (next, out) = f(cur);
    guard.val = next;
    out
  }

  pub(super) fn try_reserve(&self, bytes: usize) -> bool {
    if bytes > self.cap {
      return false;
    }
    self.with_used(|cur| match cur.checked_add(bytes) {
      Some(next) if next <= self.cap => (next, true),
      _ => (cur, false),
    })
  }

  #[inline]
  pub(super) fn release(&self, bytes: usize) {
    if bytes > 0 {
      self.with_used(|cur| (cur.saturating_sub(bytes), ()));
    }
  }
}

/// Sends an already byte-reserved [`WatchSourceEvent`], releasing `len` if `tx` rejects it.
pub(super) fn send_reserved(
  core: usize,
  tx: &IntakeTx,
  budget: &SharedByteBudget,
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

/// Owned cross-core producer handle backed by a bounded MPSC ring.
#[derive(Clone)]
pub struct WatchProducer {
  core: usize,
  budget: SharedByteBudget,
  tx: IntakeTx,
}

impl WatchProducer {
  /// Builds a bounded producer handle targeting `core`.
  pub(super) fn new(core: usize, budget: SharedByteBudget, tx: IntakeTx) -> Self {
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
    if self.tx.is_full() || !self.budget.try_reserve(key.len()) {
      return Err(Error::Mesh(MeshError::QueueFull { core: self.core }));
    }
    send_reserved(
      self.core,
      &self.tx,
      &self.budget,
      WatchSourceEvent {
        key: key.to_vec(),
        resolved_ts,
      },
    )
  }

  /// Sends a prebuilt [`WatchSourceEvent`] through the bounded intake ring.
  ///
  /// # Errors
  ///
  /// Returns [`MeshError::QueueFull`] when the intake ring is full or the
  /// shared byte budget is exhausted, or [`MeshError::ChannelClosed`] once closed.
  pub fn send(&self, event: WatchSourceEvent) -> Result<()> {
    if self.tx.is_full() || !self.budget.try_reserve(event.key.len()) {
      return Err(Error::Mesh(MeshError::QueueFull { core: self.core }));
    }
    send_reserved(self.core, &self.tx, &self.budget, event)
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

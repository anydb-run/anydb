//! Cancel-safe single-core synchronization waiters shared by both QUIC stacks.

use std::{cell::Cell, task::Waker};

use hio_sync::Notify;

struct ActiveWaitGuard<'a>(&'a Cell<usize>);

impl Drop for ActiveWaitGuard<'_> {
  #[inline]
  fn drop(&mut self) {
    self.0.set(self.0.get().saturating_sub(1));
  }
}

/// Multi-waiter broadcast primitive backed by [`hio_sync::Notify`] with an
/// active-waiter count and zero-allocation intrusive cancellation.
#[derive(Default)]
pub struct WaitNotify {
  notify: Notify,
  active: Cell<usize>,
}

impl WaitNotify {
  /// Suspends until the next [`Self::wake_all`] broadcast.
  #[inline]
  pub async fn wait(&self) {
    self.active.set(self.active.get().saturating_add(1));
    let _guard = ActiveWaitGuard(&self.active);
    self.notify.notified().await;
  }

  /// Wakes every waiter queued at the time of the call.
  #[inline]
  pub fn wake_all(&self) {
    self.notify.notify_waiter_li();
  }

  /// Wakes one waiter, or stores one permit when none is queued.
  #[inline]
  pub fn wake_one(&self) {
    self.notify.notify_one();
  }

  /// Returns an intrusive [`hio_sync::Notified`] future for `select!` branches.
  #[inline]
  pub fn notified(&self) -> hio_sync::Notified<'_> {
    self.notify.notified()
  }

  /// Number of currently parked waiters.
  #[inline]
  #[must_use]
  pub fn len(&self) -> usize {
    self.active.get()
  }

  /// Whether no waiter is currently parked.
  #[inline]
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.active.get() == 0
  }
}

/// Single-owner waiter slot used by `&mut self` stream read/write operations.
#[derive(Default)]
pub struct SingleWaiter {
  waker: Option<Waker>,
}

impl SingleWaiter {
  /// Stores `waker`, replacing any previous waker only when it differs.
  #[inline]
  pub fn set(&mut self, waker: &Waker) {
    match &mut self.waker {
      Some(existing) if existing.will_wake(waker) => {}
      Some(existing) => existing.clone_from(waker),
      None => self.waker = Some(waker.clone()),
    }
  }

  /// Clears any armed waker without waking it.
  #[inline]
  pub fn clear(&mut self) {
    self.waker = None;
  }

  /// Takes and wakes the armed waker, if any.
  #[inline]
  pub fn wake(&mut self) {
    if let Some(w) = self.waker.take() {
      w.wake();
    }
  }

  /// Returns `true` when a waiter is currently armed.
  #[inline]
  #[must_use]
  pub fn is_armed(&self) -> bool {
    self.waker.is_some()
  }
}

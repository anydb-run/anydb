//! Per-core `!Send` FIFO async gate serializing catalog and WAL state transitions.

use core::{
  cell::{Cell, RefCell},
  future::Future,
  pin::Pin,
  task::{Context, Poll, Waker},
};
use std::collections::VecDeque;

struct Waiter {
  id: u64,
  waker: Waker,
}

/// Per-core `!Send` FIFO async gate serializing catalog refresh and WAL mutations.
#[derive(Default)]
pub struct CatalogGate {
  locked: Cell<bool>,
  next_id: Cell<u64>,
  waiters: RefCell<VecDeque<Waiter>>,
}

impl CatalogGate {
  /// Acquires exclusive access to catalog memory and WAL transitions in FIFO order.
  pub fn acquire(&self) -> CatalogGateAcquire<'_> {
    CatalogGateAcquire {
      gate: self,
      wait_id: None,
      acquired: false,
    }
  }

  fn wake_front_if_unlocked(&self) {
    if self.locked.get() {
      return;
    }
    let next_waker = self.waiters.borrow().front().map(|w| w.waker.clone());
    if let Some(waker) = next_waker {
      waker.wake();
    }
  }
}

/// Future returned by [`CatalogGate::acquire`] resolving to [`CatalogGateGuard`].
pub struct CatalogGateAcquire<'a> {
  gate: &'a CatalogGate,
  wait_id: Option<u64>,
  acquired: bool,
}

impl<'a> Future for CatalogGateAcquire<'a> {
  type Output = CatalogGateGuard<'a>;

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    assert!(!self.acquired, "CatalogGateAcquire polled after completion");
    if let Some(id) = self.wait_id {
      let is_front = !self.gate.locked.get()
        && self
          .gate
          .waiters
          .borrow()
          .front()
          .is_some_and(|w| w.id == id);
      if is_front {
        let _ = self.gate.waiters.borrow_mut().pop_front();
        self.wait_id = None;
        self.gate.locked.set(true);
        self.acquired = true;
        return Poll::Ready(CatalogGateGuard { gate: self.gate });
      }
      let mut waiters = self.gate.waiters.borrow_mut();
      if let Some(waiter) = waiters.iter_mut().find(|w| w.id == id)
        && !waiter.waker.will_wake(cx.waker())
      {
        waiter.waker = cx.waker().clone();
      }
      return Poll::Pending;
    }

    if !self.gate.locked.get() && self.gate.waiters.borrow().is_empty() {
      self.gate.locked.set(true);
      self.acquired = true;
      return Poll::Ready(CatalogGateGuard { gate: self.gate });
    }

    let id = self.gate.next_id.get();
    self.gate.next_id.set(id.wrapping_add(1));
    self.wait_id = Some(id);
    self.gate.waiters.borrow_mut().push_back(Waiter {
      id,
      waker: cx.waker().clone(),
    });
    Poll::Pending
  }
}

impl Drop for CatalogGateAcquire<'_> {
  fn drop(&mut self) {
    let Some(id) = self.wait_id.take() else {
      return;
    };
    let was_front = {
      let mut waiters = self.gate.waiters.borrow_mut();
      if let Some(pos) = waiters.iter().position(|w| w.id == id) {
        let _ = waiters.remove(pos);
        pos == 0
      } else {
        false
      }
    };
    if was_front {
      self.gate.wake_front_if_unlocked();
    }
  }
}

/// RAII guard releasing [`CatalogGate`] ownership and waking the next waiter on drop.
pub struct CatalogGateGuard<'a> {
  gate: &'a CatalogGate,
}

impl Drop for CatalogGateGuard<'_> {
  fn drop(&mut self) {
    self.gate.locked.set(false);
    self.gate.wake_front_if_unlocked();
  }
}

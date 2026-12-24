//! Single-core `!Send` drain gate and local notification primitives for compaction workers.

use core::{
  cell::{Cell, RefCell},
  future::Future,
  pin::Pin,
  task::{Context, Poll, Waker},
};
use std::rc::Rc;

struct DrainInner {
  draining: Cell<bool>,
  in_flight: Cell<usize>,
  waker_li: RefCell<Vec<Waker>>,
}

impl DrainInner {
  fn wake_all(&self) {
    let mut li = self.waker_li.borrow_mut();
    for waker in li.drain(..) {
      waker.wake();
    }
  }

  fn finish_one(&self) {
    let cur = self.in_flight.get();
    if cur > 0 {
      let next = cur - 1;
      self.in_flight.set(next);
      if next == 0 && self.draining.get() {
        self.wake_all();
      }
    }
  }
}

/// Single-core `!Send` gate refusing new claims during drain and notifying waiters when idle.
#[derive(Clone)]
pub struct DrainGate {
  inner: Rc<DrainInner>,
}

impl Default for DrainGate {
  fn default() -> Self {
    Self::new()
  }
}

impl DrainGate {
  /// Creates an open drain gate.
  pub fn new() -> Self {
    Self {
      inner: Rc::new(DrainInner {
        draining: Cell::new(false),
        in_flight: Cell::new(0),
        waker_li: RefCell::new(Vec::new()),
      }),
    }
  }

  /// Acquires an in-flight guard unless draining has already started.
  pub fn enter(&self) -> Option<DrainGuard> {
    if self.inner.draining.get() {
      return None;
    }
    self
      .inner
      .in_flight
      .set(self.inner.in_flight.get().saturating_add(1));
    Some(DrainGuard {
      inner: Rc::clone(&self.inner),
    })
  }

  /// Marks the gate draining so future [`DrainGate::enter`] calls return `None`.
  pub fn begin_drain(&self) {
    self.inner.draining.set(true);
    if self.inner.in_flight.get() == 0 {
      self.inner.wake_all();
    }
  }

  /// Returns `true` once draining has started.
  #[inline]
  pub fn is_draining(&self) -> bool {
    self.inner.draining.get()
  }

  /// Number of active [`DrainGuard`] tokens currently held.
  #[inline]
  pub fn in_flight(&self) -> usize {
    self.inner.in_flight.get()
  }

  /// Begins draining and returns a future resolving once `in_flight()` drops to zero.
  pub fn drained(&self) -> DrainFut {
    self.begin_drain();
    DrainFut {
      inner: Rc::clone(&self.inner),
    }
  }
}

/// Future resolving when all in-flight [`DrainGuard`] tokens have been dropped.
pub struct DrainFut {
  inner: Rc<DrainInner>,
}

impl Future for DrainFut {
  type Output = ();

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    if self.inner.in_flight.get() == 0 {
      return Poll::Ready(());
    }
    let waker = cx.waker();
    let mut li = self.inner.waker_li.borrow_mut();
    if !li.iter().any(|existing| existing.will_wake(waker)) {
      li.push(waker.clone());
    }
    Poll::Pending
  }
}

/// RAII token tracking one active in-flight compaction job or claim attempt.
pub struct DrainGuard {
  inner: Rc<DrainInner>,
}

impl Drop for DrainGuard {
  fn drop(&mut self) {
    self.inner.finish_one();
  }
}

/// Single-core `!Send` one-slot wakeup signal without external sync dependencies.
pub struct LocalNotify {
  notified: Cell<bool>,
  waker: RefCell<Option<Waker>>,
}

impl Default for LocalNotify {
  fn default() -> Self {
    Self::new()
  }
}

impl LocalNotify {
  /// Creates a new unnotified signal.
  pub const fn new() -> Self {
    Self {
      notified: Cell::new(false),
      waker: RefCell::new(None),
    }
  }

  /// Records a wakeup and wakes the current waiter if one is registered.
  pub fn notify_one(&self) {
    self.notified.set(true);
    if let Some(waker) = self.waker.borrow_mut().take() {
      waker.wake();
    }
  }

  /// Returns a future resolving when [`LocalNotify::notify_one`] is called.
  pub fn notified(&self) -> NotifiedFut<'_> {
    NotifiedFut { notify: self }
  }
}

/// Future returned by [`LocalNotify::notified`].
pub struct NotifiedFut<'a> {
  notify: &'a LocalNotify,
}

impl Future for NotifiedFut<'_> {
  type Output = ();

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    if self.notify.notified.replace(false) {
      return Poll::Ready(());
    }
    let waker = cx.waker();
    let mut slot = self.notify.waker.borrow_mut();
    if !slot.as_ref().is_some_and(|w| w.will_wake(waker)) {
      *slot = Some(waker.clone());
    }
    Poll::Pending
  }
}

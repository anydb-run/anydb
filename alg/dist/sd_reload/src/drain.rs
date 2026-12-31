//! Single-core `!Send` graceful in-flight task drain gate with async notification.

use core::{
  cell::{Cell, RefCell},
  future::Future,
  pin::Pin,
  task::{Context, Poll, Waker},
};
use std::rc::Rc;

use crate::error::{Error, Result};

struct WakerEntry {
  slot_gen: u64,
  waker: Waker,
}

#[derive(Default)]
struct WakerSlotSet {
  slots: Vec<Option<WakerEntry>>,
  free_li: Vec<usize>,
  next_gen: u64,
  active_cnt: usize,
}

impl WakerSlotSet {
  fn register(&mut self, slot: &mut Option<(usize, u64)>, waker: &Waker) {
    if let Some((idx, slot_gen)) = *slot
      && let Some(Some(entry)) = self.slots.get_mut(idx)
      && entry.slot_gen == slot_gen
    {
      if !entry.waker.will_wake(waker) {
        entry.waker = waker.clone();
      }
      return;
    }

    self.next_gen = self.next_gen.wrapping_add(1);
    let slot_gen = self.next_gen;
    let entry = Some(WakerEntry {
      slot_gen,
      waker: waker.clone(),
    });
    let idx = if let Some(free_idx) = self.free_li.pop() {
      self.slots[free_idx] = entry;
      free_idx
    } else {
      let idx = self.slots.len();
      self.slots.push(entry);
      idx
    };
    self.active_cnt = self.active_cnt.saturating_add(1);
    *slot = Some((idx, slot_gen));
  }

  fn remove(&mut self, slot: &mut Option<(usize, u64)>) {
    let Some((idx, slot_gen)) = slot.take() else {
      return;
    };
    if let Some(cell @ Some(_)) = self.slots.get_mut(idx)
      && cell
        .as_ref()
        .is_some_and(|entry| entry.slot_gen == slot_gen)
    {
      *cell = None;
      self.active_cnt = self.active_cnt.saturating_sub(1);
      if self.active_cnt == 0 {
        self.slots.clear();
        self.free_li.clear();
      } else {
        self.free_li.push(idx);
      }
    }
  }

  fn take_all(&mut self) -> Vec<Waker> {
    if self.active_cnt == 0 {
      return Vec::new();
    }
    let mut out = Vec::with_capacity(self.active_cnt);
    for item in self.slots.drain(..).flatten() {
      out.push(item.waker);
    }
    self.free_li.clear();
    self.active_cnt = 0;
    out
  }
}

#[derive(Clone, Copy)]
enum WaitKind {
  Drained,
  Draining,
}

struct DrainInner {
  draining: Cell<bool>,
  in_flight: Cell<usize>,
  waker_li: RefCell<WakerSlotSet>,
  draining_waker_li: RefCell<WakerSlotSet>,
  idle_waker_li: RefCell<WakerSlotSet>,
}

impl DrainInner {
  #[inline]
  fn slot_set(&self, kind: WaitKind) -> &RefCell<WakerSlotSet> {
    match kind {
      WaitKind::Drained => &self.waker_li,
      WaitKind::Draining => &self.draining_waker_li,
    }
  }

  #[inline]
  fn is_ready(&self, kind: WaitKind) -> bool {
    match kind {
      WaitKind::Drained => self.in_flight.get() == 0,
      WaitKind::Draining => self.draining.get(),
    }
  }

  fn wake_set(&self, kind: WaitKind) {
    // Release the `RefMut` before calling `wake()` so reentrant polls inside an
    // inline waker never panic with `BorrowMutError`.
    let wakers = self.slot_set(kind).borrow_mut().take_all();
    for waker in wakers {
      waker.wake();
    }
  }

  fn finish_one(&self) {
    let cur = self.in_flight.get();
    if cur > 0 {
      let next = cur - 1;
      self.in_flight.set(next);
      if next == 0 {
        if self.draining.get() {
          self.wake_set(WaitKind::Drained);
        }
        self.wake_idle();
      }
    }
  }

  fn wake_idle(&self) {
    // Release the `RefMut` before calling `wake()` so reentrant polls never panic.
    let wakers = self.idle_waker_li.borrow_mut().take_all();
    for waker in wakers {
      waker.wake();
    }
  }
}

/// Single-core `!Send` drain gate that refuses new work during reload/stop and
/// notifies async waiters when active guards drop to zero.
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
  /// Creates an open gate accepting new work.
  pub fn new() -> Self {
    Self {
      inner: Rc::new(DrainInner {
        draining: Cell::new(false),
        in_flight: Cell::new(0),
        waker_li: RefCell::new(WakerSlotSet::default()),
        draining_waker_li: RefCell::new(WakerSlotSet::default()),
        idle_waker_li: RefCell::new(WakerSlotSet::default()),
      }),
    }
  }

  /// Acquires one in-flight guard unless the gate has begun draining.
  pub fn enter(&self) -> Option<DrainGuard> {
    if self.inner.draining.get() {
      return None;
    }
    self.inner.in_flight.set(self.inner.in_flight.get() + 1);
    Some(DrainGuard {
      inner: Rc::clone(&self.inner),
    })
  }

  /// Transitions the gate into draining state so subsequent `enter` calls return `None`.
  pub fn begin_drain(&self) {
    self.inner.draining.set(true);
    self.inner.wake_set(WaitKind::Draining);
    if self.inner.in_flight.get() == 0 {
      self.inner.wake_set(WaitKind::Drained);
    }
  }

  /// Re-opens the gate (for example when a reload preflight fails and the old process stays up).
  pub fn cancel_drain(&self) {
    self.inner.draining.set(false);
  }

  /// Returns `true` once draining has started.
  #[inline]
  pub fn is_draining(&self) -> bool {
    self.inner.draining.get()
  }

  /// Number of active [`DrainGuard`] handles currently held.
  #[inline]
  pub fn in_flight(&self) -> usize {
    self.inner.in_flight.get()
  }

  /// Checks whether all in-flight guards have completed without blocking.
  pub fn try_drained(&self) -> Result<()> {
    let remaining = self.inner.in_flight.get();
    if remaining == 0 {
      Ok(())
    } else {
      Err(Error::DrainTimeout { remaining })
    }
  }

  /// Begins draining and returns a future resolving when `in_flight()` reaches zero.
  pub fn drained(&self) -> DrainFut {
    self.begin_drain();
    DrainFut(WaitState::new(&self.inner, WaitKind::Drained))
  }

  /// Returns a future resolving as soon as this gate enters the draining state.
  pub fn wait_draining(&self) -> impl Future<Output = ()> + 'static {
    WaitState::new(&self.inner, WaitKind::Draining)
  }

  /// Notifies idle waiters that the externally tracked active count changed.
  pub fn notify_idle_progress(&self) {
    self.inner.wake_idle();
  }

  /// Returns a future resolving once every in-flight guard and `active` report
  /// zero. The wait is wake-driven: guard completion wakes it directly, and the
  /// owner of an external counter reports changes with [`DrainGate::notify_idle_progress`].
  pub fn wait_idle<F>(&self, active: F) -> impl Future<Output = ()>
  where
    F: Fn() -> usize,
  {
    IdleWait {
      inner: Rc::clone(&self.inner),
      active,
      slot: Cell::new(None),
    }
  }
}

struct WaitState {
  inner: Rc<DrainInner>,
  kind: WaitKind,
  slot: Option<(usize, u64)>,
}

impl WaitState {
  fn new(inner: &Rc<DrainInner>, kind: WaitKind) -> Self {
    Self {
      inner: Rc::clone(inner),
      kind,
      slot: None,
    }
  }
}

impl Future for WaitState {
  type Output = ();

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    if this.inner.is_ready(this.kind) {
      if this.slot.is_some() {
        this
          .inner
          .slot_set(this.kind)
          .borrow_mut()
          .remove(&mut this.slot);
      }
      return Poll::Ready(());
    }
    this
      .inner
      .slot_set(this.kind)
      .borrow_mut()
      .register(&mut this.slot, cx.waker());
    Poll::Pending
  }
}

impl Drop for WaitState {
  fn drop(&mut self) {
    if self.slot.is_some() {
      self
        .inner
        .slot_set(self.kind)
        .borrow_mut()
        .remove(&mut self.slot);
    }
  }
}

/// Future returned by [`DrainGate::wait_idle`].
struct IdleWait<F> {
  inner: Rc<DrainInner>,
  active: F,
  slot: Cell<Option<(usize, u64)>>,
}

impl<F: Fn() -> usize> Future for IdleWait<F> {
  type Output = ();

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let mut slot = self.slot.get();
    if self.inner.in_flight.get() == 0 && (self.active)() == 0 {
      if slot.is_some() {
        self.inner.idle_waker_li.borrow_mut().remove(&mut slot);
        self.slot.set(slot);
      }
      return Poll::Ready(());
    }
    self
      .inner
      .idle_waker_li
      .borrow_mut()
      .register(&mut slot, cx.waker());
    self.slot.set(slot);
    Poll::Pending
  }
}

impl<F> Drop for IdleWait<F> {
  fn drop(&mut self) {
    let mut slot = self.slot.get();
    if slot.is_some() {
      self.inner.idle_waker_li.borrow_mut().remove(&mut slot);
      self.slot.set(slot);
    }
  }
}

/// Future returned by [`DrainGate::drained`].
pub struct DrainFut(WaitState);

impl Future for DrainFut {
  type Output = ();

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    Pin::new(&mut self.0).poll(cx)
  }
}

/// RAII token representing one active in-flight unit of work.
pub struct DrainGuard {
  inner: Rc<DrainInner>,
}

impl Drop for DrainGuard {
  fn drop(&mut self) {
    self.inner.finish_one();
  }
}

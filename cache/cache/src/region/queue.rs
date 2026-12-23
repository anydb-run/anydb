//! Cancel-safe `!Send` single-writer FIFO queue replacing async mutexes.

use core::{
  cell::{Cell, RefCell, RefMut},
  future::Future,
  pin::Pin,
  task::{Context, Poll, Waker},
};
use std::{collections::VecDeque, rc::Rc};

struct WaitSlot {
  granted: Cell<bool>,
  cancelled: Cell<bool>,
  waker: RefCell<Option<Waker>>,
}

struct QueueInner {
  locked: bool,
  waiters: VecDeque<Rc<WaitSlot>>,
}

/// Single-threaded FIFO writer queue with cancel-safe lock handoff.
pub(super) struct WriteQueue {
  inner: RefCell<QueueInner>,
}

impl WriteQueue {
  pub(super) fn new() -> Self {
    Self {
      inner: RefCell::new(QueueInner {
        locked: false,
        waiters: VecDeque::new(),
      }),
    }
  }

  pub(super) fn acquire(&self) -> WriteQueueFut<'_> {
    WriteQueueFut {
      queue: self,
      slot: None,
      acquired: false,
    }
  }

  fn release(&self) {
    let wake = {
      let mut inner = self.inner.borrow_mut();
      let mut next_waker = None;
      while let Some(slot) = inner.waiters.pop_front() {
        if slot.cancelled.get() {
          continue;
        }
        slot.granted.set(true);
        next_waker = slot.waker.borrow_mut().take();
        return drop_and_wake(inner, next_waker);
      }
      inner.locked = false;
      next_waker
    };
    if let Some(w) = wake {
      w.wake();
    }
  }
}

#[inline]
fn drop_and_wake(inner: RefMut<'_, QueueInner>, waker: Option<Waker>) {
  drop(inner);
  if let Some(w) = waker {
    w.wake();
  }
}

/// Guard held while the current task owns the single-writer slot.
pub(super) struct WriteQueueGuard<'a> {
  queue: &'a WriteQueue,
}

impl Drop for WriteQueueGuard<'_> {
  fn drop(&mut self) {
    self.queue.release();
  }
}

/// Cancel-safe future waiting in FIFO order for [`WriteQueue`].
pub(super) struct WriteQueueFut<'a> {
  queue: &'a WriteQueue,
  slot: Option<Rc<WaitSlot>>,
  acquired: bool,
}

impl<'a> Future for WriteQueueFut<'a> {
  type Output = WriteQueueGuard<'a>;

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    if self.acquired {
      return Poll::Ready(WriteQueueGuard { queue: self.queue });
    }
    if let Some(slot) = &self.slot {
      if slot.granted.get() {
        self.acquired = true;
        self.slot = None;
        return Poll::Ready(WriteQueueGuard { queue: self.queue });
      }
      let mut waker = slot.waker.borrow_mut();
      if waker.as_ref().is_none_or(|w| !w.will_wake(cx.waker())) {
        *waker = Some(cx.waker().clone());
      }
      return Poll::Pending;
    }

    let mut inner = self.queue.inner.borrow_mut();
    if !inner.locked {
      inner.locked = true;
      drop(inner);
      self.acquired = true;
      return Poll::Ready(WriteQueueGuard { queue: self.queue });
    }
    let slot = Rc::new(WaitSlot {
      granted: Cell::new(false),
      cancelled: Cell::new(false),
      waker: RefCell::new(Some(cx.waker().clone())),
    });
    inner.waiters.push_back(Rc::clone(&slot));
    drop(inner);
    self.slot = Some(slot);
    Poll::Pending
  }
}

impl Drop for WriteQueueFut<'_> {
  fn drop(&mut self) {
    if self.acquired {
      return;
    }
    if let Some(slot) = self.slot.take() {
      if slot.granted.get() {
        self.queue.release();
      } else {
        slot.cancelled.set(true);
        let _ = slot.waker.borrow_mut().take();
      }
    }
  }
}

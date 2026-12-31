//! Shared bounded accept fan-in state for multi-address QUIC endpoint sets.

use core::result::Result as CoreResult;
use std::{
  cell::{Cell, RefCell},
  collections::VecDeque,
  pin::pin,
};

use hio_sync::Notify;

use crate::error::Error;

/// Default bounded capacity of the shared accept queue across an endpoint set.
pub const DEFAULT_ACCEPT_QUEUE_CAP: usize = 256;

/// Error constructor required by [`AcceptFanIn`] for its closed and draining states.
pub trait AcceptFailure {
  /// Returns the error reported while the endpoint set is draining.
  fn draining() -> Self;

  /// Returns the error reported once the endpoint set is fully closed.
  fn closed() -> Self;

  /// Clones this error into an owned value with the same classification and payload.
  fn clone_owned(&self) -> Self;
}

impl AcceptFailure for Error {
  #[inline]
  fn draining() -> Self {
    Self::Draining
  }

  #[inline]
  fn closed() -> Self {
    Self::Closed
  }

  #[inline]
  fn clone_owned(&self) -> Self {
    Error::clone_owned(self)
  }
}

/// Bounded shared accept queue and lifecycle state for a multi-address endpoint set.
///
/// Every member endpoint pushes accepted connections into one queue and observes
/// the same fatal-error, draining, and closed flags. `accept` always reports a
/// recorded fatal error before the generic draining state.
pub struct AcceptFanIn<C, E = Error> {
  accept_q: RefCell<VecDeque<C>>,
  accept_cap: usize,
  accept_notify: Notify,
  space_notify: Notify,
  fatal_err: RefCell<Option<E>>,
  draining: Cell<bool>,
  closed: Cell<bool>,
  active_tasks: Cell<usize>,
}

impl<C, E: AcceptFailure> AcceptFanIn<C, E> {
  /// Creates shared fan-in state for `active_tasks` member endpoints with a
  /// bounded accept queue capacity of at least one.
  #[must_use]
  pub fn new(active_tasks: usize, accept_queue_cap: usize) -> Self {
    let cap = accept_queue_cap.max(1);
    Self {
      accept_q: RefCell::new(VecDeque::with_capacity(cap.min(DEFAULT_ACCEPT_QUEUE_CAP))),
      accept_cap: cap,
      accept_notify: Notify::new(),
      space_notify: Notify::new(),
      fatal_err: RefCell::new(None),
      draining: Cell::new(false),
      closed: Cell::new(false),
      active_tasks: Cell::new(active_tasks),
    }
  }

  /// Records a fatal member-endpoint error once and wakes pending acceptors.
  pub fn record_fatal_err(&self, err: E) {
    {
      let mut slot = self.fatal_err.borrow_mut();
      if slot.is_none() {
        *slot = Some(err);
      }
    }
    self.accept_notify.notify_waiter_li();
  }

  fn fatal_err_snapshot(&self) -> Option<E> {
    self
      .fatal_err
      .borrow()
      .as_ref()
      .map(AcceptFailure::clone_owned)
  }

  /// Marks the set draining without discarding already queued connections.
  pub fn begin_drain(&self) {
    self.draining.set(true);
    self.accept_notify.notify_waiter_li();
    self.space_notify.notify_waiter_li();
  }

  /// Marks the set draining and closed, clears queued connections, and wakes waiters.
  pub fn close_now(&self) {
    self.draining.set(true);
    self.closed.set(true);
    self.accept_q.borrow_mut().clear();
    self.accept_notify.notify_waiter_li();
    self.space_notify.notify_waiter_li();
  }

  /// Returns `true` after [`Self::begin_drain`] or [`Self::close_now`] was called.
  #[must_use]
  pub fn is_draining(&self) -> bool {
    self.draining.get()
  }

  /// Returns `true` after [`Self::close_now`] was called.
  #[must_use]
  pub fn is_closed(&self) -> bool {
    self.closed.get()
  }

  /// Returns the number of accepted connections currently buffered in the shared queue.
  #[must_use]
  pub fn pending_accept_len(&self) -> usize {
    self.accept_q.borrow().len()
  }

  /// Records that one member accept task has exited and wakes pending acceptors.
  pub fn task_finished(&self) {
    let rem = self.active_tasks.get().saturating_sub(1);
    self.active_tasks.set(rem);
    self.accept_notify.notify_waiter_li();
  }

  /// Waits until the shared accept queue has room, the set is draining, or it is closed.
  pub async fn wait_for_space(&self) {
    loop {
      let mut space = pin!(self.space_notify.notified());
      space.as_mut().enable();
      if self.closed.get() || self.draining.get() || self.accept_q.borrow().len() < self.accept_cap
      {
        return;
      }
      space.await;
    }
  }

  /// Pushes `conn` into the shared queue, waiting for capacity unless the set closes first.
  pub async fn push_conn(&self, conn: C) {
    loop {
      let mut space = pin!(self.space_notify.notified());
      space.as_mut().enable();
      if self.closed.get() {
        return;
      }
      {
        let mut q = self.accept_q.borrow_mut();
        if q.len() < self.accept_cap {
          q.push_back(conn);
          drop(q);
          self.accept_notify.notify_waiter_li();
          return;
        }
      }
      space.await;
    }
  }

  /// Accepts the next queued connection, reporting fatal errors before draining or close.
  pub async fn accept(&self) -> CoreResult<C, E> {
    loop {
      let mut accepted = pin!(self.accept_notify.notified());
      accepted.as_mut().enable();
      if let Some(c) = self.accept_q.borrow_mut().pop_front() {
        self.space_notify.notify_waiter_li();
        return Ok(c);
      }
      if let Some(err) = self.fatal_err_snapshot() {
        return Err(err);
      }
      if self.draining.get() {
        return Err(E::draining());
      }
      if self.closed.get() || self.active_tasks.get() == 0 {
        return Err(E::closed());
      }
      accepted.await;
    }
  }
}

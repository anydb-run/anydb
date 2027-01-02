//! Bounded FIFO admission quota with cancellation-safe waiter reservations.
//!
//! Single-core offload/pool dispatchers use [`PermitQuota`] to cap in-flight
//! worker jobs while preserving FIFO fairness: a waiter woken by a released
//! permit consumes its reservation on the next poll instead of racing fresh
//! callers.

use alloc::collections::VecDeque;
use core::task::Waker;

/// One submitter parked until a [`PermitQuota`] grants it a slot.
pub struct PermitWaiter {
  id: u64,
  granted: bool,
  waker: Option<Waker>,
}

/// Loop-side admission budget bounding concurrent in-flight worker jobs.
pub struct PermitQuota {
  held: usize,
  granted: usize,
  max: usize,
  next_id: u64,
  waiter_li: VecDeque<PermitWaiter>,
}

impl PermitQuota {
  /// Creates a budget of `max` permits with no queued waiters.
  #[must_use]
  #[inline]
  pub fn new(max: usize) -> Self {
    Self {
      held: 0,
      granted: 0,
      max,
      next_id: 0,
      waiter_li: VecDeque::new(),
    }
  }

  /// Takes one permit for the polling submitter, reporting whether it may post.
  pub fn take(&mut self, waiter: &mut Option<u64>) -> bool {
    let Some(id) = *waiter else {
      return self.take_fresh();
    };
    match self.waiter_li.iter().position(|entry| entry.id == id) {
      None => {
        *waiter = None;
        self.take_fresh()
      }
      Some(idx) => {
        if !self.waiter_li[idx].granted {
          return false;
        }
        self.waiter_li.remove(idx);
        self.granted -= 1;
        self.held += 1;
        *waiter = None;
        true
      }
    }
  }

  fn take_fresh(&mut self) -> bool {
    if self.held + self.granted >= self.max || self.waiter_li.iter().any(|entry| !entry.granted) {
      return false;
    }
    self.held += 1;
    true
  }

  /// Parks `waker` behind queued waiters or refreshes its existing entry.
  ///
  /// Any displaced waker is returned so the caller drops it outside its state
  /// borrow.
  pub fn park(&mut self, waiter: &mut Option<u64>, waker: &Waker) -> Option<Waker> {
    if let Some(id) = *waiter
      && let Some(entry) = self.waiter_li.iter_mut().find(|entry| entry.id == id)
    {
      return match &entry.waker {
        Some(cur) if cur.will_wake(waker) => None,
        _ => entry.waker.replace(waker.clone()),
      };
    }
    let id = self.next_id;
    self.next_id += 1;
    *waiter = Some(id);
    self.waiter_li.push_back(PermitWaiter {
      id,
      granted: false,
      waker: Some(waker.clone()),
    });
    None
  }

  /// Drops the entry `id` of a cancelled submitter so its waker drops outside
  /// the caller borrow.
  pub fn give_up(&mut self, id: u64) -> Option<PermitWaiter> {
    let idx = self.waiter_li.iter().position(|entry| entry.id == id)?;
    let entry = self.waiter_li.remove(idx)?;
    if entry.granted {
      self.granted -= 1;
    }
    Some(entry)
  }

  /// Reserves one permit unconditionally (used by diagnostic/probe callers).
  #[inline]
  pub fn hold(&mut self) {
    self.held += 1;
  }

  /// Releases the permit of a finished job and returns the next waiter's waker.
  pub fn release(&mut self) -> Option<Waker> {
    self.held -= 1;
    self.hand_out()
  }

  /// Grants one available permit to the oldest ungranted waiter and returns its
  /// waker.
  pub fn hand_out(&mut self) -> Option<Waker> {
    if self.held + self.granted >= self.max {
      return None;
    }
    let waiter = self.waiter_li.iter_mut().find(|entry| !entry.granted)?;
    waiter.granted = true;
    let waker = waiter.waker.take();
    self.granted += 1;
    waker
  }
}

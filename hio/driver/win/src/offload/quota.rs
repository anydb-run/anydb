//! Admission budget that bounds the jobs one loop keeps on the offload worker.

use core::task::Waker;
use std::collections::VecDeque;

/// Jobs one loop keeps in flight on the offload worker.
///
/// The bound caps the slots, payloads and queue entries a stalled redirector
/// call can hold, so a caller that gave up on a call and tries again waits for
/// a permit instead of queueing another job behind the parked one.
pub(crate) const INFLIGHT_MAX: usize = 256;

/// Part of [`INFLIGHT_MAX`] reserved for file closes.
pub(super) const CLOSE_INFLIGHT_MAX: usize = 16;

/// Part of [`INFLIGHT_MAX`] the ordinary submit path may use.
pub(super) const JOB_INFLIGHT_MAX: usize = INFLIGHT_MAX - CLOSE_INFLIGHT_MAX;

/// Admission budget one offload job draws on.
#[derive(Clone, Copy)]
pub(super) enum Quota {
  /// Ordinary submission sharing [`JOB_INFLIGHT_MAX`].
  Job,
  /// File close drawing on the reserve of [`CLOSE_INFLIGHT_MAX`].
  #[cfg(feature = "fs")]
  Close,
}

/// One submitter parked until its budget has room for its job.
pub(super) struct PermitWaiter {
  /// Identifier the waiting future looks its entry up by.
  id: u64,
  /// Whether a permit is already reserved for this waiter.
  granted: bool,
  /// Task to wake once the reservation arrives, taken out when it is woken.
  waker: Option<Waker>,
}

/// Loop-side admission budget of one kind of offload job.
///
/// The budget counts the jobs that still own a slot, so a submission only
/// allocates its slot after a permit was granted and returns that permit when
/// the slot is released. A waiter is granted a reservation before it polls
/// again, which keeps a permit released during a harvest from reaching a
/// submitter that arrives later.
pub(super) struct PermitQuota {
  /// Permits held by jobs that still own a slot.
  held: usize,
  /// Permits reserved for waiters that were woken and have not polled yet.
  granted: usize,
  /// Permits this budget hands out.
  max: usize,
  /// Identifier of the next parked submitter.
  next_id: u64,
  /// Submitters waiting in arrival order.
  waiter_li: VecDeque<PermitWaiter>,
}

impl PermitQuota {
  /// Creates a budget of `max` permits without a waiter.
  #[inline]
  pub(super) fn new(max: usize) -> Self {
    Self {
      held: 0,
      granted: 0,
      max,
      next_id: 0,
      waiter_li: VecDeque::new(),
    }
  }

  /// Takes one permit for the polling submitter, reporting whether it may post
  /// its job.
  ///
  /// A submitter that owns a queue entry consumes the reservation handed to
  /// that entry. One without an entry only takes a permit the budget has
  /// already granted to nobody, so the room it sees is really free.
  pub(super) fn take(&mut self, waiter: &mut Option<u64>) -> bool {
    let Some(id) = *waiter else {
      return self.take_fresh();
    };
    match self.waiter_li.iter().position(|entry| entry.id == id) {
      // No path drops an entry behind the future that owns it, so a stale
      // identifier only parks again while the room is asked for directly.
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

  /// Takes one permit for a submitter that owns no queue entry.
  ///
  /// Such a submitter only takes room that belongs to no waiter, so a queued
  /// waiter is never overtaken.
  fn take_fresh(&mut self) -> bool {
    if self.held + self.granted >= self.max || self.waiter_li.iter().any(|entry| !entry.granted) {
      return false;
    }
    self.held += 1;
    true
  }

  /// Parks the submitter behind the waiters already queued, or refreshes the
  /// waker of its own entry, and reports the waker this displaced.
  ///
  /// The displaced waker leaves the caller's state borrow before it drops: a
  /// waker destructor is user code and may re-enter the driver.
  pub(super) fn park(&mut self, waiter: &mut Option<u64>, waker: &Waker) -> Option<Waker> {
    if let Some(id) = *waiter
      && let Some(entry) = self.waiter_li.iter_mut().find(|entry| entry.id == id)
    {
      // A repeated poll from the same task keeps the parked clone instead of
      // cloning and dropping one per turn.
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

  /// Drops the queue entry `id` of a cancelled submitter and reports it, so the
  /// caller releases the waker it still holds after the state borrow ends.
  pub(super) fn give_up(&mut self, id: u64) -> Option<PermitWaiter> {
    let idx = self.waiter_li.iter().position(|entry| entry.id == id)?;
    let entry = self.waiter_li.remove(idx)?;
    if entry.granted {
      self.granted -= 1;
    }
    Some(entry)
  }

  /// Takes one permit without waiting, for a test probe that has to reach the
  /// worker regardless of the budget.
  #[cfg(feature = "test-support")]
  pub(super) fn hold(&mut self) {
    self.held += 1;
  }

  /// Releases the permit of one finished job and reports the waiter that
  /// inherited it, which the caller wakes after the state borrow ends.
  pub(super) fn release(&mut self) -> Option<Waker> {
    self.held -= 1;
    self.hand_out()
  }

  /// Grants the reservation of the first waiter that owns none while the budget
  /// has room, and reports the waker to notify.
  pub(super) fn hand_out(&mut self) -> Option<Waker> {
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

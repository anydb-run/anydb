#![cfg(all(target_os = "linux", any(feature = "tcp", feature = "uds")))]

//! Inline-first waker list for the multishot entries.
//!
//! A multishot accept or receive entry usually serves one caller, so its waker
//! lives inline and the heap vector is only allocated when a second caller
//! parks on the same entry. Draining appends straight into the loop's reused
//! scratch buffer, so a completion never allocates a fresh waker list.

use std::{cell::RefCell, rc::Rc, task::Waker};

use hio_slab::{DeferQueue, ReadyKey};

use crate::uring::DriverInner;

/// Wakers of the callers parked on one multishot entry.
pub(crate) struct MultiWaker {
  /// Waker of the first parked caller, stored without an allocation.
  pub(crate) first: Option<(u64, Waker)>,
  /// Additional callers; empty for the common single-waiter entry.
  pub(crate) rest_li: Vec<(u64, Waker)>,
  /// Next per-entry token handed to a newly parked caller.
  next_token: u64,
}

impl MultiWaker {
  /// Creates an empty list without allocating.
  #[inline]
  pub(crate) const fn new() -> Self {
    Self {
      first: None,
      rest_li: Vec::new(),
      next_token: 0,
    }
  }

  /// Parks a caller that keeps one token for its whole life in this entry.
  ///
  /// The first call hands out the entry's next token; a repoll replaces this
  /// caller's own waker and never disturbs another parked caller, even when
  /// both futures share the same task waker.
  pub(crate) fn park_next(&mut self, slot: &mut Option<u64>, waker: &Waker) {
    let token = match *slot {
      Some(token) => token,
      None => {
        let token = self.next_token;
        self.next_token = self.next_token.wrapping_add(1);
        *slot = Some(token);
        token
      }
    };
    self.park(token, waker);
  }

  /// Registers `waker` for `token`, keeping an existing waker that targets it.
  pub(crate) fn park(&mut self, token: u64, waker: &Waker) {
    if let Some((id, slot)) = self.first.as_mut()
      && *id == token
    {
      if !slot.will_wake(waker) {
        *slot = waker.clone();
      }
      return;
    }
    if let Some((_, slot)) = self.rest_li.iter_mut().find(|(id, _)| *id == token) {
      if !slot.will_wake(waker) {
        *slot = waker.clone();
      }
      return;
    }
    if self.first.is_none() {
      self.first = Some((token, waker.clone()));
    } else {
      self.rest_li.push((token, waker.clone()));
    }
  }

  /// Moves every waker into `out`, leaving no allocation behind.
  pub(crate) fn drain(&mut self, out: &mut Vec<Waker>) {
    if let Some((_, waker)) = self.first.take() {
      out.push(waker);
    }
    out.extend(self.rest_li.drain(..).map(|(_, waker)| waker));
  }

  /// Clones every waker into `out`, keeping the registrations in place.
  ///
  /// A terminal completion wakes the parked callers but leaves their tokens
  /// listed, so each caller still observes the outcome the entry holds in
  /// `idle` and the last one to leave prunes the finished entry.
  pub(crate) fn wake_all(&mut self, out: &mut Vec<Waker>) {
    if let Some((_, waker)) = self.first.as_ref() {
      out.push(waker.clone());
    }
    out.extend(self.rest_li.iter().map(|(_, waker)| waker.clone()));
  }

  /// Whether no caller is parked on this list.
  #[inline]
  pub(crate) fn is_empty(&self) -> bool {
    self.first.is_none() && self.rest_li.is_empty()
  }

  /// Removes the waiter `token`, promoting a spilled caller into the inline slot.
  pub(crate) fn remove(&mut self, token: u64) {
    if self.first.as_ref().is_some_and(|(id, _)| *id == token) {
      self.first = None;
      if !self.rest_li.is_empty() {
        self.first = Some(self.rest_li.swap_remove(0));
      }
      return;
    }
    if let Some(pos) = self.rest_li.iter().position(|(id, _)| *id == token) {
      self.rest_li.swap_remove(pos);
    }
  }
}

impl Default for MultiWaker {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

/// Accessor that resolves a multishot entry to its waker list.
type WakerEntryOf = fn(&mut DriverInner, ReadyKey) -> Option<&mut MultiWaker>;

/// Removes a finished entry that no caller observes any more.
type PruneEntry = fn(&mut DriverInner, ReadyKey);

/// Removes one parked caller outside the driver borrow, then prunes its entry.
///
/// A future dropped while the driver is borrowed, as the completion pass does,
/// cannot take the cell again; the caller queues the removal for the next drain
/// outside that borrow instead of leaking a fake wake. The removal and the
/// prune share one borrow, so a caller leaving a terminal entry never strands
/// it between two borrows.
pub(crate) fn release_parked(
  driver: &Rc<RefCell<DriverInner>>,
  key: ReadyKey,
  token: u64,
  entry_of: WakerEntryOf,
  prune: PruneEntry,
) {
  if let Ok(mut inner) = driver.try_borrow_mut() {
    remove_parked(&mut inner, entry_of, prune, key, token);
    return;
  }
  // Dropping a handle during thread teardown may find the TLS slot already
  // destroyed, so the removal is discarded instead of panicking.
  let _ = PARKED_WAKER_DROP_LI
    .try_with(|queue| queue.push(Rc::clone(driver), (entry_of, prune, key, token)));
}

/// Removes one parked caller and prunes the entry it left.
#[inline]
fn remove_parked(
  inner: &mut DriverInner,
  entry_of: WakerEntryOf,
  prune: PruneEntry,
  key: ReadyKey,
  token: u64,
) {
  if let Some(entry) = entry_of(inner, key) {
    entry.remove(token);
  }
  prune(inner, key);
}

/// One queued removal: how to reach the waker list, how to prune the entry,
/// the entry key and the caller token.
type ParkedDrop = (WakerEntryOf, PruneEntry, ReadyKey, u64);

thread_local! {
  /// Parked waiters whose removal landed while the driver was borrowed.
  ///
  /// A future dropped inside the completion pass cannot take the driver cell
  /// again, so its waiter token waits here and leaves the entry on the next
  /// drain outside that borrow instead of leaking as a fake wake.
  static PARKED_WAKER_DROP_LI: DeferQueue<Rc<RefCell<DriverInner>>, ParkedDrop> =
    const { DeferQueue::new() };
}

/// Removes every queued waiter whose driver is no longer borrowed.
///
/// The owner calls this after it drops its driver borrow, so a future dropped
/// inside the completion pass still leaves its entry before the next turn
/// sleeps on a stale waker.
pub(crate) fn drain_parked_waker_li() {
  if !matches!(
    PARKED_WAKER_DROP_LI.try_with(DeferQueue::is_empty),
    Ok(false)
  ) {
    return;
  }
  let _ = PARKED_WAKER_DROP_LI.try_with(|queue| {
    queue.drain_with(|driver, item @ (entry_of, prune, key, token)| {
      let Ok(mut inner) = driver.try_borrow_mut() else {
        queue.push(Rc::clone(driver), item);
        return;
      };
      remove_parked(&mut inner, entry_of, prune, key, token);
    });
  });
}

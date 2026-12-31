//! Shared per-driver signal watch slot table and per-kind arm refcounts.
//!
//! Backends (`hio_mac`, `hio_mock`, and future drivers) share this table so
//! generation guarding, local arm counting, pending signal latching, error
//! prioritization and waker replacement live in one tested place.

use alloc::vec::Vec;
use core::task::Waker;

use hio_trait::{SignalKind, SignalSet};

use crate::{GenSlab, ReadyKey};

/// Outcome reported by [`SignalTable::poll_next`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SignalPoll<E> {
  /// One latched signal kind was popped for the polling watch.
  Ready(SignalKind),
  /// A latched backend fault was popped after pending kinds drained.
  Err(E),
  /// Neither signal nor fault is ready yet; the caller waker was registered.
  Pending,
  /// The slot has already been released or recycled under a newer generation.
  Closed,
}

/// Bookkeeping for one registered signal watch handle.
struct SignalSlot<E> {
  /// Signal kinds subscribed when this handle was opened.
  set: SignalSet,
  /// Delivered kinds latched until awaited.
  pending: SignalSet,
  /// Optional backend error delivered after latched signals drain.
  err: Option<E>,
  /// Waker installed by the most recent pending poll.
  waker: Option<Waker>,
}

/// Per-driver signal slot slab and per-kind local arm reference counts.
pub struct SignalTable<E> {
  /// Local watch counts per [`SignalKind::index`].
  armed_cnt_li: [usize; SignalKind::COUNT],
  /// Live handles indexed by the slot handle returned from [`Self::open`].
  slot_tbl: GenSlab<SignalSlot<E>>,
}

impl<E> SignalTable<E> {
  /// Creates an empty signal watch table.
  pub const fn new() -> Self {
    Self {
      armed_cnt_li: [0; SignalKind::COUNT],
      slot_tbl: GenSlab::new(),
    }
  }

  /// Union of all signal kinds currently watched by at least one live handle.
  pub fn armed_set(&self) -> SignalSet {
    let raw = self
      .armed_cnt_li
      .iter()
      .enumerate()
      .fold(
        0u16,
        |acc, (idx, &cnt)| {
          if cnt == 0 { acc } else { acc | (1u16 << idx) }
        },
      );
    SignalSet::from_raw(raw)
  }

  /// Subset of `set` whose local arm count on this table is currently zero.
  pub fn unarmed_subset(&self, set: SignalSet) -> SignalSet {
    set
      .iter()
      .filter(|kind| self.armed_cnt_li[kind.index()] == 0)
      .fold(SignalSet::EMPTY, |acc, kind| acc.with(kind))
  }

  /// Allocates a slot for `set` and increments local arm counts.
  pub fn open(&mut self, set: SignalSet) -> ReadyKey {
    let slot = SignalSlot {
      set,
      pending: SignalSet::EMPTY,
      err: None,
      waker: None,
    };
    let key = self.slot_tbl.insert(slot);
    for kind in set {
      self.armed_cnt_li[kind.index()] += 1;
    }
    key
  }

  /// Borrows the live slot named by `key`.
  #[inline]
  fn slot_mut(&mut self, key: ReadyKey) -> Option<&mut SignalSlot<E>> {
    self.slot_tbl.get_mut(key)
  }

  /// Releases `key` and returns `(zero_ref_kinds, stale_waker)`.
  ///
  /// Returning `stale_waker` lets callers drop it outside driver borrows so
  /// user destructors may safely re-enter the driver.
  pub fn release(&mut self, key: ReadyKey) -> (SignalSet, Option<Waker>) {
    // The generation filter inside `remove` proves the slot still belongs to
    // this handle, so one lookup both validates and releases it.
    let Some(slot) = self.slot_tbl.remove(key) else {
      return (SignalSet::EMPTY, None);
    };
    let mut zero_li = SignalSet::EMPTY;
    for kind in slot.set {
      let cnt = &mut self.armed_cnt_li[kind.index()];
      // A release only reaches a live slot whose own `set` bumped each kind
      // once, so the count is always at least one here.
      *cnt -= 1;
      if *cnt == 0 {
        zero_li |= kind.as_set();
      }
    }
    (zero_li, slot.waker)
  }

  /// Releases every live handle, pushes their wakers to `out_waker_li` and returns all armed kinds.
  pub fn close_all(&mut self, out_waker_li: &mut Vec<Waker>) -> SignalSet {
    let mut armed = SignalSet::EMPTY;
    for (_, slot) in self.slot_tbl.drain() {
      armed |= slot.set;
      out_waker_li.extend(slot.waker);
    }
    self.armed_cnt_li = [0; SignalKind::COUNT];
    armed
  }

  /// Live watch count.
  #[inline]
  pub fn slot_cnt(&self) -> usize {
    self.slot_tbl.len()
  }

  /// Latches `kind` on every live watch covering it and appends their wakers to `out_waker_li`.
  ///
  /// Returns the number of watches that latched the kind, so a caller can treat
  /// the delivery as progress.
  pub fn deliver_signal(&mut self, kind: SignalKind, out_waker_li: &mut Vec<Waker>) -> usize {
    self.deliver_with(kind, out_waker_li, |slot| {
      slot.pending = slot.pending.with(kind);
    })
  }

  /// Latches backend error `err` on the live watches covering `kind`.
  ///
  /// When `overwrite` is `false`, an earlier unconsumed fault is kept intact.
  /// Every accepting watch receives its own clone of the fault, so one watch
  /// consuming its copy never hides the fault from a peer watch of the same
  /// kind.
  pub fn deliver_err(
    &mut self,
    kind: SignalKind,
    err: E,
    overwrite: bool,
    out_waker_li: &mut Vec<Waker>,
  ) where
    E: Clone,
  {
    // The accepting count is irrelevant to a fault, so only the latch matters.
    self.deliver_with(kind, out_waker_li, |slot| {
      // Every accepting slot gets the fault, so one watch consuming its copy
      // never hides the fault from a peer watch of the same kind.
      if overwrite || slot.err.is_none() {
        slot.err = Some(err.clone());
      }
    });
  }

  /// Visits every live slot subscribed to `kind`, applies `arm`, and collects displaced wakers.
  ///
  /// Returns the number of subscribed slots visited.
  fn deliver_with(
    &mut self,
    kind: SignalKind,
    out_waker_li: &mut Vec<Waker>,
    mut arm: impl FnMut(&mut SignalSlot<E>),
  ) -> usize {
    let mut cnt = 0;
    for (_, slot) in self.slot_tbl.iter_mut() {
      if !slot.set.contains(kind) {
        continue;
      }
      arm(slot);
      cnt += 1;
      if let Some(waker) = slot.waker.take() {
        out_waker_li.push(waker);
      }
    }
    cnt
  }

  /// Polls `key`, registering `waker` when neither signal nor error is queued.
  ///
  /// Returns `(outcome, stale_waker)` so the caller drops any stale waker after
  /// releasing its driver borrow.
  pub fn poll_next(&mut self, key: ReadyKey, waker: &Waker) -> (SignalPoll<E>, Option<Waker>) {
    let Some(slot) = self.slot_mut(key) else {
      return (SignalPoll::Closed, None);
    };
    if let Some(kind) = slot.pending.pop_first() {
      return (SignalPoll::Ready(kind), slot.waker.take());
    }
    if let Some(err) = slot.err.take() {
      return (SignalPoll::Err(err), slot.waker.take());
    }
    if slot.waker.as_ref().is_some_and(|own| own.will_wake(waker)) {
      return (SignalPoll::Pending, None);
    }
    (SignalPoll::Pending, slot.waker.replace(waker.clone()))
  }

  /// Clears a cancelled waiter's waker iff it still matches `own`.
  pub fn clear_waker(&mut self, key: ReadyKey, own: &Waker) -> Option<Waker> {
    let slot = self.slot_mut(key)?;
    if slot
      .waker
      .as_ref()
      .is_some_and(|existing| existing.will_wake(own))
    {
      slot.waker.take()
    } else {
      None
    }
  }
}

impl<E> Default for SignalTable<E> {
  fn default() -> Self {
    Self::new()
  }
}

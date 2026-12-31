//! Shared bounded-ring core whose tickets skip unused tail positions.
//!
//! Both bounded ring flavors own the same power-of-two slot array, ticket
//! arithmetic and producer path; only the consumer claim differs (a `head` CAS
//! for MPMC, a single consumer cursor for MPSC). The shared half lives here so
//! the hot publish path, the turn stamps and the drain-on-drop walk exist once.

use alloc::{boxed::Box, vec::Vec};
use core::{
  cell::UnsafeCell,
  hint::spin_loop,
  mem::MaybeUninit,
  ptr,
  sync::atomic::{AtomicU32, AtomicU64, Ordering},
};

use crate::{backoff::Backoff, lap::LapSkip, pad::CachePad};

/// Grace pauses while waiting for a racing peer to finish an in-flight publish
/// or slot release during post-park or full-ring slow probes.
pub(crate) const INFLIGHT_SPIN_BUDGET: u32 = 8;

/// Full-ring grace budget for same-thread channels: one probe re-check, since
/// the peer only progresses while this task yields.
pub(crate) const SAME_CORE_FULL_SPIN: u32 = 1;

/// One slot carrying its own monotonic turn stamp and the payload storage.
pub(crate) struct TurnSlot<T> {
  /// Ticket turn stamp: `ticket` when free to write, `ticket + 1` when
  /// committed to read, and `ticket + lap_span` once released back to producers.
  pub(crate) turn: AtomicU64,
  pub(crate) val: UnsafeCell<MaybeUninit<T>>,
}

/// Slot array, ticket arithmetic and producer half shared by the bounded rings.
///
/// The two cursor counters keep their own [`CachePad`] lines so a producer and a
/// consumer never invalidate each other's line; the slot array is a separate
/// heap allocation reached only during a transfer.
pub(crate) struct TurnRing<T> {
  pub(crate) slot_li: Box<[TurnSlot<T>]>,
  /// Exact capacity and the ticket arithmetic of the slot array.
  pub(crate) lap: LapSkip,
  pub(crate) tail: CachePad<AtomicU64>,
  pub(crate) head: CachePad<AtomicU64>,
  /// Grace spin budget, collapsed when wakes stay on one thread.
  pub(crate) full_spin: AtomicU32,
}

impl<T> TurnRing<T> {
  /// Creates a slot array of `cap.max(1)` logical capacity.
  pub(crate) fn new(cap: usize) -> Self {
    let lap = LapSkip::new(cap);
    let span = lap.lap_span();
    // The free-slot stamp of a ticket is that ticket, and ticket `i` maps onto
    // slot `i`, so the array is seeded in the same pass.
    let slot_li = (0..span)
      .map(|ticket| TurnSlot {
        turn: AtomicU64::new(ticket),
        val: UnsafeCell::new(MaybeUninit::uninit()),
      })
      .collect::<Vec<_>>()
      .into_boxed_slice();
    Self {
      slot_li,
      lap,
      tail: CachePad::new(AtomicU64::new(0)),
      head: CachePad::new(AtomicU64::new(0)),
      full_spin: AtomicU32::new(INFLIGHT_SPIN_BUDGET),
    }
  }

  /// Physical slot index of `ticket`.
  #[inline]
  pub(crate) fn slot_pos(&self, ticket: u64) -> usize {
    self.lap.idx(ticket)
  }

  #[inline]
  pub(crate) fn slot(&self, ticket: u64) -> &TurnSlot<T> {
    // SAFETY: `lap.idx` stays inside the power-of-two slot array.
    unsafe { self.slot_li.get_unchecked(self.slot_pos(ticket)) }
  }

  /// Copies `*src` into claimed ticket `pos` and publishes it by advancing the stamp.
  ///
  /// The stamp store is `Release`: it orders the payload before the stamp. The
  /// producer's following `light_barrier()` plus the waiter's `heavy_barrier()`
  /// close the wake edge, so the hot store needs no locked `SeqCst` store.
  ///
  /// # Safety
  ///
  /// `pos` was just claimed through its counter CAS, granting exclusive stamp ownership.
  #[inline]
  pub(crate) unsafe fn commit(&self, pos: u64, src: *const T) {
    let slot = self.slot(pos);
    // SAFETY: exclusive turn ownership of `slot` until storing `pos + 1`.
    unsafe { ptr::copy_nonoverlapping(src, (*slot.val.get()).as_mut_ptr(), 1) };
    slot.turn.store(pos.wrapping_add(1), Ordering::Release);
  }

  /// Contention path of [`Self::push`], entered once the first probe missed.
  ///
  /// # Safety
  ///
  /// Same contract as [`Self::push`].
  #[cold]
  #[inline(never)]
  pub(crate) unsafe fn push_slow(
    &self,
    mut tail: u64,
    src: *const T,
    inflight_budget: u32,
    after_cas_miss: bool,
  ) -> bool {
    let mut inflight_spin = 0u32;
    let same_core = self.full_spin.load(Ordering::Relaxed) <= SAME_CORE_FULL_SPIN;
    let mut backoff = Backoff::ring_spin(same_core);
    if after_cas_miss {
      backoff.spin();
    }
    loop {
      // `Acquire`: pairs with a consumer's `Release` free-space stamp store.
      let turn = self.slot(tail).turn.load(Ordering::Acquire);
      let diff = (turn as i64).wrapping_sub(tail as i64);
      if diff == 0 {
        // `AcqRel`: the ticket claim publishes the slot for a selector's probe.
        match self.tail.compare_exchange_weak(
          tail,
          self.lap.next(tail),
          Ordering::AcqRel,
          Ordering::Relaxed,
        ) {
          Ok(_) => {
            // SAFETY: `tail` was just claimed through the ticket CAS.
            unsafe { self.commit(tail, src) };
            return true;
          }
          Err(cur) => {
            // A fresh claim target retires the previous ticket's grace period.
            inflight_spin = 0;
            tail = cur;
            backoff.spin();
          }
        }
      } else if diff < 0 {
        // Short-circuit before loading `head` so non-blocking or exhausted
        // callers avoid reading the consumer cache line on a full ring.
        if inflight_budget == 0 || inflight_spin >= inflight_budget {
          return false;
        }
        // The stamp lags `tail` while the consumer of the previous lap still
        // owns the slot. If that consumer already claimed its head ticket it is
        // mid-release: pause for it instead of reporting a full ring, bounded so
        // a genuinely full ring still refuses. Because `turn < tail`, `head`
        // cannot have passed `tail` (`head <= tail <= head + lap_span`), so an
        // exact lap span between `head` and `tail` means genuinely full.
        let head = self.head.load(Ordering::Acquire);
        if head.wrapping_add(self.lap.lap_span()) == tail {
          return false;
        }
        inflight_spin += 1;
        spin_loop();
      } else {
        inflight_spin = 0;
        tail = self.tail.load(Ordering::Relaxed);
        backoff.spin();
      }
    }
  }

  /// Enqueues `*src`, retrying CAS contention and stale `tail` snapshots.
  ///
  /// When `diff < 0` (the previous lap's consumer still owns the slot),
  /// `inflight_budget` bounds how many grace spins are spent waiting for an
  /// in-flight release; `0` returns `false` immediately without reading `head`.
  ///
  /// # Safety
  ///
  /// `src` must point to an initialized `T` that moves into the ring on `true`.
  #[inline]
  pub(crate) unsafe fn push(&self, src: *const T, inflight_budget: u32) -> bool {
    let tail = self.tail.load(Ordering::Relaxed);
    let turn = self.slot(tail).turn.load(Ordering::Acquire);
    if turn == tail {
      match self.tail.compare_exchange(
        tail,
        self.lap.next(tail),
        Ordering::AcqRel,
        Ordering::Relaxed,
      ) {
        Ok(_) => {
          // SAFETY: `tail` was just claimed through the ticket CAS.
          unsafe { self.commit(tail, src) };
          return true;
        }
        Err(cur) => {
          // CAS contention is never reported as full; retry against `cur`.
          // SAFETY: same contract; the caller owns a readable, initialized `*src`.
          return unsafe { self.push_slow(cur, src, inflight_budget, true) };
        }
      }
    }
    let diff = (turn as i64).wrapping_sub(tail as i64);
    if diff < 0 {
      // Short-circuit `inflight_budget == 0` before reading the consumer's `head`
      // cache line so a non-blocking full probe stays local.
      if inflight_budget == 0
        || self
          .head
          .load(Ordering::Acquire)
          .wrapping_add(self.lap.lap_span())
          == tail
      {
        return false;
      }
      // SAFETY: same contract; the caller owns a readable, initialized `*src`.
      return unsafe { self.push_slow(tail, src, inflight_budget, false) };
    }
    // `diff > 0`: stale `tail`; reload before entering contention path so the
    // first slow probe does not re-read the superseded ticket.
    let fresh_tail = self.tail.load(Ordering::Relaxed);
    // SAFETY: same contract; the caller owns a readable, initialized `*src`.
    unsafe { self.push_slow(fresh_tail, src, inflight_budget, false) }
  }

  /// Reads the initialized item of claimed ticket `pos`, leaving its stamp untouched.
  ///
  /// # Safety
  ///
  /// The caller won exclusive read ownership of `pos`, and the slot is committed.
  #[inline]
  pub(crate) unsafe fn take(&self, pos: u64) -> T {
    let slot = self.slot(pos);
    // SAFETY: exclusive reader ownership of `slot` after winning the claim.
    unsafe { (*slot.val.get()).assume_init_read() }
  }

  /// Publishes claimed ticket `pos` back to the producers of the next lap.
  #[inline]
  pub(crate) fn release_pos(&self, pos: u64) {
    // `Release`: publishes the read before the consumer's wake probe; the
    // producer-side `light_barrier` closes the Dekker edge.
    self
      .slot(pos)
      .turn
      .store(pos.wrapping_add(self.lap.lap_span()), Ordering::Release);
  }

  /// Reads claimed ticket `pos` and publishes its slot as free.
  ///
  /// # Safety
  ///
  /// The caller won exclusive read ownership of `pos`, and the slot is committed.
  #[inline]
  pub(crate) unsafe fn read_pos(&self, pos: u64) -> T {
    // SAFETY: `pos` is exclusively read by the caller and committed.
    let val = unsafe { self.take(pos) };
    self.release_pos(pos);
    val
  }

  /// Consumes ticket `pos` for the single consumer: reads it, advances `head`,
  /// then publishes the free slot.
  ///
  /// `head` moves before the free turn is exposed so `tail` never overtakes
  /// `head + lap_span`, keeping `len() <= cap()` and avoiding false full-ring
  /// grace spins in [`Self::push_slow`].
  ///
  /// # Safety
  ///
  /// The caller is the sole consumer and observed the committed turn of `pos`.
  #[inline]
  pub(crate) unsafe fn consume_pos(&self, pos: u64) -> T {
    // SAFETY: the caller is the sole consumer and observed the committed turn.
    let val = unsafe { self.take(pos) };
    self.head.store(self.lap.next(pos), Ordering::Release);
    self.release_pos(pos);
    val
  }

  #[inline]
  pub(crate) fn set_same_core(&self, same: bool) {
    self.full_spin.store(
      if same {
        SAME_CORE_FULL_SPIN
      } else {
        INFLIGHT_SPIN_BUDGET
      },
      Ordering::Relaxed,
    );
  }

  /// Items queued between the two cursors.
  #[inline]
  pub(crate) fn len(&self) -> usize {
    // `Acquire`: a selector's post-park emptiness fallback reads these counters
    // after `heavy_barrier`, pairing with both `AcqRel` ticket claims.
    let head = self.head.load(Ordering::Acquire);
    let tail = self.tail.load(Ordering::Acquire);
    self.lap.len(head, tail)
  }

  #[inline]
  pub(crate) fn cap(&self) -> usize {
    self.lap.cap() as usize
  }

  /// Cold emptiness probe a parked consumer runs after registering and
  /// `heavy_barrier`; the `Acquire` loads then observe any racing claim.
  #[inline]
  pub(crate) fn is_empty(&self) -> bool {
    self.head.load(Ordering::Acquire) == self.tail.load(Ordering::Acquire)
  }

  /// Cold fullness probe a parked producer runs after registering and
  /// `heavy_barrier`; the `Acquire` loads then observe any racing release.
  #[inline]
  pub(crate) fn is_full(&self) -> bool {
    self.len() >= self.cap()
  }
}

impl<T> Drop for TurnRing<T> {
  fn drop(&mut self) {
    let tail = *self.tail.get_mut();
    let mut ticket = *self.head.get_mut();
    while ticket != tail {
      // SAFETY: `lap.idx` keeps `ticket`'s slot inside the array.
      let slot = unsafe { self.slot_li.get_unchecked_mut(self.slot_pos(ticket)) };
      if *slot.turn.get_mut() == ticket.wrapping_add(1) {
        // SAFETY: exclusive `&mut self` drop of unconsumed committed items.
        unsafe { (*slot.val.get_mut()).assume_init_drop() };
      }
      ticket = self.lap.next(ticket);
    }
  }
}

//! Compact bounded MPMC ring whose tickets skip unused tail positions.

use core::{mem::ManuallyDrop, sync::atomic::Ordering};

use crate::{
  backoff::Backoff,
  raw::{MultiConsumer, MultiProducer, RawQueue, RawSelectQueue},
  turn_ring::{SAME_CORE_FULL_SPIN, TurnRing},
};

/// Bounded lock-free MPMC ring in index order with exact capacity.
///
/// Tickets skip the unused tail of the slot array (`LapSkip`), so a producer's
/// fast path never reads the consumer's counter; only the full-ring slow path
/// refreshes it. Consecutive tickets map to adjacent slots, so a group of small
/// slots shares one cache line. Producers and consumers of neighboring tickets
/// then contend on that line, but each transfer carries several tickets instead
/// of one: the fan-out channel scenes measured faster with this layout, while the
/// single-thread round trip stayed unchanged.
pub struct MpmcRing<T> {
  ring: TurnRing<T>,
}

// SAFETY: synchronized via per-slot turn stamps; `T: Send` transfers safely.
unsafe impl<T: Send> Send for MpmcRing<T> {}
// SAFETY: multiple producers and multiple consumers synchronize atomically on `head`, `tail`, and `slot.turn`.
unsafe impl<T: Send> Sync for MpmcRing<T> {}

impl<T> MpmcRing<T> {
  /// Creates a bounded MPMC ring with exact logical capacity `cap.max(1)`.
  pub fn new(cap: usize) -> Self {
    Self {
      ring: TurnRing::new(cap),
    }
  }

  /// Contention path of [`Self::try_claim_head`], entered once the first probe missed.
  #[cold]
  #[inline(never)]
  fn claim_slow(&self, mut head: u64, inflight_budget: u32, after_cas_miss: bool) -> Option<u64> {
    let same_core = self.ring.full_spin.load(Ordering::Relaxed) <= SAME_CORE_FULL_SPIN;
    let mut backoff = Backoff::ring_spin(same_core);
    if after_cas_miss {
      backoff.spin();
    }
    let mut inflight_spin = 0u32;
    loop {
      // `Acquire`: pairs with a producer's `Release` item stamp store.
      let turn = self.ring.slot(head).turn.load(Ordering::Acquire);
      let expected = head.wrapping_add(1);
      let diff = (turn as i64).wrapping_sub(expected as i64);
      if diff == 0 {
        // `AcqRel`: the ticket claim is the item-visibility observable of a selector.
        match self.ring.head.compare_exchange_weak(
          head,
          self.ring.lap.next(head),
          Ordering::AcqRel,
          Ordering::Relaxed,
        ) {
          Ok(_) => return Some(head),
          Err(cur) => {
            // A fresh claim target retires the previous ticket's grace period.
            inflight_spin = 0;
            head = cur;
            backoff.spin();
          }
        }
      } else if diff < 0 {
        // The slot is not published yet: stop immediately for non-blocking or
        // exhausted callers before reading the producer's `tail` cache line.
        if inflight_budget == 0 || inflight_spin >= inflight_budget {
          return None;
        }
        // Empty when the producer cursor has not passed this ticket, otherwise
        // a producer holds the claimed ticket and is mid-publish. Wait for it
        // briefly; a preempted producer is still covered by its `Release` item
        // stamp and the caller's wake edge.
        let tail = self.ring.tail.load(Ordering::Acquire);
        if tail == head {
          return None;
        }
        inflight_spin += 1;
        backoff.spin();
      } else {
        inflight_spin = 0;
        head = self.ring.head.load(Ordering::Relaxed);
        backoff.spin();
      }
    }
  }

  /// Claims the next published ticket for the calling consumer, `None` while the ring is empty.
  #[inline]
  fn try_claim_head(&self, spin_budget: u32) -> Option<u64> {
    let head = self.ring.head.load(Ordering::Relaxed);
    let expected = head.wrapping_add(1);
    let turn = self.ring.slot(head).turn.load(Ordering::Acquire);
    if turn == expected {
      match self.ring.head.compare_exchange(
        head,
        self.ring.lap.next(head),
        Ordering::AcqRel,
        Ordering::Relaxed,
      ) {
        Ok(_) => return Some(head),
        Err(cur) => return self.claim_slow(cur, spin_budget, true),
      }
    }
    let diff = (turn as i64).wrapping_sub(expected as i64);
    if diff < 0 && (spin_budget == 0 || self.ring.tail.load(Ordering::Acquire) == head) {
      // Empty ring: the producer cursor has not passed this ticket, or the
      // non-blocking caller never waits for a mid-publish producer.
      return None;
    }
    self.claim_slow(head, spin_budget, false)
  }

  /// Reads claimed ticket `pos` and publishes its slot as free.
  ///
  /// # Safety
  ///
  /// `pos` was won through [`Self::try_claim_head`] or [`RawSelectQueue::try_select`].
  #[inline]
  unsafe fn read_pos(&self, pos: u64) -> T {
    // SAFETY: the caller owns the single read of the claimed ticket.
    unsafe { self.ring.read_pos(pos) }
  }
}

impl<T> RawQueue for MpmcRing<T> {
  type Item = T;
  const IS_BOUNDED: bool = true;

  #[inline]
  fn set_same_core(&self, same: bool) {
    self.ring.set_same_core(same);
  }

  #[inline]
  unsafe fn try_push_ptr(&self, src: *const T) -> bool {
    // SAFETY: caller guarantees initialized readable `*src`.
    unsafe {
      self
        .ring
        .push(src, self.ring.full_spin.load(Ordering::Relaxed))
    }
  }

  #[inline]
  unsafe fn try_push_one(&self, item: T) -> Result<(), T> {
    let slot = ManuallyDrop::new(item);
    // SAFETY: `*slot` transfers only on `true`.
    if unsafe { self.ring.push(&raw const *slot, 0) } {
      Ok(())
    } else {
      Err(ManuallyDrop::into_inner(slot))
    }
  }

  #[inline]
  unsafe fn try_pop(&self) -> Option<T> {
    // Empty-handed callers retry on their own, so a non-blocking pop never waits
    // for a producer that is mid-publish; the post-park probe below keeps that
    // grace window because it runs only once after a park.
    self.try_claim_head(0).map(|pos| {
      // SAFETY: `try_claim_head` just won `pos` for this consumer.
      unsafe { self.read_pos(pos) }
    })
  }

  /// Cold post-park probe: reloads the producer cursor with `Acquire` before
  /// the claim, so a ticket published while this consumer armed is seen after
  /// the caller's `heavy_barrier` even when the cached slot stamp still lags.
  #[inline]
  unsafe fn try_pop_final(&self) -> Option<T> {
    let head = self.ring.head.load(Ordering::Relaxed);
    let tail = self.ring.tail.load(Ordering::Acquire);
    if tail == head {
      return None;
    }
    self
      .try_claim_head(self.ring.full_spin.load(Ordering::Relaxed))
      .map(|pos| {
        // SAFETY: the claim just won `pos` for this consumer.
        unsafe { self.read_pos(pos) }
      })
  }

  #[inline]
  fn len(&self) -> usize {
    self.ring.len()
  }

  #[inline]
  fn cap(&self) -> Option<usize> {
    Some(self.ring.cap())
  }

  #[inline]
  fn is_empty(&self) -> bool {
    self.ring.is_empty()
  }

  #[inline]
  fn is_full(&self) -> bool {
    self.ring.is_full()
  }
}

impl<T> RawSelectQueue for MpmcRing<T> {
  type Token = u64;
  const CLAIM_ON_SELECT: bool = true;

  #[inline]
  unsafe fn try_select(&self) -> Option<Self::Token> {
    self.try_claim_head(self.ring.full_spin.load(Ordering::Relaxed))
  }

  #[inline]
  unsafe fn read_token(&self, token: Self::Token) -> T {
    // SAFETY: caller guarantees `token` was won via `try_select` and consumed once.
    unsafe { self.read_pos(token) }
  }
}

impl<T> MultiProducer for MpmcRing<T> {}
impl<T> MultiConsumer for MpmcRing<T> {}

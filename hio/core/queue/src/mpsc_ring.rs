//! Bounded MPSC ring whose tickets skip unused tail positions inside a power-of-two lap.
//!
//! Each slot carries its own monotonic `turn` stamp (`LapSkip`), matching the
//! MPMC ring's ticket protocol while keeping the consumer half lock-free: only
//! one consumer reads `head` and pops contiguous committed slots without a CAS,
//! and fast-path `try_pop` never reads the producer-owned `tail` line.
//!
//! Hot stamps and cursors use `Release`/`Acquire`; the wake Dekker edge is closed
//! asymmetrically by the caller: a producer runs `light_barrier()` before it
//! probes the wait state, and a waiter publishes its registration, runs
//! `heavy_barrier()` and only then rechecks the ring.

use alloc::vec::Vec;
use core::{hint::spin_loop, mem::ManuallyDrop, sync::atomic::Ordering};

#[cfg(feature = "spin-stats")]
use crate::spin_stat::{record_read_final_probe, record_read_inflight};
use crate::{
  raw::{MultiProducer, RawQueue, RawSelectQueue},
  turn_ring::TurnRing,
};

/// Bounded lock-free MPSC ring with exact capacity and cache-line-isolated ends.
///
/// Multiple producers coordinate on `tail` via `LapSkip` tickets, while the
/// single consumer advances `head` and slot turns without a consumer-side CAS.
pub struct MpscRing<T> {
  ring: TurnRing<T>,
}

// SAFETY: disjoint slots and the acquire/release stamp handoff move `T: Send` cleanly.
unsafe impl<T: Send> Send for MpscRing<T> {}
// SAFETY: producers coordinate via `tail` CAS and slot turns; single consumer owns `head`.
unsafe impl<T: Send> Sync for MpscRing<T> {}

impl<T> MpscRing<T> {
  /// Creates a bounded MPSC ring with exact logical capacity `cap.max(1)`.
  pub fn new(cap: usize) -> Self {
    Self {
      ring: TurnRing::new(cap),
    }
  }

  /// Reads initialized ticket `head` and advances `head` before recycling its slot turn.
  ///
  /// # Safety
  ///
  /// The caller must be the sole consumer and must have observed `slot(head).turn == head + 1`.
  #[inline]
  unsafe fn consume_slot(&self, head: u64) -> T {
    // SAFETY: the committed turn was observed and this is the sole consumer.
    unsafe { self.ring.consume_pos(head) }
  }

  /// Cold post-park wait for a producer that already claimed `head` but has not
  /// yet published its slot stamp.
  #[cold]
  #[inline(never)]
  fn pop_final_slow(&self, head: u64) -> Option<T> {
    let tail = self.ring.tail.load(Ordering::Acquire);
    if tail == head {
      return None;
    }
    let slot = self.ring.slot(head);
    let expected = head.wrapping_add(1);
    let spin_budget = self.ring.full_spin.load(Ordering::Relaxed);
    for _pause in 1..=spin_budget {
      spin_loop();
      if slot.turn.load(Ordering::Acquire) == expected {
        #[cfg(feature = "spin-stats")]
        record_read_inflight(_pause, false);
        // SAFETY: `turn == expected` with `Acquire` proved initialization.
        return Some(unsafe { self.consume_slot(head) });
      }
    }
    #[cfg(feature = "spin-stats")]
    record_read_inflight(spin_budget, true);
    None
  }

  /// Pops up to `max_cnt` contiguous ready elements with one consumer cursor store.
  ///
  /// # Safety
  ///
  /// The caller must be the sole consumer of this ring.
  pub unsafe fn pop_batch(&self, out_li: &mut Vec<T>, max_cnt: usize) -> usize {
    if max_cnt == 0 {
      return 0;
    }
    let head = self.ring.head.load(Ordering::Relaxed);
    let mut probe = head;
    let mut ready_cnt = 0usize;
    while ready_cnt < max_cnt {
      // `Acquire`: pairs with the producer's `Release` item stamp publish.
      if self.ring.slot(probe).turn.load(Ordering::Acquire) != probe.wrapping_add(1) {
        break;
      }
      probe = self.ring.lap.next(probe);
      ready_cnt += 1;
    }
    if ready_cnt == 0 {
      return 0;
    }
    out_li.reserve(ready_cnt);
    let mut ticket = head;
    for _ in 0..ready_cnt {
      // SAFETY: the stamp check above proved initialization, and only this
      // consumer drains committed slots.
      let val = unsafe { self.ring.take(ticket) };
      out_li.push(val);
      ticket = self.ring.lap.next(ticket);
    }
    // `Release`: advance `head` before exposing free turns so `tail` never
    // overtakes `head + lap_span` and `len()` stays bounded by `cap()`.
    self.ring.head.store(ticket, Ordering::Release);
    let mut release_ticket = head;
    for _ in 0..ready_cnt {
      self.ring.release_pos(release_ticket);
      release_ticket = self.ring.lap.next(release_ticket);
    }
    ready_cnt
  }
}

impl<T> RawQueue for MpscRing<T> {
  type Item = T;
  const IS_BOUNDED: bool = true;

  #[inline]
  fn set_same_core(&self, same: bool) {
    self.ring.set_same_core(same);
  }

  #[inline]
  unsafe fn try_push_ptr(&self, src: *const T) -> bool {
    // SAFETY: caller owns a readable `*src`.
    unsafe {
      self
        .ring
        .push(src, self.ring.full_spin.load(Ordering::Relaxed))
    }
  }

  #[inline]
  unsafe fn try_push_one(&self, item: T) -> Result<(), T> {
    let slot = ManuallyDrop::new(item);
    // SAFETY: `*slot` transfers only when `push` returns `true`.
    if unsafe { self.ring.push(&raw const *slot, 0) } {
      Ok(())
    } else {
      Err(ManuallyDrop::into_inner(slot))
    }
  }

  #[inline]
  unsafe fn try_pop(&self) -> Option<T> {
    let head = self.ring.head.load(Ordering::Relaxed);
    if self.ring.slot(head).turn.load(Ordering::Acquire) == head.wrapping_add(1) {
      // SAFETY: single consumer owns `head`, and `turn == head + 1` proved initialization.
      return Some(unsafe { self.consume_slot(head) });
    }
    None
  }

  #[inline]
  unsafe fn try_pop_final(&self) -> Option<T> {
    #[cfg(feature = "spin-stats")]
    record_read_final_probe();
    let head = self.ring.head.load(Ordering::Relaxed);
    if self.ring.slot(head).turn.load(Ordering::Acquire) == head.wrapping_add(1) {
      // SAFETY: single consumer owns `head`, and `turn == head + 1` proved initialization.
      return Some(unsafe { self.consume_slot(head) });
    }
    self.pop_final_slow(head)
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

impl<T> RawSelectQueue for MpscRing<T> {
  type Token = u64;

  #[inline]
  unsafe fn try_select(&self) -> Option<Self::Token> {
    let head = self.ring.head.load(Ordering::Relaxed);
    if self.ring.slot(head).turn.load(Ordering::Acquire) == head.wrapping_add(1) {
      Some(head)
    } else {
      None
    }
  }

  #[inline]
  unsafe fn read_token(&self, token: Self::Token) -> T {
    // SAFETY: `try_select` validated `token == head` and single consumer reads once.
    unsafe { self.consume_slot(token) }
  }
}

impl<T> MultiProducer for MpscRing<T> {}

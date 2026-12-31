//! Compact bounded SPSC ring whose tickets skip unused tail positions, and a lazy-allocated variant.
//!
//! Each end keeps its shared atomic cursor (`tail` for producer, `head` for
//! consumer) and its local cursor + peer cache (`head_cached` / `tail_cached`)
//! on its own cache line.
//! A hot publish is a single `Release` store (the release edge for the payload
//! writes) and a hot probe is an `Acquire` load. The wake Dekker edge is closed
//! asymmetrically instead of per message: a producer runs `light_barrier()`
//! before it probes the wait state, while a waiter publishes its registration,
//! runs `heavy_barrier()` and only then rechecks this queue. On targets with a
//! free light half (membarrier, or ARMv8 RCsc ordering) a steady-state message
//! therefore carries no hardware StoreLoad fence; elsewhere `light_barrier`
//! degrades to `fence(SeqCst)` and the hot probe keeps that hardware fence.

use alloc::{boxed::Box, vec::Vec};
use core::{
  cell::UnsafeCell,
  mem::MaybeUninit,
  ptr::{self, NonNull},
  sync::atomic::{AtomicPtr, AtomicU32, Ordering},
};

use crate::{
  lap::LapSkip,
  pad::CachePad,
  raw::{RawQueue, RawSelectQueue},
};

struct SpscSlot<T> {
  val: UnsafeCell<MaybeUninit<T>>,
}

/// Thread-private cursor pair.
///
/// The producer tracks `own = tail` and `peer = head_cached`; the consumer tracks
/// `own = head` and `peer = tail_cached`. Only the owning side ever touches its
/// pair, so it gets a cache line of its own ([`SpscRing`] wraps it in
/// [`CachePad`]).
#[derive(Clone, Copy)]
struct LocalCursor {
  own: u32,
  peer: u32,
}

/// Publishes the consumer cursor of a mapped batch on scope exit, unwind included.
///
/// `ticket` advances right after each value leaves its slot, so a panicking
/// `map` leaves the guard publishing every already-consumed ticket.
struct PopCursorGuard<'a, T> {
  ring: &'a SpscRing<T>,
  ticket: u32,
  peer: u32,
}

impl<T> Drop for PopCursorGuard<'_, T> {
  #[inline]
  fn drop(&mut self) {
    // SAFETY: the single consumer owns `cons_local` for the guard's whole lifetime.
    unsafe {
      *self.ring.cons_local.get() = LocalCursor {
        own: self.ticket,
        peer: self.peer,
      };
    }
    // `Release`: publishes the consumed slots as free space to the producer.
    self.ring.cons_shared.store(self.ticket, Ordering::Release);
  }
}

/// Bounded wait-free SPSC ring in index order with exact capacity.
///
/// Slots hold no atomics at all: the producer owns `prod_local` (its private
/// `{ tail, head_cached }`) and publishes `prod_shared`, while the consumer owns
/// `cons_local` (its private `{ head, tail_cached }`) and publishes
/// `cons_shared`. Each of those four words sits on its own [`CachePad`] line:
/// Apple silicon shares one 128-byte line between two 64-byte-aligned words, and
/// the x86 spatial prefetcher pulls the sibling line of any line it touches, so
/// a published cursor next to a private one would otherwise invalidate the
/// owner's private line on every peer probe. Tickets skip the unused tail of the
/// slot array (`LapSkip`).
///
/// # Concurrency contract
///
/// Every mutating endpoint method is `unsafe`: at most one thread may run a
/// producer method and at most one thread may run a consumer method. The safe
/// methods only read published cursors, so sharing `&SpscRing` across threads
/// stays sound while the unsafe calls uphold the endpoint cardinality.
pub struct SpscRing<T> {
  slot_li: Box<[SpscSlot<T>]>,
  /// Exact capacity and the ticket arithmetic of the slot array.
  lap: LapSkip,
  /// Producer-private cursors, never read or written by the consumer.
  prod_local: CachePad<UnsafeCell<LocalCursor>>,
  /// Published producer tail, read by the consumer's probes.
  prod_shared: CachePad<AtomicU32>,
  /// Consumer-private cursors, never read or written by the producer.
  cons_local: CachePad<UnsafeCell<LocalCursor>>,
  /// Published consumer head, read by the producer's free-space probes.
  cons_shared: CachePad<AtomicU32>,
}

// SAFETY: only one producer touches `prod_local` / `prod_shared` and unconsumed
// slots while only one consumer touches `cons_local` / `cons_shared` and ready
// slots; `T: Send` transfers cleanly.
unsafe impl<T: Send> Send for SpscRing<T> {}
// SAFETY: the endpoint methods that touch producer/consumer state are `unsafe`
// and require the single-endpoint contract documented on the type; the safe
// methods only read atomic cursors, so `T: Send` transfers ownership cleanly.
unsafe impl<T: Send> Sync for SpscRing<T> {}

impl<T> SpscRing<T> {
  /// Allocates a bounded SPSC ring with exact logical capacity `cap.max(1)`.
  ///
  /// # Panics
  ///
  /// Panics if `cap >= 2^31`: cursors use wrapping 32-bit tickets, so a larger
  /// capacity cannot be addressed.
  pub fn new(cap: usize) -> Self {
    assert!(cap < (1 << 31), "capacity too large for u32 tickets");
    let lap = LapSkip::new(cap);
    let mut slot_li = Vec::with_capacity(lap.lap_span() as usize);
    for _ in 0..lap.lap_span() {
      slot_li.push(SpscSlot {
        val: UnsafeCell::new(MaybeUninit::uninit()),
      });
    }
    Self {
      slot_li: slot_li.into_boxed_slice(),
      lap,
      prod_local: CachePad::new(UnsafeCell::new(LocalCursor { own: 0, peer: 0 })),
      prod_shared: CachePad::new(AtomicU32::new(0)),
      cons_local: CachePad::new(UnsafeCell::new(LocalCursor { own: 0, peer: 0 })),
      cons_shared: CachePad::new(AtomicU32::new(0)),
    }
  }

  #[inline]
  fn slot(&self, ticket: u32) -> &SpscSlot<T> {
    // SAFETY: `LapSkip::idx` stays inside `slot_li.len()`.
    unsafe { self.slot_li.get_unchecked(self.lap.idx(ticket as u64)) }
  }

  /// The ticket following `ticket` in the low 32 bits.
  #[inline]
  fn next(&self, ticket: u32) -> u32 {
    self.lap.next(ticket as u64) as u32
  }

  /// Reads the item at `head`, advances the consumer cursor and publishes it.
  ///
  /// # Safety
  ///
  /// The caller is the single consumer and `head` holds a published, unread item.
  // Always flattened so `try_pop` and `try_pop_final` inline
  // the drain path identically instead of keeping a call boundary on some targets.
  #[inline(always)]
  unsafe fn consume_one(&self, head: u32, peer: u32) -> T {
    // SAFETY: the producer published this ticket before its cursor store, and
    // this single consumer reads it exactly once.
    let val = unsafe { (*self.slot(head).val.get()).assume_init_read() };
    let next = self.next(head);
    // SAFETY: single consumer owns `cons_local`.
    unsafe {
      *self.cons_local.get() = LocalCursor { own: next, peer };
    }
    // `Release`: publishes the read above as free space to the producer.
    self.cons_shared.store(next, Ordering::Release);
    val
  }

  /// Pushes as many items from `src_li` as free slots allow, publishing once.
  ///
  /// # Safety
  ///
  /// The caller must be the single producer of this ring.
  pub unsafe fn push_batch(&self, src_li: &mut Vec<T>) -> usize {
    let want = src_li.len();
    if want == 0 {
      return 0;
    }
    // SAFETY: SPSC contract gives the single producer exclusive access to `prod_local`.
    let cur = unsafe { *self.prod_local.get() };
    let tail = cur.own;
    let cap = self.lap.cap() as usize;
    // Only the consumer frees slots, so a free run counted here can only grow
    // before the writes below land; refresh the cached head only on a shortfall.
    let mut head = cur.peer;
    let mut free = cap - self.lap.len(u64::from(head), u64::from(tail));
    if free < want {
      // `Acquire`: pairs with the consumer's `Release` free-space publish.
      head = self.cons_shared.load(Ordering::Acquire);
      free = cap - self.lap.len(u64::from(head), u64::from(tail));
    }
    let to_push = free.min(want);
    if to_push == 0 {
      // SAFETY: single producer owns `prod_local`.
      unsafe { (*self.prod_local.get()).peer = head };
      return 0;
    }
    let mut ticket = tail;
    for item in src_li.drain(..to_push) {
      // SAFETY: the free-run check above reserved `ticket` for this single producer.
      unsafe { (*self.slot(ticket).val.get()).as_mut_ptr().write(item) };
      ticket = self.next(ticket);
    }
    // SAFETY: single producer owns `prod_local` (never held across `src_li.drain`).
    unsafe {
      *self.prod_local.get() = LocalCursor {
        own: ticket,
        peer: head,
      };
    }
    // `Release`: publishes both the payload writes and the new tail ticket; the
    // caller's `light_barrier` closes the wake edge before its wait-state probe.
    self.prod_shared.store(ticket, Ordering::Release);
    to_push
  }

  /// Pops up to `max_cnt` items into `out_li` with one head store.
  ///
  /// # Safety
  ///
  /// The caller must be the single consumer of this ring.
  #[inline]
  pub unsafe fn pop_batch(&self, out_li: &mut Vec<T>, max_cnt: usize) -> usize {
    // SAFETY: the caller upholds the single-consumer contract and `map` is
    // identity, so it cannot re-enter the ring.
    unsafe { self.pop_batch_mapped(out_li, max_cnt, |val| val) }
  }

  /// Pops up to `max_cnt` items into `out_li` with one head store, mapping each
  /// item inline as it leaves the ring.
  ///
  /// The consumer cursor advances as each value leaves its slot, so a panicking
  /// `map` still publishes every consumed ticket and never re-reads that slot.
  ///
  /// # Safety
  ///
  /// The caller must be the single consumer of this ring, and `map` must not
  /// call back into this ring: a re-entrant pop would observe the same slot
  /// before the outer call publishes its cursor.
  pub unsafe fn pop_batch_mapped<U>(
    &self,
    out_li: &mut Vec<U>,
    max_cnt: usize,
    mut map: impl FnMut(T) -> U,
  ) -> usize {
    if max_cnt == 0 {
      return 0;
    }
    // SAFETY: SPSC contract gives the single consumer exclusive access to `cons_local`.
    let cur = unsafe { *self.cons_local.get() };
    let head = cur.own;
    let mut tail_cached = cur.peer;
    if tail_cached == head {
      // The cached view says empty: refresh it once from the producer.
      let tail = self.prod_shared.load(Ordering::Acquire);
      if tail == head {
        return 0;
      }
      tail_cached = tail;
    }
    let avail = self.lap.len(u64::from(head), u64::from(tail_cached));
    let pop_cnt = avail.min(max_cnt);
    // Reserve every popped slot before the first payload leaves the ring: a
    // reallocation panic mid-batch would otherwise leave `head` stale and
    // double-drop the items already moved into `out_li`.
    out_li.reserve(pop_cnt);
    let mut cursor = PopCursorGuard {
      ring: self,
      ticket: head,
      peer: tail_cached,
    };
    for _ in 0..pop_cnt {
      // SAFETY: the producer published this ticket before its cursor store,
      // and this single consumer reads it exactly once.
      let val = unsafe { (*self.slot(cursor.ticket).val.get()).assume_init_read() };
      // Advance before `map` so an unwind still publishes this consumed slot.
      cursor.ticket = self.next(cursor.ticket);
      out_li.push(map(val));
    }
    pop_cnt
  }
}

impl<T> RawQueue for SpscRing<T> {
  type Item = T;
  const IS_BOUNDED: bool = true;

  #[inline]
  unsafe fn try_push_ptr(&self, src: *const T) -> bool {
    // SAFETY: SPSC contract gives the single producer exclusive access to `prod_local`.
    let cur = unsafe { *self.prod_local.get() };
    let tail = cur.own;
    let mut head = cur.peer;
    let span = self.lap.lap_span() as u32;
    if head.wrapping_add(span) == tail {
      // The cached head may trail the consumer: refresh it once before refusing.
      // `Acquire` pairs with the consumer's `Release` free-space publish; the
      // sender-side wake edge is closed by the caller's `light_barrier`.
      head = self.cons_shared.load(Ordering::Acquire);
      if head.wrapping_add(span) == tail {
        return false;
      }
    }
    // SAFETY: the capacity check above reserved `tail` for this single producer;
    // `src` is readable per caller contract.
    unsafe {
      ptr::copy_nonoverlapping(src, (*self.slot(tail).val.get()).as_mut_ptr(), 1);
    }
    let next = self.next(tail);
    // SAFETY: single producer owns `prod_local`.
    unsafe {
      *self.prod_local.get() = LocalCursor {
        own: next,
        peer: head,
      };
    }
    // `Release`: publishes the payload write above; the caller's
    // `light_barrier` closes the wake edge before its wait-state probe.
    self.prod_shared.store(next, Ordering::Release);
    true
  }

  #[inline]
  unsafe fn try_pop(&self) -> Option<T> {
    // SAFETY: SPSC contract gives the single consumer exclusive access to `cons_local`.
    let cur = unsafe { *self.cons_local.get() };
    let head = cur.own;
    let mut tail_cached = cur.peer;
    if tail_cached == head {
      // The cached view says empty: refresh it once from the producer.
      let tail = self.prod_shared.load(Ordering::Acquire);
      if tail == head {
        return None;
      }
      tail_cached = tail;
    }
    // SAFETY: the stamp/cached-tail check proved `head` readable, and this is
    // the only consumer.
    Some(unsafe { self.consume_one(head, tail_cached) })
  }

  /// Cold post-park probe: always reloads the producer word with `Acquire`.
  ///
  /// The caller has already published its registration and run
  /// `heavy_barrier()`, so a publish that raced the registration is visible.
  #[inline]
  unsafe fn try_pop_final(&self) -> Option<T> {
    // SAFETY: SPSC contract gives the single consumer exclusive access to `cons_local`.
    let head = unsafe { (*self.cons_local.get()).own };
    let tail = self.prod_shared.load(Ordering::Acquire);
    if tail == head {
      return None;
    }
    // SAFETY: the reloaded tail proved `head` readable and this is the only consumer.
    Some(unsafe { self.consume_one(head, tail) })
  }

  #[inline]
  fn len(&self) -> usize {
    let head = self.cons_shared.load(Ordering::Acquire);
    let tail = self.prod_shared.load(Ordering::Acquire);
    self.lap.len(u64::from(head), u64::from(tail))
  }

  #[inline]
  fn cap(&self) -> Option<usize> {
    Some(self.lap.cap() as usize)
  }

  /// Cold emptiness probe a parked receiver runs after its wait registration
  /// and `heavy_barrier`; the `Acquire` loads then observe any racing publish.
  #[inline]
  fn is_empty(&self) -> bool {
    self.cons_shared.load(Ordering::Acquire) == self.prod_shared.load(Ordering::Acquire)
  }

  /// Cold fullness probe a parked sender runs after its wait registration and
  /// `heavy_barrier`; the `Acquire` loads then observe any racing free-space
  /// publish.
  #[inline]
  fn is_full(&self) -> bool {
    let head = self.cons_shared.load(Ordering::Acquire);
    let tail = self.prod_shared.load(Ordering::Acquire);
    self.lap.len(u64::from(head), u64::from(tail)) >= self.lap.cap() as usize
  }
}

impl<T> RawSelectQueue for SpscRing<T> {
  /// Ready head ticket; the refreshed producer tail stays in `cons_local.peer`.
  type Token = u64;

  /// Claims the head without consuming it, which a selector confirms before reading.
  #[inline]
  unsafe fn try_select(&self) -> Option<Self::Token> {
    // SAFETY: SPSC contract gives the single consumer exclusive access to `cons_local`.
    let cur = unsafe { *self.cons_local.get() };
    let head = cur.own;
    if cur.peer == head {
      // The cached view says empty: refresh it once from the producer.
      let tail = self.prod_shared.load(Ordering::Acquire);
      if tail == head {
        return None;
      }
      // SAFETY: single consumer owns `cons_local`.
      unsafe { (*self.cons_local.get()).peer = tail };
    }
    Some(u64::from(head))
  }

  #[inline]
  unsafe fn read_token(&self, token: Self::Token) -> T {
    let head = token as u32;
    // SAFETY: `try_select` updated `cons_local.peer` and only this consumer owns it.
    let tail_cached = unsafe { (*self.cons_local.get()).peer };
    // SAFETY: caller guarantees `token` was won via `try_select` and consumed once.
    unsafe { self.consume_one(head, tail_cached) }
  }
}

impl<T> Drop for SpscRing<T> {
  fn drop(&mut self) {
    let tail = *self.prod_shared.get_mut();
    let mut ticket = *self.cons_shared.get_mut();
    // Every ticket in `[head, tail)` was published, so all of them hold live items.
    while ticket != tail {
      // SAFETY: `ticket` walks live tickets below `tail`, so its index stays in bounds.
      let slot = unsafe { self.slot_li.get_unchecked_mut(self.lap.idx(ticket as u64)) };
      // SAFETY: exclusive `&mut self` drop of unconsumed committed items.
      unsafe { (*slot.val.get_mut()).assume_init_drop() };
      ticket = self.next(ticket);
    }
  }
}

/// Lazy-allocated SPSC ring occupying zero slot heap memory until first write.
pub struct LazySpscRing<T> {
  cap: usize,
  ring: AtomicPtr<SpscRing<T>>,
}

// SAFETY: underlying `SpscRing<T>` is `Send` and owns its buffer exclusively when `T: Send`.
unsafe impl<T: Send> Send for LazySpscRing<T> {}
// SAFETY: atomic pointer initializes once before sharing across producer and consumer.
unsafe impl<T: Send> Sync for LazySpscRing<T> {}

impl<T> LazySpscRing<T> {
  /// Constructs an unallocated lazy ring with logical capacity `cap.max(1)`.
  #[inline]
  pub const fn new(cap: usize) -> Self {
    Self {
      cap: if cap == 0 { 1 } else { cap },
      ring: AtomicPtr::new(ptr::null_mut()),
    }
  }

  /// True once the backing [`SpscRing`] has been lazily allocated.
  #[inline]
  pub fn is_allocated(&self) -> bool {
    !self.ring.load(Ordering::Acquire).is_null()
  }

  /// Returns the backing ring once it has been allocated.
  #[inline]
  fn loaded(&self) -> Option<&SpscRing<T>> {
    let raw = self.ring.load(Ordering::Acquire);
    let nn = NonNull::new(raw)?;
    // SAFETY: a published `ring` stays valid until `LazySpscRing::drop`.
    Some(unsafe { nn.as_ref() })
  }

  /// Allocates and publishes the backing ring on the first write.
  #[cold]
  #[inline(never)]
  fn init_slow(&self) -> &SpscRing<T> {
    let fresh = Box::into_raw(Box::new(SpscRing::new(self.cap)));
    // The SPSC contract lets only the producer reach this path, so no other
    // caller can race the store; `Release` still publishes every slot the
    // allocation initialized before an `is_empty` probe can read a stamp.
    self.ring.store(fresh, Ordering::Release);
    // SAFETY: `fresh` was just published and lives until `LazySpscRing::drop`.
    unsafe { &*fresh }
  }

  #[inline]
  fn get_or_init(&self) -> &SpscRing<T> {
    match self.loaded() {
      Some(ring) => ring,
      None => self.init_slow(),
    }
  }

  /// Pushes a batch from `src_li`, initializing the ring on first non-empty write.
  ///
  /// # Safety
  ///
  /// The caller must be the single producer of this ring.
  #[inline]
  pub unsafe fn push_batch(&self, src_li: &mut Vec<T>) -> usize {
    if src_li.is_empty() {
      return 0;
    }
    // SAFETY: the caller upholds the single-producer contract.
    unsafe { self.get_or_init().push_batch(src_li) }
  }

  /// Pops up to `max_cnt` elements without allocating when untouched.
  ///
  /// # Safety
  ///
  /// The caller must be the single consumer of this ring.
  #[inline]
  pub unsafe fn pop_batch(&self, out_li: &mut Vec<T>, max_cnt: usize) -> usize {
    let Some(ring) = self.loaded() else {
      return 0;
    };
    // SAFETY: the caller upholds the single-consumer contract.
    unsafe { ring.pop_batch(out_li, max_cnt) }
  }

  /// Pops up to `max_cnt` elements into `out_li`, mapping each inline; the ring
  /// stays unallocated when untouched.
  ///
  /// # Safety
  ///
  /// The caller must be the single consumer of this ring, and `map` must not
  /// call back into this ring.
  #[inline]
  pub unsafe fn pop_batch_mapped<U>(
    &self,
    out_li: &mut Vec<U>,
    max_cnt: usize,
    map: impl FnMut(T) -> U,
  ) -> usize {
    let Some(ring) = self.loaded() else {
      return 0;
    };
    // SAFETY: the caller upholds the single-consumer contract and the
    // non-reentrancy of `map`.
    unsafe { ring.pop_batch_mapped(out_li, max_cnt, map) }
  }
}

impl<T> RawQueue for LazySpscRing<T> {
  type Item = T;
  const IS_BOUNDED: bool = true;

  #[inline]
  unsafe fn try_push_ptr(&self, src: *const T) -> bool {
    let ring = self.get_or_init();
    // SAFETY: caller invariant forwards to initialized ring.
    unsafe { ring.try_push_ptr(src) }
  }

  #[inline]
  unsafe fn try_pop(&self) -> Option<T> {
    // SAFETY: the caller upholds the single-consumer contract for this ring.
    unsafe { self.loaded()?.try_pop() }
  }

  #[inline]
  unsafe fn try_pop_final(&self) -> Option<T> {
    // SAFETY: the caller upholds the single-consumer contract for this ring.
    unsafe { self.loaded()?.try_pop_final() }
  }

  #[inline]
  fn len(&self) -> usize {
    self.loaded().map_or(0, |ring| ring.len())
  }

  #[inline]
  fn cap(&self) -> Option<usize> {
    Some(self.cap)
  }

  #[inline]
  fn is_empty(&self) -> bool {
    self.loaded().is_none_or(|ring| ring.is_empty())
  }

  #[inline]
  fn is_full(&self) -> bool {
    self.loaded().is_some_and(|ring| ring.is_full())
  }
}

impl<T> Drop for LazySpscRing<T> {
  fn drop(&mut self) {
    let raw = *self.ring.get_mut();
    if !raw.is_null() {
      // SAFETY: `raw` came from `Box::into_raw` and is dropped exclusively once.
      drop(unsafe { Box::from_raw(raw) });
    }
  }
}

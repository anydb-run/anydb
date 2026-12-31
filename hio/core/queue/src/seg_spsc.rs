//! Unbounded segmented SPSC queue with 128-slot chunks and lock-free 1-chunk spare reuse.

use alloc::boxed::Box;
use core::{
  cell::{Cell, UnsafeCell},
  hint::unreachable_unchecked,
  mem::{ManuallyDrop, MaybeUninit},
  ptr::{self, NonNull},
  sync::atomic::{AtomicPtr, AtomicU64, Ordering},
};

use crate::{
  pad::CachePad,
  raw::{RawQueue, RawSelectQueue},
  seg_spare::{SpareBlock, SparePool},
};

const CHUNK_CAP: usize = 128;
/// One cached chunk covers a simple drain/refill cycle.
const SPARE_CAP: usize = 1;

struct SpscSlot<T> {
  /// Ticket of the item this slot holds, plus one; zero until written.
  seq: AtomicU64,
  val: UnsafeCell<MaybeUninit<T>>,
}

struct SpscChunk<T> {
  next: AtomicPtr<Self>,
  slot_li: [SpscSlot<T>; CHUNK_CAP],
}

impl<T> SpscChunk<T> {
  fn new_raw() -> NonNull<Self> {
    // SAFETY: the all-zero bit pattern is the correct initial state of every
    // field: `AtomicPtr` zero is null (the unlinked `next`), `AtomicU64` zero is
    // the "unwritten" slot ticket that `SegCons::head_seq` starts from, and
    // `UnsafeCell<MaybeUninit<T>>` accepts any bit pattern because `T` is never
    // assumed initialized. This also skips the 128-slot write loop.
    let chunk = unsafe { Box::<Self>::new_zeroed().assume_init() };
    // SAFETY: `chunk` is a fresh heap allocation with a stable address.
    unsafe { NonNull::new_unchecked(Box::into_raw(chunk)) }
  }

  /// Clears the link before the chunk is linked again or parked in the spare pool.
  ///
  /// # Safety
  ///
  /// The caller owns `ptr` exclusively from the spare pool.
  unsafe fn reset_for_reuse(ptr: NonNull<Self>) {
    // SAFETY: exclusive ownership per the caller contract.
    unsafe {
      (*ptr.as_ptr())
        .next
        .store(ptr::null_mut(), Ordering::Relaxed);
    }
  }
}

impl<T> SpareBlock for SpscChunk<T> {
  fn alloc_block() -> NonNull<Self> {
    Self::new_raw()
  }

  // SAFETY: forwards the caller's exclusive-ownership contract.
  unsafe fn prepare_reuse(ptr: NonNull<Self>) {
    // SAFETY: same contract as `reset_for_reuse`.
    unsafe { Self::reset_for_reuse(ptr) };
  }
}

struct SegProd<T> {
  chunk: Cell<NonNull<SpscChunk<T>>>,
  idx: Cell<usize>,
  /// Ticket of the next push, published `Release` as the emptiness half of `len`.
  tail_seq: AtomicU64,
}

struct SegCons<T> {
  chunk: Cell<NonNull<SpscChunk<T>>>,
  idx: Cell<usize>,
  /// Ticket of the next pop, published so `len` can snapshot; only the consumer stores it.
  head_seq: AtomicU64,
}

/// Unbounded wait-free segmented SPSC queue with per-slot stamps and 1-chunk reuse.
///
/// The consumer learns of an item from the stamp of its own slot, the line the
/// producer wrote anyway, so neither side ever reads the other's counter: a
/// hand-off moves one cache line in one direction.
pub struct SpscSeg<T> {
  prod: CachePad<SegProd<T>>,
  cons: CachePad<SegCons<T>>,
  spare: SparePool<SpscChunk<T>, SPARE_CAP>,
}

/// Consumer head: the chunk being drained and the next slot index inside it.
type ReadyChunk<T> = (NonNull<SpscChunk<T>>, usize);

// SAFETY: only the producer mutates `prod` and only the consumer mutates
// `cons`; `T: Send` moves every value cleanly between the two roles.
unsafe impl<T: Send> Send for SpscSeg<T> {}
// SAFETY: `Sync` holds only under the documented single-producer /
// single-consumer contract. The producer is the sole writer of `prod` and of
// the slots between its published tail and the consumer head; the consumer is
// the sole mutator of `cons` and reads each slot exactly once. A chunk is
// recycled only after the consumer drained it, so the two roles never touch the
// same slot simultaneously. `T: Send` then moves each value exactly once.
unsafe impl<T: Send> Sync for SpscSeg<T> {}

impl<T> SpscSeg<T> {
  /// Creates a fresh empty [`SpscSeg`] with one initial chunk and zero spare chunks.
  pub fn new() -> Self {
    let init = SpscChunk::new_raw();
    Self {
      prod: CachePad::new(SegProd {
        chunk: Cell::new(init),
        idx: Cell::new(0),
        tail_seq: AtomicU64::new(0),
      }),
      cons: CachePad::new(SegCons {
        chunk: Cell::new(init),
        idx: Cell::new(0),
        head_seq: AtomicU64::new(0),
      }),
      spare: SparePool::new(),
    }
  }

  /// Releases any cached spare chunk back to the global allocator, returning freed count (`0` or `1`).
  pub fn trim_spare(&self) -> usize {
    self.spare.trim_boxed()
  }

  #[inline]
  fn take_or_alloc_chunk(&self) -> NonNull<SpscChunk<T>> {
    self.spare.take_or_alloc()
  }

  #[inline]
  fn recycle_chunk(&self, old: NonNull<SpscChunk<T>>) {
    self.spare.recycle_boxed(old);
  }

  /// The slot holding the head ticket, once the producer stamped it.
  ///
  /// The producer links a chunk before stamping any slot of it, so a stamped
  /// first slot also proves the link.
  #[inline]
  fn ready_head(&self) -> Option<ReadyChunk<T>> {
    let stamp = self.cons.head_seq.load(Ordering::Relaxed).wrapping_add(1);
    let mut chunk = self.cons.chunk.get();
    let mut idx = self.cons.idx.get();
    if idx == CHUNK_CAP {
      // SAFETY: `chunk` is the consumer's own chunk, live until recycled by `try_pop`.
      // `Acquire`: a null link is the empty result at the chunk boundary and
      // pairs with the producer's `Release` link publication.
      let next_ptr = unsafe { (*chunk.as_ptr()).next.load(Ordering::Acquire) };
      chunk = NonNull::new(next_ptr)?;
      idx = 0;
    }
    // SAFETY: `idx < CHUNK_CAP`. A recycled chunk keeps stamps below
    // `head_seq + 1`, so only the live stamp can equal the expected one.
    // `Acquire`: the emptiness probe paired with the producer's `Release` publish.
    let ready = unsafe {
      (*chunk.as_ptr())
        .slot_li
        .get_unchecked(idx)
        .seq
        .load(Ordering::Acquire)
    } == stamp;
    ready.then_some((chunk, idx))
  }

  /// Enqueues `item` without failing or allocating in steady state.
  ///
  /// # Safety
  ///
  /// The caller must be the sole producer of this queue.
  #[inline]
  pub unsafe fn push(&self, item: T) {
    let slot = ManuallyDrop::new(item);
    // SAFETY: `try_push_ptr` always consumes `*slot` cleanly on `SpscSeg`.
    let _ = unsafe { self.try_push_ptr(&raw const *slot) };
  }
}

impl<T> Default for SpscSeg<T> {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl<T> RawQueue for SpscSeg<T> {
  type Item = T;
  const IS_BOUNDED: bool = false;

  #[inline]
  unsafe fn try_push_ptr(&self, src: *const T) -> bool {
    let mut idx = self.prod.idx.get();
    let mut chunk = self.prod.chunk.get();
    if idx == CHUNK_CAP {
      let next_nn = self.take_or_alloc_chunk();
      // SAFETY: `chunk` stays valid until the consumer reads its last item,
      // which it proves through a stamp written after this link.
      // `Release`: pairs with the consumer's `Acquire` chunk-boundary probe.
      unsafe {
        (*chunk.as_ptr())
          .next
          .store(next_nn.as_ptr(), Ordering::Release)
      };
      self.prod.chunk.set(next_nn);
      chunk = next_nn;
      idx = 0;
    }
    let seq = self.prod.tail_seq.load(Ordering::Relaxed);
    // SAFETY: `slot_li[idx]` of the producer's own chunk is an exclusive write
    // target: a recycled chunk is only taken after the consumer read every
    // item of it, and `src` is readable per caller contract.
    unsafe {
      let slot = (*chunk.as_ptr()).slot_li.get_unchecked(idx);
      ptr::copy_nonoverlapping(src, (*slot.val.get()).as_mut_ptr(), 1);
      // `Release`: the item-visibility publish paired with the consumer's probe.
      slot.seq.store(seq.wrapping_add(1), Ordering::Release);
    }
    self.prod.idx.set(idx + 1);
    // `Release`: `len` reads this counter as a plain observation. A selector
    // that probes after parking runs `heavy_barrier` first, and this `Release`
    // store pairs with its `Acquire` load, so the wake edge needs no `SeqCst`.
    self
      .prod
      .tail_seq
      .store(seq.wrapping_add(1), Ordering::Release);
    true
  }

  #[inline]
  unsafe fn try_pop(&self) -> Option<T> {
    let head = self.cons.head_seq.load(Ordering::Relaxed);
    let (chunk, idx) = self.ready_head()?;
    if self.cons.idx.get() == CHUNK_CAP {
      // Every item of the consumer's chunk was read, so the producer may reuse it.
      self.recycle_chunk(self.cons.chunk.get());
      self.cons.chunk.set(chunk);
    }
    // SAFETY: the stamp check published `slot_li[idx]` (`idx < CHUNK_CAP`), and
    // this single consumer reads it exactly once.
    let val =
      unsafe { (*(*chunk.as_ptr()).slot_li.get_unchecked(idx).val.get()).assume_init_read() };
    self.cons.idx.set(idx + 1);
    self
      .cons
      .head_seq
      .store(head.wrapping_add(1), Ordering::Release);
    Some(val)
  }

  #[inline]
  fn len(&self) -> usize {
    // `Acquire`: a selector's post-park emptiness fallback reads these counters
    // after `heavy_barrier`, pairing with the producer's `Release` tail publish.
    let head = self.cons.head_seq.load(Ordering::Acquire);
    let tail = self.prod.tail_seq.load(Ordering::Acquire);
    // The consumer may advance `head_seq` before the producer publishes
    // `tail_seq`, so clamp the signed difference instead of wrapping.
    (tail.wrapping_sub(head) as i64).max(0) as usize
  }

  #[inline]
  fn cap(&self) -> Option<usize> {
    None
  }
}

impl<T> RawSelectQueue for SpscSeg<T> {
  type Token = u8;

  /// Claims the head without consuming it, which a selector confirms before reading.
  #[inline]
  unsafe fn try_select(&self) -> Option<Self::Token> {
    self.ready_head().map(|_| 1)
  }

  #[inline]
  unsafe fn read_token(&self, _token: Self::Token) -> T {
    // SAFETY: `read_token` is the single consumer of the claimed slot.
    let Some(item) = (unsafe { self.try_pop() }) else {
      debug_assert!(false, "SpscSeg token must read valid item");
      // SAFETY: `token` came from `try_select` on this single consumer.
      unsafe { unreachable_unchecked() }
    };
    item
  }
}

impl<T> Drop for SpscSeg<T> {
  fn drop(&mut self) {
    let mut head_seq = *self.cons.head_seq.get_mut();
    let tail_seq = *self.prod.tail_seq.get_mut();
    let mut chunk_opt = Some(self.cons.chunk.get());
    let mut idx = self.cons.idx.get();

    while let Some(chunk) = chunk_opt {
      // SAFETY: exclusive `&mut self` walk over active chain starting at `cons.chunk`.
      let raw = unsafe { &mut *chunk.as_ptr() };
      while head_seq != tail_seq && idx < CHUNK_CAP {
        // SAFETY: `idx < CHUNK_CAP`, and the slot holds an active item in
        // `[head_seq..tail_seq)`.
        let slot = unsafe { raw.slot_li.get_unchecked_mut(idx) };
        // SAFETY: exclusive `&mut self` drop of the live item.
        unsafe { (*slot.val.get_mut()).assume_init_drop() };
        idx += 1;
        head_seq = head_seq.wrapping_add(1);
      }
      let next_ptr = *raw.next.get_mut();
      // SAFETY: `chunk` came from `Box::into_raw`.
      drop(unsafe { Box::from_raw(chunk.as_ptr()) });
      chunk_opt = NonNull::new(next_ptr);
      idx = 0;
    }

    self.spare.trim_boxed();
  }
}
